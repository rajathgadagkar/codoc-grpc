"""Comprehensive test suite for CoDoc gRPC Collaborative Document Server."""

import threading
import time

import grpc
import pytest

import document_pb2
import document_pb2_grpc
from server import create_server


@pytest.fixture
def grpc_server():
    server = create_server("127.0.0.1:0", max_workers=32)
    # Re-bind using an ephemeral port cleanly via create_server helper
    srv = grpc.server(__import__("concurrent").futures.ThreadPoolExecutor(max_workers=32))
    from server import DocumentServicer
    document_pb2_grpc.add_DocumentServiceServicer_to_server(DocumentServicer(), srv)
    port = srv.add_insecure_port("127.0.0.1:0")
    srv.start()
    server.stop(0)
    yield f"127.0.0.1:{port}"
    srv.stop(grace=1).wait()


def make_stub(addr: str):
    ch = grpc.insecure_channel(addr)
    return ch, document_pb2_grpc.DocumentServiceStub(ch)


def test_create_get_edit_workflow(grpc_server):
    ch, stub = make_stub(grpc_server)
    try:
        r = stub.CreateDocument(document_pb2.CreateDocumentRequest(name="report.txt", initial_content="Hello World"))
        assert r.success and r.version == 1

        g = stub.GetDocument(document_pb2.GetDocumentRequest(name="report.txt"))
        assert g.content == "Hello World" and g.version == 1

        e = stub.EditDocument(
            document_pb2.EditDocumentRequest(name="report.txt", position=6, text="Distributed ", editor_id="c1")
        )
        assert e.success and e.content == "Hello Distributed World" and e.version == 2

        # Insert at start (pos=0) and end (pos=len)
        e2 = stub.EditDocument(
            document_pb2.EditDocumentRequest(name="report.txt", position=0, text=">> ", editor_id="c1")
        )
        assert e2.content == ">> Hello Distributed World"
        e3 = stub.EditDocument(
            document_pb2.EditDocumentRequest(name="report.txt", position=len(e2.content), text="!", editor_id="c1")
        )
        assert e3.content == ">> Hello Distributed World!"

        docs = stub.ListDocuments(document_pb2.ListDocumentsRequest())
        assert list(docs.names) == ["report.txt"]
    finally:
        ch.close()


def test_error_handling_status_codes(grpc_server):
    ch, stub = make_stub(grpc_server)
    try:
        stub.CreateDocument(document_pb2.CreateDocumentRequest(name="doc.txt", initial_content="abc"))

        # Duplicate create -> ALREADY_EXISTS
        with pytest.raises(grpc.RpcError) as exc:
            stub.CreateDocument(document_pb2.CreateDocumentRequest(name="doc.txt", initial_content="dup"))
        assert exc.value.code() == grpc.StatusCode.ALREADY_EXISTS

        # Non-existent doc -> NOT_FOUND
        with pytest.raises(grpc.RpcError) as exc:
            stub.GetDocument(document_pb2.GetDocumentRequest(name="missing.txt"))
        assert exc.value.code() == grpc.StatusCode.NOT_FOUND

        # Out-of-bounds edit -> INVALID_ARGUMENT
        with pytest.raises(grpc.RpcError) as exc:
            stub.EditDocument(document_pb2.EditDocumentRequest(name="doc.txt", position=99, text="x"))
        assert exc.value.code() == grpc.StatusCode.INVALID_ARGUMENT

        with pytest.raises(grpc.RpcError) as exc:
            stub.EditDocument(document_pb2.EditDocumentRequest(name="doc.txt", position=-1, text="x"))
        assert exc.value.code() == grpc.StatusCode.INVALID_ARGUMENT
    finally:
        ch.close()


def test_realtime_subscription_fanout(grpc_server):
    ch1, s1 = make_stub(grpc_server)
    ch2, s2 = make_stub(grpc_server)
    ch3, s3 = make_stub(grpc_server)
    try:
        s1.CreateDocument(document_pb2.CreateDocumentRequest(name="notes.txt", initial_content="Hello World"))

        rec2, rec3 = [], []
        st2 = s2.SubscribeToUpdates(document_pb2.UpdateRequest(name="notes.txt", client_id="c2"))
        st3 = s3.SubscribeToUpdates(document_pb2.UpdateRequest(name="notes.txt", client_id="c3"))

        def consume(stream, out):
            try:
                for u in stream:
                    out.append((u.version, u.content, u.editor_id))
            except grpc.RpcError:
                pass

        t2 = threading.Thread(target=consume, args=(st2, rec2), daemon=True)
        t3 = threading.Thread(target=consume, args=(st3, rec3), daemon=True)
        t2.start()
        t3.start()
        time.sleep(0.15)

        s1.EditDocument(document_pb2.EditDocumentRequest(name="notes.txt", position=6, text="Distributed ", editor_id="c1"))
        s1.EditDocument(document_pb2.EditDocumentRequest(name="notes.txt", position=18, text="Systems ", editor_id="c1"))

        deadline = time.time() + 3.0
        while (len(rec2) < 2 or len(rec3) < 2) and time.time() < deadline:
            time.sleep(0.02)

        assert rec2 == [
            (2, "Hello Distributed World", "c1"),
            (3, "Hello Distributed Systems World", "c1"),
        ]
        assert rec3 == rec2

        st2.cancel()
        st3.cancel()
    finally:
        ch1.close()
        ch2.close()
        ch3.close()


def test_concurrent_edits_stress_no_corruption(grpc_server):
    ch, stub = make_stub(grpc_server)
    try:
        stub.CreateDocument(document_pb2.CreateDocumentRequest(name="stress.txt", initial_content=""))
        num_clients = 16
        edits_per_client = 25
        barrier = threading.Barrier(num_clients)
        errors = []

        def worker(wid: int):
            wch, wstub = make_stub(grpc_server)
            try:
                barrier.wait()
                token = f"[{wid:02d}]"
                for _ in range(edits_per_client):
                    wstub.EditDocument(
                        document_pb2.EditDocumentRequest(
                            name="stress.txt", position=0, text=token, editor_id=f"w{wid}"
                        )
                    )
            except Exception as exc:
                errors.append(exc)
            finally:
                wch.close()

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(num_clients)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors
        doc = stub.GetDocument(document_pb2.GetDocumentRequest(name="stress.txt"))
        total_edits = num_clients * edits_per_client
        assert doc.version == 1 + total_edits
        assert len(doc.content) == total_edits * 4
        # Every client's token must appear exact edits_per_client times (zero lost/corrupted writes)
        for i in range(num_clients):
            assert doc.content.count(f"[{i:02d}]") == edits_per_client
    finally:
        ch.close()
