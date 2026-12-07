#!/usr/bin/env python3
"""End-to-end Multi-Client Demonstration of CoDoc gRPC Collaborative Document Editing.

Demonstrates all 6 scenarios:
  1. Client 1 creates `report.txt` with "Hello World"
  2. Both Client 1 and Client 2 open `report.txt`
  3. Client 2 subscribes to live updates on `report.txt`
  4. Client 1 inserts "Distributed " at position 6
  5. Client 2 automatically receives the push update without polling
  6. Client 1 and Client 2 send concurrent edits simultaneously; server safely serializes both
"""

import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import grpc

import document_pb2
import document_pb2_grpc
from server import create_server


def run_demo() -> None:
    server = create_server("127.0.0.1:50151")
    server.start()
    print("=== CoDoc Multi-Client Demo ===\n")

    ch1 = grpc.insecure_channel("127.0.0.1:50151")
    ch2 = grpc.insecure_channel("127.0.0.1:50151")
    c1 = document_pb2_grpc.DocumentServiceStub(ch1)
    c2 = document_pb2_grpc.DocumentServiceStub(ch2)

    received = []

    # Step 1: Client 1 creates document
    r = c1.CreateDocument(document_pb2.CreateDocumentRequest(name="report.txt", initial_content="Hello World"))
    print(f"[Step 1 - Client 1] create report.txt \"Hello World\" -> {r.message}")

    # Step 2: Both clients open document
    g1 = c1.GetDocument(document_pb2.GetDocumentRequest(name="report.txt"))
    g2 = c2.GetDocument(document_pb2.GetDocumentRequest(name="report.txt"))
    print(f"[Step 2 - Client 1] open report.txt -> '{g1.content}' (v{g1.version})")
    print(f"[Step 2 - Client 2] open report.txt -> '{g2.content}' (v{g2.version})")

    # Step 3: Client 2 subscribes
    stream = c2.SubscribeToUpdates(document_pb2.UpdateRequest(name="report.txt", client_id="Client-2"))

    def _listen():
        try:
            for upd in stream:
                received.append(upd)
                print(
                    f"[Step 5 - Client 2 Push Update] Document {upd.name} modified "
                    f"(v{upd.version} by {upd.editor_id}): '{upd.content}'"
                )
        except grpc.RpcError:
            pass

    t_sub = threading.Thread(target=_listen, daemon=True)
    t_sub.start()
    time.sleep(0.15)
    print("[Step 3 - Client 2] Subscribed to updates for report.txt.")

    # Step 4: Client 1 edits document
    e1 = c1.EditDocument(
        document_pb2.EditDocumentRequest(
            name="report.txt", position=6, text="Distributed ", editor_id="Client-1"
        )
    )
    print(f"[Step 4 - Client 1] edit report.txt 6 \"Distributed \" -> '{e1.content}' (v{e1.version})")
    time.sleep(0.2)

    # Step 6: Concurrent edits from Client 1 and Client 2 simultaneously
    print("\n[Step 6] Launching concurrent edits from Client 1 & Client 2...")
    barrier = threading.Barrier(2)

    def _edit(stub, editor, text):
        barrier.wait()
        stub.EditDocument(
            document_pb2.EditDocumentRequest(
                name="report.txt", position=6, text=text, editor_id=editor
            )
        )

    t1 = threading.Thread(target=_edit, args=(c1, "Client-1", "[A] "))
    t2 = threading.Thread(target=_edit, args=(c2, "Client-2", "[B] "))
    t1.start()
    t2.start()
    t1.join()
    t2.join()
    time.sleep(0.2)

    final_doc = c1.GetDocument(document_pb2.GetDocumentRequest(name="report.txt"))
    print(f"\n[Final State] v{final_doc.version}: '{final_doc.content}'")
    print(f"[Summary] Client 2 received {len(received)} real-time push updates without polling.")

    stream.cancel()
    ch1.close()
    ch2.close()
    server.stop(grace=1).wait()


if __name__ == "__main__":
    run_demo()
