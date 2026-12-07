#!/usr/bin/env python3
"""CoDoc gRPC Collaborative Document Server.

Usage:
    python3 server.py [address]
Example:
    python3 server.py localhost:50051
    python3 server.py 0.0.0.0:50051

Concurrency & Streaming Design:
  - A global registry lock protects document creation/lookup without serializing
    edits across independent documents.
  - Each DocumentRecord owns a dedicated threading.RLock protecting its content,
    version counter, and subscriber queue list.
  - Each active SubscribeToUpdates stream gets an isolated bounded queue.Queue,
    ensuring slow or disconnected subscribers never block writers or other readers.
"""

from concurrent import futures
import dataclasses
import queue
import signal
import sys
import threading
import time
from typing import Dict, List

import grpc

import document_pb2
import document_pb2_grpc


@dataclasses.dataclass
class DocumentRecord:
    name: str
    content: str
    version: int = 1
    lock: threading.RLock = dataclasses.field(default_factory=threading.RLock)
    subscribers: List[queue.Queue] = dataclasses.field(default_factory=list)


class DocumentServicer(document_pb2_grpc.DocumentServiceServicer):
    def __init__(self) -> None:
        self._registry_lock = threading.RLock()
        self._docs: Dict[str, DocumentRecord] = {}

    def _get_doc(self, name: str, context: grpc.ServicerContext) -> DocumentRecord:
        with self._registry_lock:
            doc = self._docs.get(name)
        if doc is None:
            context.abort(grpc.StatusCode.NOT_FOUND, f"Document '{name}' does not exist.")
        return doc

    def CreateDocument(
        self,
        request: document_pb2.CreateDocumentRequest,
        context: grpc.ServicerContext,
    ) -> document_pb2.CreateDocumentResponse:
        name = request.name.strip()
        if not name:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "Document name cannot be empty.")

        with self._registry_lock:
            if name in self._docs:
                context.abort(
                    grpc.StatusCode.ALREADY_EXISTS,
                    f"Document '{name}' already exists.",
                )
            self._docs[name] = DocumentRecord(
                name=name,
                content=request.initial_content,
                version=1,
            )

        return document_pb2.CreateDocumentResponse(
            success=True,
            message=f"Document {name} created.",
            version=1,
        )

    def GetDocument(
        self,
        request: document_pb2.GetDocumentRequest,
        context: grpc.ServicerContext,
    ) -> document_pb2.GetDocumentResponse:
        doc = self._get_doc(request.name, context)
        with doc.lock:
            return document_pb2.GetDocumentResponse(
                name=doc.name,
                content=doc.content,
                version=doc.version,
            )

    def EditDocument(
        self,
        request: document_pb2.EditDocumentRequest,
        context: grpc.ServicerContext,
    ) -> document_pb2.EditDocumentResponse:
        doc = self._get_doc(request.name, context)
        pos = request.position
        text = request.text
        editor_id = request.editor_id or "anonymous"

        with doc.lock:
            if pos < 0 or pos > len(doc.content):
                context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    f"Position {pos} out of range [0, {len(doc.content)}] for document '{doc.name}'.",
                )
            doc.content = doc.content[:pos] + text + doc.content[pos:]
            doc.version += 1
            snapshot = document_pb2.DocumentUpdate(
                name=doc.name,
                content=doc.content,
                version=doc.version,
                editor_id=editor_id,
                timestamp_ms=int(time.time() * 1000),
            )
            # Fan out non-blockingly to every active subscriber queue
            for sub_q in list(doc.subscribers):
                try:
                    sub_q.put_nowait(snapshot)
                except queue.Full:
                    # Drop oldest update if a subscriber stalls to preserve server liveness
                    try:
                        sub_q.get_nowait()
                        sub_q.put_nowait(snapshot)
                    except queue.Empty:
                        pass

            return document_pb2.EditDocumentResponse(
                success=True,
                content=doc.content,
                version=doc.version,
                message=f"Document {doc.name} updated to version {doc.version}.",
            )

    def SubscribeToUpdates(
        self,
        request: document_pb2.UpdateRequest,
        context: grpc.ServicerContext,
    ):
        doc = self._get_doc(request.name, context)
        sub_q: queue.Queue = queue.Queue(maxsize=1024)

        with doc.lock:
            doc.subscribers.append(sub_q)

        # Wake up generator promptly when the client disconnects
        def _on_cancel() -> None:
            try:
                sub_q.put_nowait(None)
            except queue.Full:
                pass

        context.add_callback(_on_cancel)

        try:
            while context.is_active():
                try:
                    update = sub_q.get(timeout=0.25)
                except queue.Empty:
                    continue
                if update is None:
                    break
                yield update
        finally:
            with doc.lock:
                if sub_q in doc.subscribers:
                    doc.subscribers.remove(sub_q)

    def ListDocuments(
        self,
        request: document_pb2.ListDocumentsRequest,
        context: grpc.ServicerContext,
    ) -> document_pb2.ListDocumentsResponse:
        with self._registry_lock:
            names = sorted(self._docs.keys())
        return document_pb2.ListDocumentsResponse(names=names)


def create_server(address: str = "localhost:50051", max_workers: int = 32) -> grpc.Server:
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=max_workers))
    document_pb2_grpc.add_DocumentServiceServicer_to_server(DocumentServicer(), server)
    bound_port = server.add_insecure_port(address)
    if bound_port == 0:
        raise RuntimeError(f"Failed to bind gRPC server on {address}")
    return server


def main() -> None:
    address = sys.argv[1] if len(sys.argv) > 1 else "0.0.0.0:50051"
    server = create_server(address)
    server.start()
    print(f"[Server] CoDoc gRPC Document Server listening on {address}", flush=True)

    stop_event = threading.Event()

    def _handle_sig(_sig, _frame) -> None:
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    try:
        while not stop_event.is_set():
            stop_event.wait(0.5)
    finally:
        server.stop(grace=2).wait()


if __name__ == "__main__":
    main()
