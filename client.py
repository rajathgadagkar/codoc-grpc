#!/usr/bin/env python3
"""CoDoc gRPC Interactive Collaborative Document Client.

Usage:
    python3 client.py [server_address] [client_id]
Example:
    python3 client.py localhost:50051 alice

Supports both numbered menu actions (1-5) and direct CLI commands:
    create <doc_name> "<initial_content>"
    open <doc_name>
    edit <doc_name> <position> "<text>"
    subscribe <doc_name>
    list
    exit
Background subscriber threads push live `[Update]` messages immediately while
the user continues interacting with the server.
"""

import shlex
import sys
import threading
import uuid
from typing import Dict

import grpc

import document_pb2
import document_pb2_grpc


class CoDocClient:
    def __init__(self, address: str, client_id: str) -> None:
        self.address = address
        self.client_id = client_id
        self.channel = grpc.insecure_channel(address)
        self.stub = document_pb2_grpc.DocumentServiceStub(self.channel)
        self._active_streams: Dict[str, grpc.RpcContext] = {}
        self._print_lock = threading.Lock()

    def _safe_print(self, msg: str) -> None:
        with self._print_lock:
            print(msg, flush=True)

    def create_document(self, name: str, initial_content: str) -> None:
        try:
            resp = self.stub.CreateDocument(
                document_pb2.CreateDocumentRequest(
                    name=name,
                    initial_content=initial_content,
                )
            )
            self._safe_print(f"[Client] {resp.message}")
        except grpc.RpcError as exc:
            self._safe_print(f"[Error] {exc.code().name}: {exc.details()}")

    def open_document(self, name: str) -> None:
        try:
            resp = self.stub.GetDocument(document_pb2.GetDocumentRequest(name=name))
            self._safe_print(f"[Client] {resp.content}")
        except grpc.RpcError as exc:
            self._safe_print(f"[Error] {exc.code().name}: {exc.details()}")

    def edit_document(self, name: str, position: int, text: str) -> None:
        try:
            resp = self.stub.EditDocument(
                document_pb2.EditDocumentRequest(
                    name=name,
                    position=position,
                    text=text,
                    editor_id=self.client_id,
                )
            )
            self._safe_print(f"[Client] {resp.message}")
        except grpc.RpcError as exc:
            self._safe_print(f"[Error] {exc.code().name}: {exc.details()}")

    def subscribe(self, name: str) -> None:
        if name in self._active_streams:
            self._safe_print(f"[Client] Already subscribed to {name}.")
            return

        # Verify document exists before spawning background reader
        try:
            self.stub.GetDocument(document_pb2.GetDocumentRequest(name=name))
        except grpc.RpcError as exc:
            self._safe_print(f"[Error] {exc.code().name}: {exc.details()}")
            return

        stream = self.stub.SubscribeToUpdates(
            document_pb2.UpdateRequest(name=name, client_id=self.client_id)
        )
        self._active_streams[name] = stream
        self._safe_print("[Client] Subscribed to updates.")

        def _reader() -> None:
            try:
                for update in stream:
                    self._safe_print(
                        f"\n[Update] Document {update.name} modified (v{update.version} by {update.editor_id}).\n"
                        f"{update.content}"
                    )
            except grpc.RpcError as exc:
                if exc.code() != grpc.StatusCode.CANCELLED:
                    self._safe_print(f"\n[Stream Closed] {exc.code().name}: {exc.details()}")
            finally:
                self._active_streams.pop(name, None)

        threading.Thread(target=_reader, daemon=True).start()

    def list_documents(self) -> None:
        try:
            resp = self.stub.ListDocuments(document_pb2.ListDocumentsRequest())
            if not resp.names:
                self._safe_print("[Client] No documents on server.")
            else:
                self._safe_print("[Client] Documents: " + ", ".join(resp.names))
        except grpc.RpcError as exc:
            self._safe_print(f"[Error] {exc.code().name}: {exc.details()}")

    def close(self) -> None:
        for stream in list(self._active_streams.values()):
            stream.cancel()
        self._active_streams.clear()
        self.channel.close()


MENU = """
=== CoDoc Collaborative Editor ===
1. Create Document    (or: create <name> "<content>")
2. Open Document      (or: open <name>)
3. Edit Document      (or: edit <name> <pos> "<text>")
4. Subscribe Updates  (or: subscribe <name>)
5. Exit               (or: exit)
   (Extra: list | help)
"""


def main() -> None:
    address = sys.argv[1] if len(sys.argv) > 1 else "localhost:50051"
    client_id = sys.argv[2] if len(sys.argv) > 2 else f"client-{uuid.uuid4().hex[:6]}"
    client = CoDocClient(address, client_id)
    print(f"[Client] Connected to {address} as {client_id}")
    print(MENU)

    try:
        while True:
            try:
                raw = input("> ").strip()
            except (EOFError, KeyboardInterrupt):
                break
            if not raw:
                continue

            if raw == "1":
                name = input("Document name: ").strip()
                content = input("Initial content: ")
                client.create_document(name, content)
            elif raw == "2":
                name = input("Document name: ").strip()
                client.open_document(name)
            elif raw == "3":
                name = input("Document name: ").strip()
                pos = int(input("Insert position: ").strip())
                text = input("Text to insert: ")
                client.edit_document(name, pos, text)
            elif raw == "4":
                name = input("Document name: ").strip()
                client.subscribe(name)
            elif raw in ("5", "exit", "quit"):
                break
            elif raw == "help":
                print(MENU)
            elif raw == "list":
                client.list_documents()
            else:
                try:
                    parts = shlex.split(raw)
                except ValueError as exc:
                    print(f"[Error] Parse error: {exc}")
                    continue
                cmd = parts[0].lower()
                if cmd == "create" and len(parts) >= 2:
                    client.create_document(parts[1], parts[2] if len(parts) > 2 else "")
                elif cmd == "open" and len(parts) == 2:
                    client.open_document(parts[1])
                elif cmd == "edit" and len(parts) == 4:
                    client.edit_document(parts[1], int(parts[2]), parts[3])
                elif cmd == "subscribe" and len(parts) == 2:
                    client.subscribe(parts[1])
                else:
                    print("[Error] Unrecognized command. Type 'help' for usage.")
    finally:
        client.close()
        print("[Client] Disconnected.")


if __name__ == "__main__":
    main()
