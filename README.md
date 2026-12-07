# CoDoc gRPC — Real-Time Collaborative Document Server & CLI

[![CoDoc gRPC CI](https://github.com/rajathgadagkar/codoc-grpc/actions/workflows/ci.yml/badge.svg)](https://github.com/rajathgadagkar/codoc-grpc/actions/workflows/ci.yml)
![gRPC](https://img.shields.io/badge/RPC-gRPC%20%2B%20Protobuf-blue.svg)
![Python](https://img.shields.io/badge/Python-3.11%2B-green.svg)
![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)

**CoDoc gRPC** is a multi-user real-time collaborative document editing system built on **gRPC** and **Protocol Buffers**. Multiple clients connect to a central gRPC Document Server to create, read, and concurrently edit shared documents while receiving instant live updates via **gRPC server-streaming** — without polling.

---

## Architecture & Protocol Flow

```mermaid
sequenceDiagram
    participant C1 as Client 1 (Editor)
    participant S as gRPC Document Server<br/>(Per-Doc RLock + Fan-Out Queues)
    participant C2 as Client 2 (Subscriber)

    C1->>S: CreateDocument("report.txt", "Hello World")
    S-->>C1: CreateDocumentResponse(v1, ok)
    C2->>S: SubscribeToUpdates("report.txt")
    Note right of S: Registers isolated bounded Queue for C2
    C1->>S: EditDocument("report.txt", pos=6, "Distributed ")
    Note over S: Acquires doc.lock, applies edit (v2),<br/>enqueues snapshot to all subscribers
    S-->>C1: EditDocumentResponse(v2, "Hello Distributed World")
    S-->>C2: stream DocumentUpdate(v2, "Hello Distributed World")
```

### Key Engineering Decisions
- **Fine-Grained Concurrency Control**: A global registry lock guards document creation/lookup, while each document owns a dedicated `threading.RLock`. Independent documents edit in full parallelism while concurrent writes to the same document are strictly serialized without corruption.
- **Non-Blocking Subscriber Fan-Out**: Every `SubscribeToUpdates` RPC owns an isolated bounded `queue.Queue`. Editors enqueue snapshots in $O(1)$ per subscriber without ever blocking on slow network consumers; client cancellation triggers an immediate cleanup callback via `context.add_callback`.
- **Dual-Mode Interactive CLI**: Supports both numbered interactive menus (`1`–`5`) and direct shell-style commands (`create`, `open`, `edit`, `subscribe`, `list`), with background daemon threads rendering live `[Update]` notifications while the prompt remains responsive.

---

## Service API (`proto/document.proto`)

| RPC Method | Type | Description |
|---|---|---|
| `CreateDocument` | Unary | Creates a unique named document with initial content (`ALREADY_EXISTS` on duplicate). |
| `GetDocument` | Unary | Retrieves current document text and monotonic version (`NOT_FOUND` if missing). |
| `EditDocument` | Unary | Inserts text at a validated character offset (`INVALID_ARGUMENT` if out of bounds). |
| `SubscribeToUpdates` | Server-Streaming | Streams `DocumentUpdate` events to subscribed clients on every modification. |
| `ListDocuments` | Unary | Lists all documents currently hosted by the server. |

---

## Quick Start

### Setup & Stub Generation
```bash
pip install -r requirements.txt
bash scripts/generate_proto.sh
```

### Start Server & Multi-Client CLI (Local or Multi-Node Cluster)
```bash
# Terminal 1 (Server — use 0.0.0.0:50051 on multi-node clusters)
python3 server.py localhost:50051

# Terminal 2 (Client 1)
python3 client.py localhost:50051 alice

# Terminal 3 (Client 2)
python3 client.py localhost:50051 bob
```

### Interactive Session Example
```text
# Client 1
> create report.txt "Hello World"
[Client] Document report.txt created.

# Client 2
> open report.txt
[Client] Hello World
> subscribe report.txt
[Client] Subscribed to updates.

# Client 1
> edit report.txt 6 "Distributed "
[Client] Document report.txt updated to version 2.

# Client 2 receives automatically without polling:
[Update] Document report.txt modified (v2 by alice).
Hello Distributed World
```

### Run Automated 6-Step Multi-Client Demo & Test Suite
```bash
python3 scripts/demo_multi_client.py
pytest -v tests/
```

---

## Performance Benchmarks

![CoDoc gRPC Performance](docs/plots/codoc_performance.png)

- **Peak Edit Throughput**: **7,241 edits/sec** with `0.21 ms` p50 single-client latency.
- **Zero-Corruption Concurrency**: Verified under 16 simultaneous contending writers (400 concurrent inserts with exact token integrity).
- **Real-Time Push Fan-Out**: **2.35 ms p50 / 4.84 ms p99** end-to-end streaming delivery across 16 simultaneous subscribers (1,280/1,280 events delivered with zero drops).

See [REPORT.md](REPORT.md) for full latency percentile tables, concurrency architecture analysis, and multi-node deployment notes.

## License

MIT License — see [LICENSE](LICENSE).
