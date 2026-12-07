# CoDoc gRPC — Architecture, Verification & Performance Report

## 1. System Architecture & Synchronization Design

CoDoc implements a multi-threaded gRPC collaborative editing server backed by an in-memory document store:

1. **Two-Level Locking Hierarchy**:
   - `_registry_lock` (`threading.RLock`): Held briefly only during `CreateDocument`, `ListDocuments`, and document handle lookup (`_get_doc`).
   - `doc.lock` (`threading.RLock`): Per-document lock acquired during `GetDocument`, `EditDocument`, and subscriber registration/deregistration. This eliminates false contention across separate documents while ensuring linearizable, corruption-free updates on shared documents.
2. **Server-Streaming Fan-Out (`SubscribeToUpdates`)**:
   - Each subscribed client is assigned a private bounded `queue.Queue(maxsize=1024)`.
   - On `EditDocument`, the server increments `doc.version`, constructs an immutable `DocumentUpdate` protobuf message, and pushes it non-blockingly (`put_nowait`) into every active subscriber queue.
   - `context.add_callback` injects a sentinel `None` on stream cancellation so worker threads exit immediately without leaking memory or file descriptors.
3. **Structured Error Handling**:
   - Duplicate document creation → `ALREADY_EXISTS`
   - Missing document lookup/edit/subscribe → `NOT_FOUND`
   - Negative or out-of-range insert index (`pos < 0` or `pos > len(content)`) → `INVALID_ARGUMENT`

---

## 2. Correctness Verification

All tests in `tests/test_codoc.py` and the 6-step `scripts/demo_multi_client.py` pass cleanly:
- **Functional workflow**: Create, open, boundary inserts (`pos=0`, mid-string, end-of-string), document listing.
- **gRPC status code verification**: `ALREADY_EXISTS`, `NOT_FOUND`, `INVALID_ARGUMENT` verified on invalid inputs.
- **Multi-subscriber fan-out**: Verified exact version-ordered push delivery to multiple concurrent subscribers without polling.
- **16-Client Concurrency Stress Test**: 16 concurrent threads executing 25 edits each (`400` total inserts into one shared document) yield exact version `401`, exact length `1600`, and exact occurrence count (`25` per writer) with zero corruption or lost updates.

---

## 3. Empirical Performance Benchmarks

### Concurrent `EditDocument` Throughput & Latency (Same Document Contention)

| Concurrent Clients | Total Edits | Throughput (ops/s) | p50 Latency (ms) | p95 Latency (ms) | p99 Latency (ms) |
|:------------------:|:-----------:|:------------------:|:----------------:|:----------------:|:----------------:|
| 1 | 200 | 4,744.9 | 0.21 | 0.25 | 0.28 |
| 2 | 400 | **7,240.8** | 0.27 | 0.35 | 0.39 |
| 4 | 800 | 7,054.8 | 0.55 | 0.79 | 0.94 |
| 8 | 1,600 | 6,821.9 | 1.13 | 1.65 | 1.89 |
| 16 | 3,200 | 6,977.6 | 2.27 | 2.77 | 3.04 |

### Server-Streaming Push Fan-Out Latency (`SubscribeToUpdates`, 80 edits)

| Active Subscribers | Delivered Events | Mean Latency (ms) | p50 Latency (ms) | p95 Latency (ms) | p99 Latency (ms) |
|:------------------:|:----------------:|:-----------------:|:----------------:|:----------------:|:----------------:|
| 1 | 80 / 80 | 1.19 | 1.10 | 1.87 | 2.46 |
| 2 | 160 / 160 | 1.33 | 1.24 | 1.96 | 3.99 |
| 4 | 320 / 320 | 1.56 | 1.47 | 2.32 | 2.63 |
| 8 | 640 / 640 | 1.93 | 1.79 | 3.20 | 4.03 |
| 16 | 1,280 / 1,280 | 2.42 | 2.35 | 3.77 | 4.84 |

![CoDoc gRPC Performance](docs/plots/codoc_performance.png)

---

## 4. Observations & Conclusions

1. **Stable Saturation Under Contention**: Throughput peaks at **~7,240 edits/sec** and stays flat (~6,800–7,050 ops/s) all the way to 16 concurrent writers on a single hot document, with tail latency growing linearly as expected under serialized per-document locking (`p99 = 3.04 ms` at 16 clients).
2. **Sub-5ms Real-Time Fan-Out**: Decoupled per-subscriber queues deliver **100% of broadcast updates** within `2.35 ms` median (`4.84 ms` p99) even at 16 simultaneous streaming clients, demonstrating HTTP/2 multiplexed server-streaming efficiency.
3. **Cluster Deployment Ready**: Passing `0.0.0.0:50051` to `server.py` and `<server-node>:50051` to `client.py` allows seamless multi-node execution across HPC/SLURM clusters or LAN hosts.
