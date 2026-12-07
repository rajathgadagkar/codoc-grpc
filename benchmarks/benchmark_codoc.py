#!/usr/bin/env python3
"""Performance & Concurrency Benchmark Suite for CoDoc gRPC Server.

Measures:
  1. Concurrent Edit Throughput & Latency (p50, p95, p99) across 1, 2, 4, 8, 16 concurrent clients
  2. Real-Time Push Broadcast Fan-out Latency across 1, 2, 4, 8, 16 simultaneous subscribers
"""

import csv
import statistics
import sys
import threading
import time
from concurrent import futures
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import grpc

import document_pb2
import document_pb2_grpc
from server import DocumentServicer

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "benchmarks" / "results"


def start_ephemeral_server():
    srv = grpc.server(futures.ThreadPoolExecutor(max_workers=64))
    document_pb2_grpc.add_DocumentServiceServicer_to_server(DocumentServicer(), srv)
    port = srv.add_insecure_port("127.0.0.1:0")
    srv.start()
    return srv, f"127.0.0.1:{port}"


def bench_concurrent_edits():
    rows = []
    for num_clients in [1, 2, 4, 8, 16]:
        srv, addr = start_ephemeral_server()
        ch = grpc.insecure_channel(addr)
        stub = document_pb2_grpc.DocumentServiceStub(ch)
        stub.CreateDocument(document_pb2.CreateDocumentRequest(name="bench.txt", initial_content="INIT"))

        edits_per_client = 200
        latencies_ms = []
        lat_lock = threading.Lock()
        barrier = threading.Barrier(num_clients)

        def worker(wid):
            wch = grpc.insecure_channel(addr)
            wstub = document_pb2_grpc.DocumentServiceStub(wch)
            local_lats = []
            barrier.wait()
            for k in range(edits_per_client):
                t0 = time.perf_counter()
                wstub.EditDocument(
                    document_pb2.EditDocumentRequest(
                        name="bench.txt", position=0, text="x", editor_id=f"c{wid}"
                    )
                )
                local_lats.append((time.perf_counter() - t0) * 1000.0)
            with lat_lock:
                latencies_ms.extend(local_lats)
            wch.close()

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(num_clients)]
        t_wall_0 = time.perf_counter()
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        wall_s = time.perf_counter() - t_wall_0

        total_ops = num_clients * edits_per_client
        latencies_ms.sort()
        p50 = latencies_ms[int(0.50 * len(latencies_ms))]
        p95 = latencies_ms[int(0.95 * len(latencies_ms))]
        p99 = latencies_ms[int(0.99 * len(latencies_ms))]
        thr = total_ops / wall_s

        rows.append({
            "concurrent_clients": num_clients,
            "total_edits": total_ops,
            "wall_s": round(wall_s, 4),
            "throughput_ops_s": round(thr, 1),
            "p50_ms": round(p50, 3),
            "p95_ms": round(p95, 3),
            "p99_ms": round(p99, 3),
        })
        print(f"[Edits] clients={num_clients:2d}: {thr:7.1f} ops/s | p50={p50:.2f}ms p95={p95:.2f}ms p99={p99:.2f}ms")
        ch.close()
        srv.stop(grace=1).wait()

    out = RESULTS / "concurrent_edits.csv"
    with open(out, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def bench_broadcast_fanout():
    rows = []
    for num_subs in [1, 2, 4, 8, 16]:
        srv, addr = start_ephemeral_server()
        ch = grpc.insecure_channel(addr)
        stub = document_pb2_grpc.DocumentServiceStub(ch)
        stub.CreateDocument(document_pb2.CreateDocumentRequest(name="stream.txt", initial_content="BASE"))

        num_edits = 80
        send_times = {}
        delivery_lats = []
        lat_lock = threading.Lock()
        streams = []
        sub_channels = []
        ready_evt = threading.Event()
        sub_count = [0]

        def sub_worker(sid):
            sch = grpc.insecure_channel(addr)
            sstub = document_pb2_grpc.DocumentServiceStub(sch)
            st = sstub.SubscribeToUpdates(document_pb2.UpdateRequest(name="stream.txt", client_id=f"s{sid}"))
            with lat_lock:
                streams.append(st)
                sub_channels.append(sch)
                sub_count[0] += 1
                if sub_count[0] == num_subs:
                    ready_evt.set()
            try:
                for upd in st:
                    t_recv = time.perf_counter()
                    t_send = send_times.get(upd.version)
                    if t_send is not None:
                        with lat_lock:
                            delivery_lats.append((t_recv - t_send) * 1000.0)
            except grpc.RpcError:
                pass

        threads = [threading.Thread(target=sub_worker, args=(i,), daemon=True) for i in range(num_subs)]
        for t in threads:
            t.start()
        ready_evt.wait(timeout=5.0)
        time.sleep(0.25)

        for k in range(num_edits):
            expected_ver = 2 + k
            send_times[expected_ver] = time.perf_counter()
            stub.EditDocument(
                document_pb2.EditDocumentRequest(name="stream.txt", position=0, text="a", editor_id="writer")
            )
            time.sleep(0.005)

        deadline = time.time() + 3.0
        while len(delivery_lats) < num_edits * num_subs and time.time() < deadline:
            time.sleep(0.02)

        for st in streams:
            st.cancel()
        for sch in sub_channels:
            sch.close()

        delivery_lats.sort()
        mean_ms = statistics.mean(delivery_lats)
        p50 = delivery_lats[int(0.50 * len(delivery_lats))]
        p95 = delivery_lats[int(0.95 * len(delivery_lats))]
        p99 = delivery_lats[int(0.99 * len(delivery_lats))]

        rows.append({
            "subscribers": num_subs,
            "delivered_events": len(delivery_lats),
            "mean_ms": round(mean_ms, 3),
            "p50_ms": round(p50, 3),
            "p95_ms": round(p95, 3),
            "p99_ms": round(p99, 3),
        })
        print(f"[Fanout] subs={num_subs:2d}: delivered={len(delivery_lats):4d} | p50={p50:.2f}ms p95={p95:.2f}ms p99={p99:.2f}ms")
        ch.close()
        srv.stop(grace=1).wait()

    out = RESULTS / "broadcast_fanout.csv"
    with open(out, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def main():
    RESULTS.mkdir(parents=True, exist_ok=True)
    bench_concurrent_edits()
    bench_broadcast_fanout()


if __name__ == "__main__":
    main()
