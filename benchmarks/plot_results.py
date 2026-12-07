#!/usr/bin/env python3
"""Generate empirical performance plots for CoDoc gRPC Server."""

import csv
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "benchmarks" / "results"
PLOTS = ROOT / "docs" / "plots"

plt.rcParams.update({
    "figure.dpi": 150,
    "axes.grid": True,
    "grid.alpha": 0.3,
    "font.size": 10,
    "axes.titlesize": 11.5,
    "axes.titleweight": "bold",
})


def load_csv(path: Path):
    with open(path, "r", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def main():
    PLOTS.mkdir(parents=True, exist_ok=True)
    edits = load_csv(RESULTS / "concurrent_edits.csv")
    fanout = load_csv(RESULTS / "broadcast_fanout.csv")

    fig, axes = plt.subplots(1, 3, figsize=(15, 4.6))

    # 1. Throughput vs Concurrent Clients
    xs = [int(r["concurrent_clients"]) for r in edits]
    axes[0].plot(xs, [float(r["throughput_ops_s"]) for r in edits], "o-", color="#2563eb", linewidth=2)
    axes[0].set_title("Concurrent Edit Throughput")
    axes[0].set_xlabel("Concurrent Editor Clients")
    axes[0].set_ylabel("Throughput (edits / sec)")
    axes[0].set_xticks(xs)

    # 2. Edit RPC Latency Percentiles
    axes[1].plot(xs, [float(r["p50_ms"]) for r in edits], "o-", color="#059669", linewidth=2, label="p50")
    axes[1].plot(xs, [float(r["p95_ms"]) for r in edits], "s-", color="#f59e0b", linewidth=2, label="p95")
    axes[1].plot(xs, [float(r["p99_ms"]) for r in edits], "^-", color="#dc2626", linewidth=2, label="p99")
    axes[1].set_title("EditDocument RPC Latency")
    axes[1].set_xlabel("Concurrent Editor Clients")
    axes[1].set_ylabel("Latency (ms)")
    axes[1].set_xticks(xs)
    axes[1].legend()

    # 3. Server-Streaming Push Fan-Out Latency
    sx = [int(r["subscribers"]) for r in fanout]
    axes[2].plot(sx, [float(r["p50_ms"]) for r in fanout], "o-", color="#059669", linewidth=2, label="p50")
    axes[2].plot(sx, [float(r["p95_ms"]) for r in fanout], "s-", color="#f59e0b", linewidth=2, label="p95")
    axes[2].plot(sx, [float(r["p99_ms"]) for r in fanout], "^-", color="#dc2626", linewidth=2, label="p99")
    axes[2].set_title("Push Update Delivery Latency vs. Subscribers")
    axes[2].set_xlabel("Active Streaming Subscribers")
    axes[2].set_ylabel("End-to-End Push Latency (ms)")
    axes[2].set_xticks(sx)
    axes[2].legend()

    fig.tight_layout()
    out = PLOTS / "codoc_performance.png"
    fig.savefig(out, bbox_inches="tight")
    plt.close(fig)
    print(f"Generated {out}")


if __name__ == "__main__":
    main()
