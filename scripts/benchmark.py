#!/usr/bin/env python3
"""Drive a real cluster with load and report the collected metrics.

Boots a cluster of Raft nodes and chat servers, connects clients spread across
every chat server, sends a fixed number of uniquely texted messages, waits for
delivery, then prints a per-metric summary. Servers and nodes scale
independently, so the two axes can be measured separately.

Run from the repository root:

    uv run python scripts/benchmark.py --nodes 3 --servers-per-node 2 --clients 6 --messages 300
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import io
import os
import shutil
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from metrics import MetricsCollector, summarize  # noqa: E402
from tests.cluster_harness import Cluster, wait_for_condition  # noqa: E402


def parse_args() -> argparse.Namespace:
    """Parse the benchmark command line arguments."""
    parser = argparse.ArgumentParser(description="Benchmark the distributed chat cluster.")
    parser.add_argument("--nodes", type=int, default=3, help="Number of Raft nodes.")
    parser.add_argument(
        "--servers-per-node", type=int, default=1, help="Chat servers pinned to each Raft node."
    )
    parser.add_argument("--clients", type=int, default=3, help="Number of chat clients.")
    parser.add_argument("--messages", type=int, default=100, help="Total messages to send.")
    parser.add_argument(
        "--rate", type=float, default=0.0, help="Messages per second, or 0 for unthrottled."
    )
    parser.add_argument("--out", default="benchmark_out", help="Directory for metrics files.")
    return parser.parse_args()


async def run(args: argparse.Namespace) -> None:
    """Run one benchmark pass and print the metric summary."""
    out_dir = REPO_ROOT / args.out
    if out_dir.exists():
        shutil.rmtree(out_dir)
    (out_dir / "client").mkdir(parents=True, exist_ok=True)

    # The client writes its history and metrics relative to the working
    # directory, so run the whole benchmark from the output directory.
    os.chdir(out_dir)

    cluster = Cluster(node_count=args.nodes, servers_per_node=args.servers_per_node)
    for node_id, node in cluster.nodes.items():
        node.metrics = MetricsCollector(out_dir / f"metrics_node_{node_id}.jsonl")

    await cluster.start()

    server_ids = list(cluster.servers)
    clients = []
    for index in range(args.clients):
        server_id = server_ids[index % len(server_ids)]
        clients.append(await cluster.connect_client(server_id, f"user{index}"))

    interval = 1.0 / args.rate if args.rate > 0 else 0.0
    # The client prints every received message. Silence that so the summary is
    # readable.
    with contextlib.redirect_stdout(io.StringIO()):
        for index in range(args.messages):
            client = clients[index % len(clients)]
            await client.send_message(f"msg-{index:05d}")
            if interval:
                await asyncio.sleep(interval)

        await wait_for_condition(
            lambda: all(len(c.history_writer.all_messages()) >= args.messages for c in clients),
            timeout=60.0,
        )

        await cluster.stop()

    print()
    print(f"nodes={args.nodes} servers_per_node={args.servers_per_node} "
          f"clients={args.clients} messages={args.messages} rate={args.rate}")
    for path in sorted(out_dir.glob("metrics_*.jsonl")):
        print()
        print(path.name)
        for metric, stats in summarize(path).items():
            unit = "msg/s" if metric == "THROUGHPUT" else "ms"
            print(
                f"  {metric:<18} n={int(stats['count']):<5} "
                f"mean={stats['mean']:<10} p50={stats['p50']:<10} "
                f"p95={stats['p95']:<10} p99={stats['p99']:<10} "
                f"max={stats['max']:<10} ({unit})"
            )


def main() -> int:
    """Parse arguments and run the benchmark."""
    args = parse_args()
    asyncio.run(run(args))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
