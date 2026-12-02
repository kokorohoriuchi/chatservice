#!/usr/bin/env python3
"""Boot the whole distributed chat cluster locally for manual testing.

Starts one process per Raft node and one per chat server from the cluster
configuration, waits until the chat servers accept connections, and prints how to
connect a client. Press Ctrl+C to shut everything down.

Run from the repository root:

    uv run python scripts/run_cluster.py
"""

from __future__ import annotations

import shutil
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from config import ClusterConfig, load_config  # noqa: E402

# How long to wait for a process to open its port before giving up.
STARTUP_TIMEOUT = 15.0

# Defaults for the cluster configuration and per-process logs.
CONFIG_PATH = "config.json"
LOG_DIR = "logs"


def port_is_open(host: str, port: int) -> bool:
    """Return whether a TCP connection to host:port succeeds."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.2)
        return sock.connect_ex((host, port)) == 0


def wait_for_port(host: str, port: int, timeout: float = STARTUP_TIMEOUT) -> bool:
    """Wait until host:port accepts connections, or return False on timeout."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if port_is_open(host, port):
            return True
        time.sleep(0.1)
    return False


def spawn(command: list[str]) -> subprocess.Popen[bytes]:
    """Start a child process from the repository root, inheriting stdio."""
    return subprocess.Popen(command, cwd=REPO_ROOT)


def main() -> int:
    """Start the cluster, wait for it to be ready, and run until interrupted."""
    config_path = REPO_ROOT / CONFIG_PATH
    if not config_path.exists():
        print(f"error: configuration file not found: {config_path}", file=sys.stderr)
        print("hint: copy config.example.json to config.json first.", file=sys.stderr)
        return 1

    cluster: ClusterConfig = load_config(config_path)

    log_dir = REPO_ROOT / LOG_DIR
    if log_dir.exists():
        shutil.rmtree(log_dir)
    log_dir.mkdir(parents=True, exist_ok=True)

    processes: list[subprocess.Popen[bytes]] = []
    reported: set[int] = set()
    stopped = False

    def shutdown() -> None:
        """Terminate every child process, then force-kill any that linger."""
        nonlocal stopped
        if stopped:
            return
        stopped = True
        print("\nShutting down...")
        for process in processes:
            if process.poll() is None:
                process.terminate()
        deadline = time.monotonic() + 5.0
        for process in processes:
            remaining = max(0.0, deadline - time.monotonic())
            try:
                process.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                process.kill()
        print("All processes stopped.")

    def handle_sigterm(*_: object) -> None:
        """Turn SIGTERM into a KeyboardInterrupt so the finally block runs."""
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, handle_sigterm)

    try:
        for node_id in cluster.raft_nodes:
            processes.append(
                spawn(
                    [
                        sys.executable,
                        "-m",
                        "raft",
                        "--config",
                        str(config_path),
                        "--node-id",
                        node_id,
                    ]
                )
            )
        print(f"Started {len(cluster.raft_nodes)} Raft node(s).")

        # A chat server connects to its node's chat API on startup, so the node
        # must be listening first.
        for node_id, node in cluster.raft_nodes.items():
            if not wait_for_port(node.host, node.chat_api_port):
                print(
                    f"error: Raft node {node_id} did not open {node.host}:{node.chat_api_port}",
                    file=sys.stderr,
                )
                return 1

        for server_id in cluster.chat_servers:
            processes.append(
                spawn(
                    [
                        sys.executable,
                        "-m",
                        "chat_server",
                        "--config",
                        str(config_path),
                        "--server-id",
                        server_id,
                    ]
                )
            )
        print(f"Started {len(cluster.chat_servers)} chat server(s).")

        for server_id, server in cluster.chat_servers.items():
            if not wait_for_port(server.host, server.port):
                print(
                    f"error: chat server {server_id} did not open {server.host}:{server.port}",
                    file=sys.stderr,
                )
                return 1

        print()
        print("Cluster is running. Chat servers:")
        for server_id, server in cluster.chat_servers.items():
            print(
                f"  {server_id}: ws://{server.host}:{server.port}  "
                f"(raft node {server.raft_node_id})"
            )
        print(f"Logs: {log_dir}")
        print()
        print("Connect a client in another terminal, for example:")
        first = next(iter(cluster.chat_servers.values()))
        print(
            f"  uv run python -m client --host {first.host} --port {first.port} "
            f"--username alice --filename history_alice.jsonl"
        )
        print("Press Ctrl+C to stop.")

        while True:
            time.sleep(0.5)
            for process in processes:
                if process.poll() is not None and process.pid not in reported:
                    reported.add(process.pid)
                    print(
                        f"warning: a process exited with code {process.returncode}",
                        file=sys.stderr,
                    )
    except KeyboardInterrupt:
        pass
    finally:
        shutdown()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
