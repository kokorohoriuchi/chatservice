# Distributed Chat with Raft

A distributed group chat based on Raft implementation, written in
Python. Chat messages are replicated through Raft and broadcast to every client
only after they are committed. All state is held in memory.

## Prerequisites

- Python 3.12 or newer. `uv` can install it for you.
- [uv](https://docs.astral.sh/uv/) for project and dependency management.

## Development installation

```bash
uv sync
```

This creates `.venv` and installs the development dependencies.

Run the checks.

```bash
uv run pytest
uv run ruff check .
uv run mypy .
```

## Project structure

The project contains the `raft/` consensus package, the `chat_server/` and
`client/` chat packages, the `tests/` suite, the `scripts/` helpers, and the
`docs/` documentation, alongside the shared `config.py`, `logging_setup.py`, and
`metrics.py` modules.

## Configuration

`config.example.json` describes a three-node cluster on localhost. Copy it to
`config.json`, which is gitignored, and edit it for your setup.

```bash
cp config.example.json config.json
```

Each Raft node declares a peer port for talking to other Raft nodes and a chat
API port for talking to its local chat server. Each chat server declares a client
port and names the Raft node it is pinned to.

## Running the cluster locally

`scripts/run_cluster.py` boots the whole cluster from `config.json`: one process
per Raft node and one per chat server. It waits until the chat servers accept
connections, prints how to connect a client, and shuts everything down on Ctrl+C.

```bash
uv run python scripts/run_cluster.py
```

See [scripts/README.md](scripts/README.md) for the options and how to connect a
client.

## Running the client

The client is a plain terminal program. It connects to a chat server over a
WebSocket, prints incoming messages, and sends whatever you type.

```bash
uv run python -m client \
  --host 127.0.0.1 --port 9001 \
  --username alice --filename history_alice.jsonl
```

Type a message and press Enter to send it. Press Ctrl+D (or Ctrl+C) to leave.

## Deployment

See [docs/deployment.md](docs/deployment.md) for the step-by-step guide to
running the cluster across the three university VMs.

## Work division

This is a rough division of each person's main responsibility

| Person | Area             | Files                     |
| ------ | ---------------- | ------------------------- |
| 1      | Raft elections   | `raft/election.py`        |
| 2      | Raft replication | `raft/replication.py`     |
| 3      | Networking       | `raft/networking/`        |
| 4      | Chat application | `chat_server/`, `client/` |

## Documentation

- [docs/architecture.md](docs/architecture.md) shows diagrams of the architecture
- [docs/deployment.md](docs/deployment.md) describes the multi-VM deployment
- [scripts/README.md](scripts/README.md) documents the local launcher, the
  benchmark, and the metrics report
