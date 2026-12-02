# Distributed Chat with Raft

A distributed group chat based on Raft implementation, written in
Python. Each participant machine runs two processes, a chat server and a Raft
node. Chat messages are replicated through Raft and broadcast to every client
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

```text
.
├── chat_server/          # Chat server process
│   ├── server.py         # Client connections and broadcasting
│   ├── message.py        # Chat message types and the client protocol
│   └── raft_client.py    # Client for the local Raft node
├── raft/                 # Raft consensus
│   ├── node.py           # RaftNode, which owns all shared Raft state
│   ├── types.py          # Shared Raft types, the frozen contract
│   ├── election.py       # Leader election and failure detection
│   ├── replication.py    # Log replication and commit tracking
│   └── networking/       # Transport, serialization, and the chat API
├── client/               # Interactive terminal chat client
├── tests/                # Tests
├── docs/
│   ├── architecture.md   # Diagram, message lifecycle, known limitations
├── logging_setup.py      # Per process logging setup
├── config.py             # Cluster configuration schema and loader
└── config.example.json   # Example three-node localhost topology
```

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
The client keeps its own history in a JSONL file under `client/`, so a client
that rejoins catches up on the messages it missed.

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
