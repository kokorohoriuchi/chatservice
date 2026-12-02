# Scripts

Helper scripts for running the project locally.

## `run_cluster.py`

Boots the whole cluster from `config.json`: one process per Raft node and one per
chat server. It waits until the chat servers accept connections, prints their
addresses, and shuts everything down on Ctrl+C.

Run from the repository root.

```bash
uv run python scripts/run_cluster.py
```

It always reads `config.json` and clears the `logs/` directory on startup.

Each process writes its own log under `logs/` (`node-node1.log`,
`chat-chat1.log`). Chat history and metrics files are written under `client/`
and the working directory, and are gitignored.

## Connecting a client

With the cluster running, open another terminal and connect a client to any chat
server. The launcher prints the exact command, but it looks like this.

```bash
uv run python -m client \
  --host 127.0.0.1 --port 9001 \
  --username alice --filename history_alice.jsonl
```

Change `--port` to reach a different chat server (`9001`, `9002`, or `9003` in
the example topology) and `--username` to join under a different name. Type a
message and press Enter to send it. Press Ctrl+D (or Ctrl+C) to leave.
