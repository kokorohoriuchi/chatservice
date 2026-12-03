# Deployment

How to run the cluster across the three university VMs `svm-11`, `svm-11-2`, and
`svm-11-3`, reached through the jump host `melkki.cs.helsinki.fi`. Replace
`<user>` with your university username.

## 1. Get each VM's IP

```bash
ssh -J <user>@melkki.cs.helsinki.fi <user>@svm-11.cs.helsinki.fi hostname -I
```

Note the first address. Repeat for `svm-11-2` and `svm-11-3`. Call them `IP1`,
`IP2`, and `IP3`.

## 2. Create config.json

```json
{
  "raft_nodes": {
    "node1": { "host": "IP1", "peer_port": 7001, "chat_api_port": 8001 },
    "node2": { "host": "IP2", "peer_port": 7002, "chat_api_port": 8002 },
    "node3": { "host": "IP3", "peer_port": 7003, "chat_api_port": 8003 }
  },
  "chat_servers": {
    "chat1": { "host": "IP1", "port": 9001, "raft_node": "node1" },
    "chat2": { "host": "IP2", "port": 9002, "raft_node": "node2" },
    "chat3": { "host": "IP3", "port": 9003, "raft_node": "node3" }
  },
  "logging": { "level": "INFO" }
}
```

## 3. Provision each VM

```bash
ssh -J <user>@melkki.cs.helsinki.fi <user>@svm-11.cs.helsinki.fi
git clone https://github.com/kokorohoriuchi/chatservice.git   # first time only
cd chatservice && git pull
curl -LsSf https://astral.sh/uv/install.sh | sh               # only if uv is missing
source $HOME/.local/bin/env
uv sync
rm -f client/history_*.jsonl
```

## 4. Copy config.json to each VM

```bash
scp -o ProxyJump=<user>@melkki.cs.helsinki.fi config.json \
  <user>@svm-11.cs.helsinki.fi:~/chatservice/config.json
```

Repeat for `svm-11-2` and `svm-11-3`.

## 5. Start the processes

Use Terminator. One tab per VM, each split into three panes. Start all Raft nodes
first, then chat servers, then clients. `Ctrl+Shift+T` opens a new tab.

In each pane, open a shell on the VM.

```bash
ssh -J <user>@melkki.cs.helsinki.fi <user>@svm-11.cs.helsinki.fi
cd ~/chatservice && source $HOME/.local/bin/env
```

Raft node (`node1` on `svm-11`, `node2` on `svm-11-2`, `node3` on
`svm-11-3`).

```bash
uv run python -m raft --config config.json --node-id node1
```

Chat server (`chat1`/`chat2`/`chat3`).

```bash
uv run python -m chat_server --config config.json --server-id chat1
```

Client.

```bash
uv run python -m client --host IP1 --port 9001 --username user1 --filename history_user1.jsonl
```

## 6. Connect a new client

```bash
ssh -J <user>@melkki.cs.helsinki.fi <user>@svm-11.cs.helsinki.fi
cd ~/chatservice && source $HOME/.local/bin/env
uv run python -m client --host IP1 --port 9001 --username alice --filename history_alice.jsonl
```

## 7. Stop

Press `Ctrl+C` in each pane.
