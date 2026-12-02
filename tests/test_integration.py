"""Integration tests that run a real cluster end to end.

Every test starts real RaftNode, ChatServer, and ChatClient objects on
OS-assigned ports and drives messages through the full path: client -> chat
server -> Raft -> commit -> broadcast -> every client. Nothing is faked, so a
passing test means the whole system worked together.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path

import pytest

from client.client import ChatClient
from raft.types import NodeId, Role
from tests.cluster_harness import (
    Cluster,
    messages_of,
    wait_for_messages,
)

ClusterFactory = Callable[..., Awaitable[Cluster]]


@pytest.fixture
async def cluster_factory(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> AsyncIterator[ClusterFactory]:
    """Run clusters in an isolated working directory and stop them afterwards."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "client").mkdir()
    created: list[Cluster] = []

    async def factory(node_count: int = 3, servers_per_node: int = 1) -> Cluster:
        cluster = Cluster(node_count=node_count, servers_per_node=servers_per_node)
        await cluster.start()
        created.append(cluster)
        return cluster

    yield factory

    for cluster in created:
        await cluster.stop()


@pytest.fixture
async def cluster(cluster_factory: ClusterFactory) -> Cluster:
    """A started three-node cluster with one chat server per node."""
    return await cluster_factory(node_count=3, servers_per_node=1)


# ----------------------------------------------------------------------
# 1. Happy path
# ----------------------------------------------------------------------


async def test_happy_path_every_client_sends_and_receives(cluster: Cluster) -> None:
    """Three nodes, three servers, three clients: each sends and receives all three."""
    clients = [
        await cluster.connect_client(cluster.server_id_for(node_id), f"user{index}")
        for index, node_id in enumerate(cluster.node_ids, start=1)
    ]

    for index, client in enumerate(clients, start=1):
        await client.send_message(f"hello from user{index}")

    expected = {(f"user{index}", f"hello from user{index}") for index in range(1, 4)}
    for client in clients:
        received = await wait_for_messages(client, 3)
        assert set(received) == expected


# ----------------------------------------------------------------------
# 2. Scale
# ----------------------------------------------------------------------


async def test_scale_five_nodes_ten_servers_twenty_clients(
    cluster_factory: ClusterFactory,
) -> None:
    """Five nodes, ten servers, twenty clients: all clients converge on every message."""
    cluster = await cluster_factory(node_count=5, servers_per_node=2)

    clients: list[ChatClient] = []
    for server_id in cluster.servers:
        clients.extend(
            await cluster.connect_clients(server_id, [f"{server_id}-a", f"{server_id}-b"])
        )
    assert len(clients) == 20

    senders = clients[:5]
    for index, client in enumerate(senders, start=1):
        await client.send_message(f"scale message {index}")

    expected = {
        (client.username, f"scale message {index}")
        for index, client in enumerate(senders, start=1)
    }
    for client in clients:
        received = await wait_for_messages(client, 5)
        assert set(received) == expected


# ----------------------------------------------------------------------
# 3. Fault tolerance: leader failure and recovery
# ----------------------------------------------------------------------


async def test_leader_failure_elects_new_leader_and_recovers(cluster: Cluster) -> None:
    """A committed message survives the leader's death, and the old leader re-syncs."""
    clients_by_node: dict[NodeId, ChatClient] = {}
    for index, node_id in enumerate(cluster.node_ids, start=1):
        clients_by_node[node_id] = await cluster.connect_client(
            cluster.server_id_for(node_id), f"user{index}"
        )

    await clients_by_node[cluster.leader_id()].send_message("before failure")
    for client in clients_by_node.values():
        await wait_for_messages(client, 1)

    old_leader = cluster.leader_id()
    await cluster.stop_node(old_leader)

    new_leader = await cluster.wait_for_leader()
    assert new_leader.node_id != old_leader

    survivor = next(nid for nid in cluster.node_ids if nid != old_leader)
    await clients_by_node[survivor].send_message("after failure")

    for node_id, client in clients_by_node.items():
        if node_id == old_leader:
            continue
        received = await wait_for_messages(client, 2)
        assert {"before failure", "after failure"} <= {text for _, text in received}

    await cluster.restart_node(old_leader)
    await cluster.wait_for_convergence()

    recovered = cluster.nodes[old_leader]
    recovered_texts = [entry.command.payload["text"] for entry in recovered.log]
    assert "before failure" in recovered_texts
    assert "after failure" in recovered_texts


# ----------------------------------------------------------------------
# 4. Late join: a client receives the history it missed
# ----------------------------------------------------------------------


async def test_late_joining_client_receives_missed_history(cluster: Cluster) -> None:
    """A client that was offline for messages 3-4 receives them when it rejoins."""
    server_id = cluster.server_id_for(cluster.node_ids[0])
    alice = await cluster.connect_client(server_id, "alice")

    await alice.send_message("message 1")
    await alice.send_message("message 2")
    await wait_for_messages(alice, 2)

    bob = await cluster.connect_client(server_id, "bob", filename="history_bob.jsonl")
    assert messages_of(bob) == [("alice", "message 1"), ("alice", "message 2")]

    await bob.close()
    cluster.clients.remove(bob)

    await alice.send_message("message 3")
    await alice.send_message("message 4")
    await wait_for_messages(alice, 4)

    bob = await cluster.connect_client(server_id, "bob", filename="history_bob.jsonl")
    received = await wait_for_messages(bob, 4)
    assert received == [
        ("alice", "message 1"),
        ("alice", "message 2"),
        ("alice", "message 3"),
        ("alice", "message 4"),
    ]


async def test_joining_client_prints_received_history(
    cluster: Cluster, capsys: pytest.CaptureFixture[str]
) -> None:
    """A joining client prints the history it receives, not only live messages."""
    server_id = cluster.server_id_for(cluster.node_ids[0])
    alice = await cluster.connect_client(server_id, "alice")
    await alice.send_message("hello history")
    await wait_for_messages(alice, 1)

    capsys.readouterr()  # Discard everything printed before the join.

    jason = await cluster.connect_client(server_id, "jason")
    await wait_for_messages(jason, 1)

    assert "[alice] hello history" in capsys.readouterr().out


# ----------------------------------------------------------------------
# 5. Consensus: a single leader
# ----------------------------------------------------------------------


async def test_single_leader_consensus(cluster: Cluster) -> None:
    """Exactly one leader exists and every node agrees on who it is."""
    await cluster.wait_for_leader()
    leaders = [node for node in cluster.nodes.values() if node.role is Role.LEADER]
    assert len(leaders) == 1
    leader_id = leaders[0].node_id
    for node in cluster.nodes.values():
        assert node.leader_id == leader_id


# ----------------------------------------------------------------------
# 6. Follower forwarding
# ----------------------------------------------------------------------


async def test_client_on_follower_server_can_send(cluster: Cluster) -> None:
    """A client pinned to a follower's chat server still gets its message committed."""
    follower_id = cluster.follower_id()
    sender = await cluster.connect_client(cluster.server_id_for(follower_id), "follower-sender")
    receiver = await cluster.connect_client(
        cluster.server_id_for(cluster.leader_id()), "leader-receiver"
    )

    await sender.send_message("forwarded message")
    received = await wait_for_messages(receiver, 1)
    assert received == [("follower-sender", "forwarded message")]


# ----------------------------------------------------------------------
# 7. Log consistency
# ----------------------------------------------------------------------


async def test_log_consistency_across_nodes(cluster: Cluster) -> None:
    """After commits, every node's log is identical up to the commit index."""
    clients = [
        await cluster.connect_client(cluster.server_id_for(node_id), f"user{index}")
        for index, node_id in enumerate(cluster.node_ids, start=1)
    ]
    for index, client in enumerate(clients, start=1):
        await client.send_message(f"message {index}")
    for client in clients:
        await wait_for_messages(client, 3)

    await cluster.wait_for_convergence()
    commit_index = min(node.commit_index for node in cluster.nodes.values())
    assert commit_index == 3
    reference = cluster.nodes[cluster.node_ids[0]].log[:commit_index]
    for node in cluster.nodes.values():
        assert node.log[:commit_index] == reference


# ----------------------------------------------------------------------
# 8. Ordering and synchronization
# ----------------------------------------------------------------------


async def test_all_clients_receive_same_order(cluster: Cluster) -> None:
    """Every client observes the messages in the same log-index order."""
    clients = [
        await cluster.connect_client(cluster.server_id_for(node_id), f"user{index}")
        for index, node_id in enumerate(cluster.node_ids, start=1)
    ]
    for index, client in enumerate(clients, start=1):
        await client.send_message(f"ordered {index}")
    for client in clients:
        await wait_for_messages(client, 3)

    orders = [
        [message.log_index for message in client.history_writer.all_messages()]
        for client in clients
    ]
    assert all(order == orders[0] for order in orders)
    assert orders[0] == [1, 2, 3]


# ----------------------------------------------------------------------
# 9. Majority fault tolerance
# ----------------------------------------------------------------------


async def test_majority_fault_tolerance(cluster_factory: ClusterFactory) -> None:
    """Five nodes: two failures still commit, a third failure stops commits."""
    cluster = await cluster_factory(node_count=5, servers_per_node=1)
    leader_id = cluster.leader_id()
    follower_ids = [nid for nid in cluster.node_ids if nid != leader_id]

    await cluster.stop_node(follower_ids[0])
    await cluster.stop_node(follower_ids[1])

    sender = await cluster.connect_client(cluster.server_id_for(leader_id), "sender")
    await sender.send_message("with majority")
    received = await wait_for_messages(sender, 1)
    assert received == [("sender", "with majority")]

    await cluster.stop_node(follower_ids[2])
    await sender.send_message("without majority")
    await asyncio.sleep(1.0)
    assert len(sender.history_writer.all_messages()) == 1


# ----------------------------------------------------------------------
# 10. Recovery: a restarted follower re-syncs
# ----------------------------------------------------------------------


async def test_follower_recovers_missed_messages(cluster: Cluster) -> None:
    """A restarted follower re-syncs every message it missed while down."""
    clients_by_node: dict[NodeId, ChatClient] = {}
    for index, node_id in enumerate(cluster.node_ids, start=1):
        clients_by_node[node_id] = await cluster.connect_client(
            cluster.server_id_for(node_id), f"user{index}"
        )

    leader_id = cluster.leader_id()
    sender = clients_by_node[leader_id]

    await sender.send_message("before stop")
    for client in clients_by_node.values():
        await wait_for_messages(client, 1)

    follower_id = next(nid for nid in cluster.node_ids if nid != leader_id)
    await cluster.stop_node(follower_id)

    await sender.send_message("while down 1")
    await sender.send_message("while down 2")
    for node_id, client in clients_by_node.items():
        if node_id == follower_id:
            continue
        await wait_for_messages(client, 3)

    await cluster.restart_node(follower_id)
    await cluster.wait_for_convergence()

    recovered = cluster.nodes[follower_id]
    recovered_texts = [entry.command.payload["text"] for entry in recovered.log]
    assert recovered_texts == ["before stop", "while down 1", "while down 2"]
