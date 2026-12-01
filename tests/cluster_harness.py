"""Reusable harness that runs a real Raft cluster end to end.

The harness starts real RaftNode, ChatServer, and ChatClient objects on
OS-assigned ports, so an integration test drives the same code paths a deployed
cluster uses. Nothing here is faked.
"""

from __future__ import annotations

import asyncio
import socket
from collections.abc import Callable
from dataclasses import dataclass
from typing import cast

from chat_server.raft_client import RaftClient
from chat_server.server import ChatServer
from client.client import ChatClient
from raft.node import RaftNode
from raft.types import NodeId, PeerAddress, RaftConfig, Role

# Test-friendly Raft timings. The heartbeat must stay below the lower election
# timeout, and the election timeout must be long enough that a healthy leader is
# not replaced mid-test.
ELECTION_TIMEOUT_RANGE = (0.3, 0.6)
HEARTBEAT_INTERVAL = 0.05

# Default per-wait budget. Generous, because a 5-node cluster on a loaded machine
# can take a moment to elect a leader and replicate.
DEFAULT_TIMEOUT = 10.0

# The chat client's own request timeout. The 0.5s default is too tight for a real
# cluster, where a proposal may be forwarded to a leader on another node.
CLIENT_REQUEST_TIMEOUT = 5.0


def free_port() -> int:
    """Return an OS-assigned free TCP port."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return cast(int, sock.getsockname()[1])


async def wait_for_condition(
    predicate: Callable[[], bool],
    timeout: float = DEFAULT_TIMEOUT,
    interval: float = 0.01,
) -> None:
    """Poll predicate until it is true, or raise AssertionError on timeout."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if predicate():
            return
        await asyncio.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s")


@dataclass
class _ChatServerHandle:
    """One chat server and the Raft client that connects it to its node."""

    server_id: str
    node_id: NodeId
    host: str
    port: int
    server: ChatServer
    raft_client: RaftClient


class Cluster:
    """A running cluster of Raft nodes, chat servers, and chat clients."""

    def __init__(
        self,
        node_count: int = 3,
        servers_per_node: int = 1,
        host: str = "127.0.0.1",
    ) -> None:
        """Allocate ports and build the Raft nodes and chat servers."""
        self.host = host
        self.node_count = node_count
        self.servers_per_node = servers_per_node

        self.node_ids: list[NodeId] = [NodeId(f"node{i}") for i in range(1, node_count + 1)]
        self.peer_ports: dict[NodeId, int] = {nid: free_port() for nid in self.node_ids}
        self.chat_api_ports: dict[NodeId, int] = {nid: free_port() for nid in self.node_ids}

        self.nodes: dict[NodeId, RaftNode] = {}
        self.servers: dict[str, _ChatServerHandle] = {}
        self.clients: list[ChatClient] = []
        self._client_counter = 0

        for node_id in self.node_ids:
            self.nodes[node_id] = RaftNode(self._raft_config(node_id))

        for node_id in self.node_ids:
            for index in range(1, servers_per_node + 1):
                server_id = f"{node_id}-chat{index}"
                self.servers[server_id] = self._build_server(server_id, node_id)

    # ------------------------------------------------------------------
    # Construction helpers
    # ------------------------------------------------------------------

    def _raft_config(self, node_id: NodeId) -> RaftConfig:
        """Build the RaftConfig for one node, wired to every other node."""
        peers = {
            other: PeerAddress(node_id=other, host=self.host, port=self.peer_ports[other])
            for other in self.node_ids
            if other != node_id
        }
        return RaftConfig(
            node_id=node_id,
            peers=peers,
            peer_host=self.host,
            peer_port=self.peer_ports[node_id],
            chat_api_host=self.host,
            chat_api_port=self.chat_api_ports[node_id],
            election_timeout_range=ELECTION_TIMEOUT_RANGE,
            heartbeat_interval=HEARTBEAT_INTERVAL,
        )

    def _build_server(self, server_id: str, node_id: NodeId) -> _ChatServerHandle:
        """Build a chat server bound to port 0, pinned to node_id."""
        raft_client = RaftClient(self.host, self.chat_api_ports[node_id])
        server = ChatServer(self.host, 0, raft_client)
        return _ChatServerHandle(
            server_id=server_id,
            node_id=node_id,
            host=self.host,
            port=0,
            server=server,
            raft_client=raft_client,
        )

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Start every Raft node, wait for a leader, then start every chat server."""
        for node in self.nodes.values():
            await node.start()
        await self.wait_for_leader()
        for handle in self.servers.values():
            await self._start_server(handle)

    async def _start_server(self, handle: _ChatServerHandle) -> None:
        """Start one chat server and record the port it bound to."""
        await handle.server.start_chat_server()
        assert handle.server.server is not None
        handle.port = handle.server.server.sockets[0].getsockname()[1]

    async def stop(self) -> None:
        """Close every client, then every chat server, then every Raft node."""
        for client in self.clients:
            await client.close()
        self.clients.clear()

        for handle in self.servers.values():
            await handle.server.stop()

        for node in self.nodes.values():
            await node.stop()

    # ------------------------------------------------------------------
    # Cluster state
    # ------------------------------------------------------------------

    def running_nodes(self) -> list[RaftNode]:
        """Return every node that is currently running."""
        return [node for node in self.nodes.values() if node.running]

    def leader(self) -> RaftNode:
        """Return the single current leader, or raise AssertionError."""
        leaders = [node for node in self.running_nodes() if node.role is Role.LEADER]
        assert len(leaders) == 1, f"expected exactly one leader, found {len(leaders)}"
        return leaders[0]

    def leader_id(self) -> NodeId:
        """Return the current leader's node id."""
        return self.leader().node_id

    def followers(self) -> list[RaftNode]:
        """Return every running node that is not the leader."""
        return [node for node in self.running_nodes() if node.role is not Role.LEADER]

    def follower_id(self) -> NodeId:
        """Return the id of a running node that is not the leader."""
        return self.followers()[0].node_id

    def server_for(self, node_id: NodeId) -> _ChatServerHandle:
        """Return the first chat server pinned to node_id."""
        for handle in self.servers.values():
            if handle.node_id == node_id:
                return handle
        raise KeyError(f"no chat server pinned to {node_id}")

    def server_id_for(self, node_id: NodeId) -> str:
        """Return the id of the first chat server pinned to node_id."""
        return self.server_for(node_id).server_id

    async def wait_for_leader(self, timeout: float = DEFAULT_TIMEOUT) -> RaftNode:
        """Wait until exactly one leader exists and every running node agrees on it."""
        await wait_for_condition(self._leader_agreed, timeout=timeout)
        return self.leader()

    def _leader_agreed(self) -> bool:
        """Return whether one leader exists and every running node names it."""
        nodes = self.running_nodes()
        leaders = [node for node in nodes if node.role is Role.LEADER]
        if len(leaders) != 1:
            return False
        leader_id = leaders[0].node_id
        return all(node.leader_id == leader_id for node in nodes)

    async def wait_for_convergence(self, timeout: float = DEFAULT_TIMEOUT) -> None:
        """Wait until every running node shares a commit index and log prefix."""
        await wait_for_condition(self._converged, timeout=timeout)

    def _converged(self) -> bool:
        """Return whether every running node agrees on the committed log."""
        nodes = self.running_nodes()
        if not nodes:
            return False
        commit_index = min(node.commit_index for node in nodes)
        if any(node.commit_index != commit_index for node in nodes):
            return False
        reference = nodes[0].log[:commit_index]
        return all(node.log[:commit_index] == reference for node in nodes)

    # ------------------------------------------------------------------
    # Node failure and recovery
    # ------------------------------------------------------------------

    async def stop_node(self, node_id: NodeId) -> None:
        """Stop a node and every chat server pinned to it."""
        for handle in self.servers.values():
            if handle.node_id == node_id:
                await handle.server.stop()
        await self.nodes[node_id].stop()

    async def restart_node(self, node_id: NodeId) -> None:
        """Start a fresh RaftNode for node_id and restart its chat servers.

        The node has no persistence, so it comes back with an empty log and
        re-syncs from the current leader.
        """
        self.nodes[node_id] = RaftNode(self._raft_config(node_id))
        await self.nodes[node_id].start()
        for handle in self.servers.values():
            if handle.node_id == node_id:
                handle.raft_client = RaftClient(self.host, self.chat_api_ports[node_id])
                handle.server = ChatServer(self.host, 0, handle.raft_client)
                await self._start_server(handle)

    # ------------------------------------------------------------------
    # Clients
    # ------------------------------------------------------------------

    async def connect_client(
        self,
        server_id: str,
        username: str,
        request_timeout: float = CLIENT_REQUEST_TIMEOUT,
        filename: str | None = None,
    ) -> ChatClient:
        """Connect a real ChatClient to one chat server and return it."""
        handle = self.servers[server_id]
        if filename is None:
            self._client_counter += 1
            filename = f"history_{self._client_counter}_{username}.jsonl"
        client = ChatClient(
            handle.host,
            handle.port,
            username,
            filename,
            request_timeout=request_timeout,
        )
        await client.connect()
        self.clients.append(client)
        return client

    async def connect_clients(
        self,
        server_id: str,
        usernames: list[str],
        request_timeout: float = CLIENT_REQUEST_TIMEOUT,
    ) -> list[ChatClient]:
        """Connect one client per username to the same chat server."""
        return [
            await self.connect_client(server_id, username, request_timeout)
            for username in usernames
        ]


def messages_of(client: ChatClient) -> list[tuple[str, str]]:
    """Return (sender, text) for every message in a client's local history."""
    return [(message.sender, message.text) for message in client.history_writer.all_messages()]


async def wait_for_messages(
    client: ChatClient,
    count: int,
    timeout: float = DEFAULT_TIMEOUT,
) -> list[tuple[str, str]]:
    """Wait until a client's local history holds at least count messages."""
    await wait_for_condition(
        lambda: len(client.history_writer.all_messages()) >= count, timeout=timeout
    )
    return messages_of(client)
