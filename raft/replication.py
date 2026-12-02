"""Raft log replication and commit tracking.

Every function here takes the RaftNode as its first argument and mutates that
node's state directly. RaftNode's methods are thin delegations to these
functions, so this module is where the replication logic is implemented.

The leader's heartbeat task lives in election.py, because a heartbeat exists to
suppress elections. It calls broadcast_append_entries below.

Log indices are 1-based: entry i is node.log[i - 1], and index 0 means "before
the first entry" with term 0.

Everything runs on a single asyncio loop, so there are no thread races, but the
node's term, role and log can change across every await. Every handler that
awaits re-checks the state it depends on afterwards.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Coroutine, Iterator
from contextlib import contextmanager
from time import perf_counter
from typing import TYPE_CHECKING, Any

from metrics import MetricType
from raft import election
from raft.types import (
    AppendEntries,
    AppendEntriesReply,
    Command,
    LogEntry,
    NodeId,
    ProposalResult,
    Role,
)

if TYPE_CHECKING:
    from raft.node import RaftNode

logger = logging.getLogger(__name__)

# Most entries sent in one AppendEntries, so a follower that is far behind
# catches up in several bounded RPCs instead of one that may time out.
MAX_ENTRIES_PER_RPC = 100

# Replication tasks started by propose. asyncio keeps only weak references to
# tasks, so a reference is held here until each one finishes.
_background_tasks: set[asyncio.Task[None]] = set()


# ----------------------------------------------------------------------
# Log helpers
# ----------------------------------------------------------------------


def _term_at(node: RaftNode, index: int) -> int:
    """Return the term of entry index, or 0 for index 0."""
    if index == 0:
        return 0
    return node.log[index - 1].term


def _entries_from(node: RaftNode, index: int, limit: int | None = None) -> list[LogEntry]:
    """Return the entries starting at index, at most limit of them."""
    entries = node.log[index - 1 :]
    return entries if limit is None else entries[:limit]


def _has_matching_entry(node: RaftNode, index: int, term: int) -> bool:
    """Return whether the log holds an entry at index with the given term.

    This is Raft's Log Matching check: if two logs agree on the term at an
    index, they agree on every entry up to that index.
    """
    if index == 0:
        return True
    return index <= node.last_log_index and _term_at(node, index) == term


def committed_entries(
    node: RaftNode, from_index: int = 1, to_index: int | None = None
) -> list[LogEntry]:
    """Return the committed entries in [from_index, to_index].

    For serving chat history requests. to_index defaults to commit_index, and is
    capped at it, so an uncommitted entry is never returned.
    """
    last = node.commit_index if to_index is None else min(to_index, node.commit_index)
    first = max(from_index, 1)
    if first > last:
        return []
    return node.log[first - 1 : last]


def init_leader_state(node: RaftNode) -> None:
    """Reset next_index and match_index for every peer.

    Called by election.become_leader before the first heartbeat.
    """
    # We assume each follower is up to date. A rejected
    # AppendEntries walks next_index back until the logs match.
    node.next_index = {peer_id: node.last_log_index + 1 for peer_id in node.peers}
    node.match_index = {peer_id: 0 for peer_id in node.peers}


# ----------------------------------------------------------------------
# Proposals
# ----------------------------------------------------------------------


async def propose(node: RaftNode, command: Command) -> ProposalResult:
    """Append a command to the log, or forward it to the leader.

    accepted=True means the entry was appended to the leader's log, not that it
    is committed. The chat server broadcasts only on COMMITTED_ENTRY. There is no
    automatic retry: a retry after a lost reply could append the message twice.
    """
    if node.role == Role.LEADER:
        entry = LogEntry(index=node.last_log_index + 1, term=node.current_term, command=command)
        node.log.append(entry)
        _record_append(node, entry.index)
        logger.debug("node %s appended entry %d term %d", node.node_id, entry.index, entry.term)
        if node.peers:
            # Replicate in the background so the proposer gets its answer
            # without waiting for the slowest follower.
            _spawn(broadcast_append_entries(node))
        else:
            await advance_commit_index(node)
        return ProposalResult(
            accepted=True, index=entry.index, term=entry.term, leader_id=node.node_id
        )

    leader_id = node.leader_id
    if node.role == Role.CANDIDATE or leader_id is None:
        # An election is in progress. The client resends once a leader exists.
        return ProposalResult(accepted=False, term=node.current_term, error="no leader")
    if node.peer_client is None:
        return ProposalResult(
            accepted=False, term=node.current_term, leader_id=leader_id, error="not started"
        )

    result = await node.peer_client.send_forward_proposal(leader_id, command)
    if result is None:
        # Leader crashed or is partitioned away. Report it instead of retrying,
        # since the leader may have appended the entry before the reply was lost.
        return ProposalResult(
            accepted=False,
            term=node.current_term,
            leader_id=leader_id,
            error="leader unreachable",
        )
    return result


async def handle_forward_proposal(node: RaftNode, command: Command) -> ProposalResult:
    """Accept a follower's forwarded proposal when this node is the leader.

    A non-leader rejects it and names the leader it knows. It never forwards a
    second time, which avoids forwarding loops during an election.
    """
    if node.role == Role.LEADER:
        return await propose(node, command)
    return ProposalResult(
        accepted=False, term=node.current_term, leader_id=node.leader_id, error="not leader"
    )


# ----------------------------------------------------------------------
# Follower side
# ----------------------------------------------------------------------


async def handle_append_entries(node: RaftNode, request: AppendEntries) -> AppendEntriesReply:
    """Apply a leader's replication or heartbeat message to the local log."""
    # Reject a leader from an old term
    if request.term < node.current_term:
        return AppendEntriesReply(term=node.current_term, success=False, match_index=0)

    # A valid leader exists for this term. Step down if this node is behind
    #    in term, or is a candidate that lost the race in the same term.
    if request.term > node.current_term or node.role != Role.FOLLOWER:
        await election.become_follower(node, request.term)
    node.leader_id = request.leader_id
    await election.reset_election_timer(node)

    # the entry just before the new ones must match the leader's. 
    if not _has_matching_entry(node, request.prev_log_index, request.prev_log_term):
        hint = min(node.last_log_index, request.prev_log_index - 1)
        return AppendEntriesReply(term=node.current_term, success=False, match_index=hint)

    # Append the new entries, replacing any conflicting ones.
    for offset, entry in enumerate(request.entries):
        index = request.prev_log_index + 1 + offset
        if index <= node.last_log_index:
            if _term_at(node, index) == entry.term:
                continue
            # A committed entry can never be in conflict, so
            # reaching one here means a bug.
            if index <= node.commit_index:
                raise RuntimeError(
                    f"node {node.node_id} asked to overwrite committed entry {index}"
                )
            del node.log[index - 1 :]
        node.log.append(entry)

    # Advance the commit index from the leader's, but only over entries
    #    this message confirmed to match the leader's log.
    match = request.prev_log_index + len(request.entries)
    if request.leader_commit > node.commit_index:
        # max() keeps the commit index from moving backwards on a delayed message.
        node.commit_index = max(node.commit_index, min(request.leader_commit, match))

    # Push new to the local chat server.
    await apply_committed_entries(node)
    return AppendEntriesReply(term=node.current_term, success=True, match_index=match)


# ----------------------------------------------------------------------
# Leader side
# ----------------------------------------------------------------------


async def replicate_to_peer(node: RaftNode, peer_id: NodeId) -> None:
    """Send the entries a follower is missing, then handle its reply.

    On a log mismatch this retries right away with an earlier next_index, in a
    loop rather than by recursion, until the follower accepts. An unreachable
    peer is left for the next heartbeat.
    """
    while node.role == Role.LEADER and node.peer_client is not None:
        # Snapshot the term
        term = node.current_term
        next_index = node.next_index.get(peer_id, node.last_log_index + 1)
        prev_index = next_index - 1
        request = AppendEntries(
            term=term,
            leader_id=node.node_id,
            prev_log_index=prev_index,
            prev_log_term=_term_at(node, prev_index),
            entries=_entries_from(node, next_index, MAX_ENTRIES_PER_RPC),
            leader_commit=node.commit_index,
        )

        reply = await node.peer_client.send_append_entries(peer_id, request)
        if reply is None:
            return
        if reply.term > node.current_term:
            # A newer term exists
            await handle_append_entries_reply(node, peer_id, reply)
            return
        if node.role != Role.LEADER or node.current_term != term:
            return  # Stale

        await handle_append_entries_reply(node, peer_id, reply)
        if reply.success:
            if node.next_index[peer_id] > node.last_log_index:
                return  # Follower is fully caught up.
            continue  
        if prev_index == 0:
            # prev 0 always matches, so a rejection here is not a log mismatch.
            logger.error("peer %s rejected AppendEntries at index 0", peer_id)
            return
        # Log mismatch: next_index was moved back, so loop and send again.


async def handle_append_entries_reply(
    node: RaftNode, peer_id: NodeId, reply: AppendEntriesReply
) -> None:
    """Update a follower's replication progress and advance the commit index.

    Steps down on a higher term. On a rejected reply it moves next_index back;
    replicate_to_peer then sends again. On success it advances the commit index.
    """
    if reply.term > node.current_term:
        await election.become_follower(node, reply.term)
        return
    if node.role != Role.LEADER:
        return

    if reply.success:
        # a delayed reply must not lower the follower's progress.
        node.match_index[peer_id] = max(node.match_index.get(peer_id, 0), reply.match_index)
        node.next_index[peer_id] = node.match_index[peer_id] + 1
        # check for new commits.
        await advance_commit_index(node)
    else:
        # Move back at least one entry, or straight to the follower's hint if
        # that is further back.
        current = node.next_index.get(peer_id, node.last_log_index + 1)
        node.next_index[peer_id] = max(1, min(current - 1, reply.match_index + 1))


async def advance_commit_index(node: RaftNode) -> None:
    """Advance commit_index to the highest index replicated on a majority.

    Only an entry from the current term is committed by counting replicas
    (Raft section 5.4.2). Earlier entries commit with it.
    """
    if node.role != Role.LEADER:
        return

    # Walk down from the newest entry and stop at the first one a majority has.
    for index in range(node.last_log_index, node.commit_index, -1):
        if _term_at(node, index) != node.current_term:
            break
        # The leader has its own entries
        replicas = 1 + sum(1 for match in node.match_index.values() if match >= index)
        if replicas >= node.majority:
            node.commit_index = index
            logger.debug("node %s committed up to %d", node.node_id, index)
            _record_commit_metrics(node, index)
            break

    await apply_committed_entries(node)


async def apply_committed_entries(node: RaftNode) -> None:
    """Apply newly committed entries and notify the local chat server.

    last_applied moves before each await, so two overlapping calls never push
    the same entry twice. A failed push is logged and not retried: a chat server
    that missed it recovers through a history request.
    """
    while node.last_applied < node.commit_index:
        # Claim the entry first. Another call running during the
        # await below then starts from the next entry instead of this one.
        node.last_applied += 1
        entry = node.log[node.last_applied - 1]
        if node.chat_api is None:
            continue  
        try:
            with _measure_broadcast(node):
                await node.chat_api.notify_committed_entry(entry)
        except Exception:
            logger.exception("node %s failed to push entry %d", node.node_id, entry.index)


async def broadcast_append_entries(node: RaftNode) -> None:
    """Send an AppendEntries to every peer, in parallel.

    A slow or dead peer does not hold up the others. Used for both new entries
    and heartbeats.
    """
    peer_ids = list(node.peers)
    results = await asyncio.gather(
        *(replicate_to_peer(node, peer_id) for peer_id in peer_ids), return_exceptions=True
    )
    for peer_id, result in zip(peer_ids, results, strict=True):
        if isinstance(result, BaseException):
            logger.error(
                "replication to %s failed",
                peer_id,
                exc_info=(type(result), result, result.__traceback__),
            )


def _spawn(coroutine: Coroutine[Any, Any, None]) -> None:
    """Run a coroutine in the background, holding a reference until it ends."""
    task = asyncio.create_task(coroutine)
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)


# How often the leader records a throughput sample, in seconds.
THROUGHPUT_WINDOW_SECONDS = 5.0


def _record_append(node: RaftNode, index: int) -> None:
    """Remember when an entry was appended, so COMMIT_LATENCY can be measured."""
    if node.metrics is not None:
        node.append_times[index] = perf_counter()


def _record_commit_metrics(node: RaftNode, index: int) -> None:
    """Record COMMIT_LATENCY for a newly committed entry and sample throughput."""
    if node.metrics is None:
        return

    appended_at = node.append_times.pop(index, None)
    if appended_at is not None:
        node.metrics.record_duration(
            MetricType.COMMIT_LATENCY, (perf_counter() - appended_at) * 1000
        )

    node.throughput_count += 1
    elapsed = perf_counter() - node.throughput_window_start
    if elapsed >= THROUGHPUT_WINDOW_SECONDS:
        node.metrics.record_throughput(node.throughput_count, elapsed)
        node.throughput_count = 0
        node.throughput_window_start = perf_counter()


@contextmanager
def _measure_broadcast(node: RaftNode) -> Iterator[None]:
    """Time a broadcast push and record BROADCAST_LATENCY on success."""
    if node.metrics is None:
        yield
        return
    started = perf_counter()
    yield
    node.metrics.record_duration(
        MetricType.BROADCAST_LATENCY, (perf_counter() - started) * 1000
    )


def flush_throughput(node: RaftNode) -> None:
    """Record the final throughput window, if any commits are pending."""
    if node.metrics is None or node.throughput_count == 0:
        return
    elapsed = perf_counter() - node.throughput_window_start
    node.metrics.record_throughput(node.throughput_count, elapsed)
    node.throughput_count = 0
    node.throughput_window_start = perf_counter()
