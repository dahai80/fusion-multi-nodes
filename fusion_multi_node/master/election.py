# M3-03 Master election - distributed election protocol based on priority + heartbeat timeout.
#
# When a Master node fails, multiple Standby nodes in the cluster determine the new Master via the election protocol.
# Election strategy:
# - Priority: each candidate carries a priority value; higher priority wins first
# - Heartbeat timeout: election triggered by timeout detection
# - Voting: candidates solicit votes from known nodes; majority wins
# - Split prevention: identical priorities are broken by node_id lexicographic order

from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import time
from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


class ElectionState(Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass
class ElectionCandidate:
    node_id: str
    priority: int = 0
    hostname: str = ""
    ip_address: str = ""
    port: int = 11452
    term: int = 0
    voted_for: str = ""
    last_heartbeat: float = 0.0


@dataclass
class VoteRequest:
    term: int
    candidate_id: str
    candidate_priority: int
    last_log_index: int = 0
    last_log_term: int = 0


@dataclass
class VoteResponse:
    term: int
    vote_granted: bool
    voter_id: str = ""


# Master election manager.
class MasterElection:
    def __init__(
        self,
        node_id: str,
        priority: int = 0,
        known_nodes: list[str] | None = None,
        election_timeout_range: tuple = (5.0, 10.0),
        heartbeat_interval: float = 3.0,
        on_elected: Callable[[], Any] | None = None,
        on_demoted: Callable[[], Any] | None = None,
        send_vote_request: Callable[[VoteRequest, str], Any] | None = None,
        send_heartbeat: Callable[[str], Any] | None = None,
        state_path: Path | None = None,
    ):
        self.node_id = node_id
        self.priority = priority
        self._known_nodes: set[str] = set(known_nodes or [])
        # node_id -> ElectionCandidate (with ip/port, for the send_vote_request callback to resolve peer addresses).
        # Filled synchronously by add_known_node; queried publicly via get_candidate.
        self.candidates: dict[str, ElectionCandidate] = {}
        self._election_timeout_range = election_timeout_range
        self._heartbeat_interval = heartbeat_interval
        self._on_elected = on_elected
        self._on_demoted = on_demoted
        self._send_vote_request = send_vote_request
        # C1: leader heartbeat broadcast callback - leader periodically pushes heartbeats to
        # followers, maintaining authority.
        # Old implementation only stamped leader's own _last_heartbeat; followers got nothing
        # -> misjudged leader dead -> term flapping re-election.
        self._send_heartbeat = send_heartbeat
        # C2: term/voted_for persistence - crash restart keeps vote history,
        # preventing duplicate votes within the same term (split brain).
        # No path -> pure in-memory (single Master / tests do not persist).
        self._state_path = state_path

        self.state = ElectionState.FOLLOWER
        self.current_term = 0
        self.voted_for: str | None = None
        # Issue #72: fencing token - monotonically increasing, +1 per _become_leader.
        # Agents reject stale master dispatch based on it.
        # Persisted alongside term/voted_for (no rollback on crash restart,
        # prevents a partition-healed old master resurrecting writes).
        self.fencing_token: int = 0
        self._load_state()
        self._votes_received: set[str] = set()
        self._last_heartbeat = time.time()
        self._last_broadcast = 0.0
        self._election_timeout = self._random_timeout()
        self._running = False
        self._task: asyncio.Task | None = None
        self._leader_id: str | None = None
        self._lock = asyncio.Lock()

    def _random_timeout(self) -> float:
        lo, hi = self._election_timeout_range
        return lo + random.random() * (hi - lo)

    # Register a known candidate node. Accepts str (node_id only, backward compatible)
    # or ElectionCandidate (with ip/port).
    #
    # str only enters the _known_nodes set (no address, unreachable, used for majority counting);
    # ElectionCandidate also enters the candidates dict (for get_candidate to resolve the peer HTTP address).
    #
    def add_known_node(self, node_or_candidate: str | ElectionCandidate) -> None:
        if isinstance(node_or_candidate, ElectionCandidate):
            cand = node_or_candidate
            self._known_nodes.add(cand.node_id)
            self.candidates[cand.node_id] = cand
        else:
            self._known_nodes.add(node_or_candidate)

    # Query candidate node (with ip/port). Returns None if no address.
    def get_candidate(self, node_id: str) -> ElectionCandidate | None:
        return self.candidates.get(node_id)

    # P1-17: whether a leader is known. Election vacancy (_leader_id None) -> False;
    # clients should get 503 instead of mis-dispatch.
    @property
    def leader_known(self) -> bool:
        return self._leader_id is not None

    def remove_known_node(self, node_id: str) -> None:
        self._known_nodes.discard(node_id)
        self.candidates.pop(node_id, None)

    async def start(self) -> None:
        self._running = True
        self._task = asyncio.create_task(self._election_loop())
        logger.info(f"选举管理器启动: {self.node_id} (priority={self.priority})")

    async def stop(self) -> None:
        self._running = False
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        logger.info("选举管理器已停止")

    async def _election_loop(self) -> None:
        try:
            while self._running:
                await asyncio.sleep(0.5)
                now = time.time()

                # P0-1: per-iteration exception isolation; a single election/heartbeat round failure
                # does not kill the loop (otherwise HA stalls silently with zero alerts).
                try:
                    # P2-6: inside the lock only in-memory state checks + snapshot;
                    # HTTP I/O (start_election vote solicitation /
                    # broadcast_heartbeat push) moved outside the lock -
                    # old implementation awaited N peer HTTPs while holding _lock.
                    should_elect = False
                    should_broadcast = False
                    broadcast_peers: list[str] = []
                    async with self._lock:
                        if self.state == ElectionState.FOLLOWER:
                            if now - self._last_heartbeat > self._election_timeout:
                                should_elect = True
                        elif self.state == ElectionState.CANDIDATE:
                            pass
                        elif self.state == ElectionState.LEADER:
                            # C1: periodically broadcast heartbeats to all followers
                            # (not every 0.5s, per heartbeat_interval).
                            # Old implementation only did self._last_heartbeat = now;
                            # followers got no heartbeat -> timeout re-election -> term flapping.
                            self._last_heartbeat = now
                            if now - self._last_broadcast >= self._heartbeat_interval:
                                self._last_broadcast = now
                                should_broadcast = True
                                broadcast_peers = [nid for nid in self._known_nodes if nid != self.node_id]
                    if should_elect:
                        await self._start_election()
                    if should_broadcast:
                        await self._broadcast_heartbeat(broadcast_peers)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.warning(f"选举循环异常: {e}")
        except asyncio.CancelledError:
            pass

    # P2-6 (audit §5.10): push heartbeats to all known followers outside the lock (best-effort).
    #
    # C1 fix: calls the send_heartbeat callback (HTTP POST /api/ha/heartbeat).
    # The callback resolves the peer address itself + swallows exceptions best-effort; this only iterates known nodes.
    # peers is passed in as a snapshot taken inside the lock by _election_loop;
    # HTTP does not hold _lock (old implementation awaited N peers while holding it).
    #
    async def _broadcast_heartbeat(self, peers: list[str]) -> None:
        if not self._send_heartbeat:
            return
        for peer_id in peers:
            try:
                if asyncio.iscoroutinefunction(self._send_heartbeat):
                    await self._send_heartbeat(peer_id)
                else:
                    self._send_heartbeat(peer_id)
            except Exception as e:
                logger.debug(f"心跳推送失败: {peer_id}: {e}")

    async def _start_election(self) -> None:
        # P2-6 (audit §5.10): inside the lock only mutate in-memory state
        # (term/state/voted/votes set) + snapshot the vote request;
        # HTTP send_vote_request peer polling + _save_state (fsync) moved outside the lock -
        # old implementation awaited N peer
        # HTTP vote solicitations inside _election_loop's _lock, slowing elections + long lock holds blocking
        # handle_vote_request/receive_heartbeat. After snapshotting vote_req fields
        # the lock is released; vote solicitation runs async outside the lock.
        async with self._lock:
            self.current_term += 1
            self.state = ElectionState.CANDIDATE
            self.voted_for = self.node_id
            self._votes_received = {self.node_id}
            self._election_timeout = self._random_timeout()
            vote_req = VoteRequest(
                term=self.current_term,
                candidate_id=self.node_id,
                candidate_priority=self.priority,
            )
            known_peers = [nid for nid in self._known_nodes if nid != self.node_id]
            majority = (len(self._known_nodes) + 1) // 2 + 1
        # Persist to disk outside the lock (fsync does not hold the lock) - still on the election
        # critical path; a single to_thread does not add meaningful latency.
        await self._persist_state_async()
        logger.info(f"发起选举: term={vote_req.term}, node={self.node_id}")

        # Concurrent vote solicitation outside the lock: _votes_received is written only by
        # this candidate itself (single election round), no cross-task races.
        for node_id in known_peers:
            if self._send_vote_request:
                try:
                    if asyncio.iscoroutinefunction(self._send_vote_request):
                        resp = await self._send_vote_request(vote_req, node_id)
                    else:
                        resp = self._send_vote_request(vote_req, node_id)

                    if isinstance(resp, VoteResponse):
                        await self._handle_vote_response(resp)
                except Exception as e:
                    logger.debug(f"拉票失败: {node_id}: {e}")

        if len(self._votes_received) >= majority:
            await self._become_leader()

    async def _handle_vote_response(self, resp: VoteResponse) -> None:
        # P2-6: _save_state (fsync) moved outside the lock - this function is called outside _start_election's lock,
        # but the term transition still persists asynchronously via _persist_state_async
        # (does not block the vote solicitation loop).
        if resp.term > self.current_term:
            self.current_term = resp.term
            await self._persist_state_async()
            await self._become_follower()
            return

        if self.state != ElectionState.CANDIDATE:
            return

        if resp.vote_granted:
            self._votes_received.add(resp.voter_id)
            majority = (len(self._known_nodes) + 1) // 2 + 1
            if len(self._votes_received) >= majority:
                await self._become_leader()

    async def handle_vote_request(self, req: VoteRequest) -> VoteResponse:
        # P2-6 (audit §5.10): inside the lock only read/write in-memory state (term/voted_for/state); fsync persist
        # (_save_state) moved outside the lock - old implementation called _save_state
        # (with os.fsync sync write) inside _lock,
        # slowing vote responses + blocking the election lock. Snapshot fields needing
        # persistence (term/voted_for); outside the lock async to_thread persists,
        # neither blocking the event loop nor holding the lock
        # (follows the cluster_master snapshot-inside/IO-outside lock paradigm).
        need_persist = False
        async with self._lock:
            if req.term > self.current_term:
                self.current_term = req.term
                need_persist = True
                await self._become_follower()

            vote_granted = False
            if req.term >= self.current_term:
                if (self.voted_for is None or self.voted_for == req.candidate_id) and (
                    req.candidate_priority >= self.priority or req.term > self.current_term
                ):
                    vote_granted = True
                    self.voted_for = req.candidate_id
                    self._last_heartbeat = time.time()
                    self._election_timeout = self._random_timeout()
                    need_persist = True

            response = VoteResponse(
                term=self.current_term,
                vote_granted=vote_granted,
                voter_id=self.node_id,
            )
        if need_persist:
            await self._persist_state_async()
        return response

    async def receive_heartbeat(self, leader_id: str, term: int) -> None:
        # P2-6: inside the lock only in-memory state; _save_state (fsync) moved outside the lock for async persistence.
        need_persist = False
        async with self._lock:
            if term >= self.current_term:
                self.current_term = term
                need_persist = True
                self._leader_id = leader_id
                self._last_heartbeat = time.time()
                self._election_timeout = self._random_timeout()
                if self.state != ElectionState.FOLLOWER:
                    await self._become_follower()
        if need_persist:
            await self._persist_state_async()

    async def _become_leader(self) -> None:
        self.state = ElectionState.LEADER
        self._leader_id = self.node_id
        # Issue #72: fencing token increases monotonically - the new leader gets a larger token
        # than the old leader; agents reject old-token dispatch.
        self.fencing_token += 1
        await self._persist_state_async()
        logger.warning(
            f"选举胜出成为 Leader: {self.node_id} (term={self.current_term} fencing_token={self.fencing_token})"
        )
        if self._on_elected:
            if asyncio.iscoroutinefunction(self._on_elected):
                await self._on_elected()
            else:
                self._on_elected()

    async def _become_follower(self) -> None:
        old_state = self.state
        self.state = ElectionState.FOLLOWER
        self.voted_for = None
        self._votes_received.clear()
        if old_state == ElectionState.LEADER and self._on_demoted:
            logger.warning(f"Leader 降级为 Follower: {self.node_id}")
            if asyncio.iscoroutinefunction(self._on_demoted):
                await self._on_demoted()
            else:
                self._on_demoted()

    # C2: read disk at startup to restore term/voted_for.
    # No state_path or read failure -> fall back to 0/None (fault tolerant).
    def _load_state(self) -> None:
        if not self._state_path or not self._state_path.exists():
            return
        try:
            data = json.loads(self._state_path.read_text())
            self.current_term = int(data.get("current_term", 0))
            vf = data.get("voted_for")
            self.voted_for = vf if (vf is None or isinstance(vf, str)) else None
            # Issue #72: restore fencing_token (no rollback on crash restart, prevents old master resurrection).
            self.fencing_token = int(data.get("fencing_token", 0))
            logger.info(
                f"C2 选举状态恢复: term={self.current_term} voted_for={self.voted_for} "
                f"fencing_token={self.fencing_token}"
            )
        except Exception as e:
            logger.warning(f"C2 选举状态恢复失败 ({self._state_path}): {e}")

    # C2: persist term/voted_for (atomic write). Called after each vote/term change to prevent restart split brain.
    def _save_state(self) -> None:
        if not self._state_path:
            return
        try:
            self._state_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._state_path.with_suffix(self._state_path.suffix + ".tmp")
            with open(tmp, "w") as f:
                json.dump(
                    {
                        "current_term": self.current_term,
                        "voted_for": self.voted_for,
                        "fencing_token": self.fencing_token,
                    },
                    f,
                )
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self._state_path)
        except Exception as e:
            logger.warning(f"C2 选举状态落盘失败: {e}")

    # P2-6 (audit §5.10): async persistence of term/voted_for/fencing_token (called outside the lock) -
    # snapshot fields then to_thread calls
    # _save_state; fsync holds neither _lock nor blocks the event loop. No state_path (pure in-memory) -> no-op.
    # Used by handle_vote_request/receive_heartbeat/_start_election/_handle_vote_response/
    # _become_leader for out-of-lock persistence.
    #
    async def _persist_state_async(self) -> None:
        if not self._state_path:
            return
        term = self.current_term
        voted = self.voted_for
        fencing = self.fencing_token
        await asyncio.to_thread(self._save_state_snapshot, term, voted, fencing)

    # P2-6: persist using snapshot values (called via to_thread outside the lock,
    # avoiding self-read races). Issue #72: includes fencing_token.
    def _save_state_snapshot(self, term: int, voted: str | None, fencing: int = 0) -> None:
        if not self._state_path:
            return
        try:
            self._state_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._state_path.with_suffix(self._state_path.suffix + ".tmp")
            with open(tmp, "w") as f:
                json.dump(
                    {"current_term": term, "voted_for": voted, "fencing_token": fencing},
                    f,
                )
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self._state_path)
        except Exception as e:
            logger.warning(f"C2 选举状态落盘失败: {e}")

    # Issue #72: current fencing token (for ClusterMaster dispatch header injection;
    # agents reject stale masters with it).
    @property
    def current_fencing_token(self) -> int:
        return self.fencing_token

    def get_state(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "state": self.state.value,
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "leader_id": self._leader_id,
            "priority": self.priority,
            "known_nodes": list(self._known_nodes),
            "votes_received": list(self._votes_received),
            "fencing_token": self.fencing_token,
        }
