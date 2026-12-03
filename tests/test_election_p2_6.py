# P2-6 (audit §5.10): election _lock unit tests — awaiting HTTP while holding the lock, and moving fsync out of it.
#
# Verifies the snapshot-inside-lock + I/O-outside-lock pattern:
# - _start_election: send_vote_request (HTTP) + _persist_state_async (fsync) do not hold _lock
# - handle_vote_request: _persist_state_async does not hold _lock
# - receive_heartbeat: _persist_state_async does not hold _lock
# - _broadcast_heartbeat: send_heartbeat (HTTP) does not hold _lock

from __future__ import annotations

from pathlib import Path

from fusion_multi_node.master.election import (
    ElectionState,
    MasterElection,
    VoteRequest,
    VoteResponse,
)


def _make_election(tmp_path: Path, send_vote=None, send_heartbeat=None) -> MasterElection:
    e = MasterElection(
        node_id="node-1",
        priority=5,
        known_nodes=["node-2", "node-3"],
        send_vote_request=send_vote,
        send_heartbeat=send_heartbeat,
        state_path=tmp_path / "election.json",
    )
    return e


# P2-6: HTTP/fsync moved out of the lock — _lock.locked() must be False while I/O executes.
class TestP2_6ElectionLockOutsideIO:
    async def test_p2_6_start_election_http_and_fsync_outside_lock(self, tmp_path):
        # _lock must not be held during the send_vote callback or persist.
        persist_locked: list[bool] = []
        vote_locked: list[bool] = []

        async def fake_persist():
            persist_locked.append(e._lock.locked())

        async def fake_vote(req, peer):
            vote_locked.append(e._lock.locked())
            return VoteResponse(term=req.term, vote_granted=True, voter_id=peer)

        e = _make_election(tmp_path, send_vote=fake_vote)
        e._persist_state_async = fake_persist  # Replace the out-of-lock persistence
        e.state = ElectionState.FOLLOWER
        # 2 known peers + self = 3, majority 2; both votes granted -> wins (runs through _become_leader).
        await e._start_election()

        assert e.state == ElectionState.LEADER
        # The lock is released during both vote rounds and during each persist.
        assert len(vote_locked) == 2 and all(not lk for lk in vote_locked), f"P2-6 拉票持锁: {vote_locked}"
        assert len(persist_locked) >= 1 and all(not lk for lk in persist_locked), f"P2-6 落盘持锁: {persist_locked}"

    async def test_p2_6_handle_vote_request_persist_outside_lock(self, tmp_path):
        persist_locked: list[bool] = []

        async def fake_persist():
            persist_locked.append(e._lock.locked())

        e = _make_election(tmp_path)
        e._persist_state_async = fake_persist
        # A term jump (>0) triggers need_persist; voting also needs persist.
        req = VoteRequest(term=1, candidate_id="node-2", candidate_priority=5)
        resp = await e.handle_vote_request(req)

        assert resp.vote_granted is True
        assert len(persist_locked) >= 1 and all(not lk for lk in persist_locked), f"P2-6 投票落盘持锁: {persist_locked}"

    async def test_p2_6_receive_heartbeat_persist_outside_lock(self, tmp_path):
        persist_locked: list[bool] = []

        async def fake_persist():
            persist_locked.append(e._lock.locked())

        e = _make_election(tmp_path)
        e._persist_state_async = fake_persist
        await e.receive_heartbeat(leader_id="node-2", term=3)

        assert e.current_term == 3
        assert e._leader_id == "node-2"
        assert len(persist_locked) >= 1 and all(not lk for lk in persist_locked), f"P2-6 心跳落盘持锁: {persist_locked}"

    async def test_p2_6_broadcast_heartbeat_http_outside_lock(self, tmp_path):
        heartbeat_locked: list[bool] = []

        async def fake_heartbeat(peer):
            heartbeat_locked.append(e._lock.locked())

        e = _make_election(tmp_path, send_heartbeat=fake_heartbeat)
        # Heartbeat pushed outside the lock — the peers snapshot is passed in by the caller.
        await e._broadcast_heartbeat(["node-2", "node-3"])

        assert len(heartbeat_locked) == 2 and all(not lk for lk in heartbeat_locked), (
            f"P2-6 心跳推送持锁: {heartbeat_locked}"
        )

    async def test_p2_6_persist_actually_writes_disk(self, tmp_path):
        # Even moved out of the lock, persistence must still actually write (semantics unchanged, only the lock is
        # dropped).
        e = _make_election(tmp_path)
        e.current_term = 7
        e.voted_for = "node-2"
        await e._persist_state_async()
        assert e._state_path.exists()
        import json

        data = json.loads(e._state_path.read_text())
        assert data["current_term"] == 7
        assert data["voted_for"] == "node-2"
