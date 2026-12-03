# HA dual-master election + task sync tests.
#
# Verify:
# (a) Two masters complete a vote round-trip over HTTP ASGI routes.
# (b) Leader task sync reaches standby local storage (receive_synced_tasks persists it).
# (c) standby rejects assign_task (non-leaders do not schedule).
# (d) Single-master mode (no election config) unaffected — _is_leader defaults True, assign_task works normally.
#
# Via ASGITransport + PortRoutingTransport (no real TCP), Bearer auth with TEST_TOKEN.

import time

import pytest
from httpx import ASGITransport, AsyncBaseTransport, AsyncClient, Request, Response

from fusion_multi_node.master import (
    ClusterMaster,
    ClusterTask,
    NodeInfo,
    NodeStatus,
    ParallelMode,
    TaskStatus,
)
from fusion_multi_node.master.cluster_master import KVCacheEntry, VoteRequest
from fusion_multi_node.server.master_server import MasterServer

TEST_TOKEN = "test-ha-token"
AUTH_HEADERS = {"Authorization": f"Bearer {TEST_TOKEN}"}

M1_PORT = 11452
M2_PORT = 11453


# Route by URL port to the corresponding master ASGI app.
class PortRoutingTransport(AsyncBaseTransport):
    def __init__(self, port_to_app: dict[int, object]):
        self._port_to_app = port_to_app
        self._clients: dict[int, AsyncClient] = {
            p: AsyncClient(transport=ASGITransport(app=app), base_url="http://test") for p, app in port_to_app.items()
        }

    async def handle_async_request(self, request: Request) -> Response:
        port = request.url.port
        client = self._clients.get(port)
        if client is None:
            return Response(404, text=f"no master for port {port}")
        return await client.request(
            request.method,
            str(request.url),
            content=request.content,
            headers=dict(request.headers),
        )

    async def aclose(self) -> None:
        for c in self._clients.values():
            await c.aclose()


def _make_master(tmp_path, host="127.0.0.1", port=M1_PORT) -> ClusterMaster:
    m = ClusterMaster(host=host, port=port, heartbeat_timeout=60.0)
    m._task_store_path = tmp_path / f"tasks-{port}.json"
    m._election_state_path = tmp_path / f"election-{port}.json"
    m._dispatch_token = TEST_TOKEN
    return m


def _make_server(master: ClusterMaster) -> MasterServer:
    server = MasterServer(master=master, shared_token=TEST_TOKEN)
    server._approval_manager = None
    return server


# Registered via register_node (syncs load_router metrics so select_nodes can see them).
async def _register_node(master: ClusterMaster, node_id="n1"):
    await master.register_node(
        NodeInfo(
            node_id=node_id,
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            total_memory_gb=64.0,
            available_memory_gb=48.0,
            cpu_cores=12,
            gpu_cores=30,
            max_tasks=4,
        )
    )


def _task(tid="t-ha", status=TaskStatus.PENDING) -> ClusterTask:
    return ClusterTask(
        task_id=tid,
        name=f"task-{tid}",
        mode=ParallelMode.DATA,
        model_name="qwen-1b",
        status=status,
        created_at=time.time(),
    )


# Start two masters + two servers, interconnected via PortRoutingTransport.
@pytest.fixture
async def ha_pair(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "fusion_multi_node.master.cluster_master.is_safe_peer_host",
        lambda host: True,
    )
    monkeypatch.setattr(
        "fusion_multi_node.master.cluster_master.build_safe_url",
        lambda scheme, host, port, path: f"{scheme}://{host}:{port}{path}",
    )

    m1 = _make_master(tmp_path, port=M1_PORT)
    m2 = _make_master(tmp_path, port=M2_PORT)
    s1 = _make_server(m1)
    s2 = _make_server(m2)

    port_to_app = {M1_PORT: s1.app, M2_PORT: s2.app}
    routing = PortRoutingTransport(port_to_app)

    async def _fake_http(master):
        return AsyncClient(transport=routing, timeout=10.0)

    monkeypatch.setattr(m1, "_get_dispatch_http", lambda: _fake_http(m1))
    monkeypatch.setattr(m2, "_get_dispatch_http", lambda: _fake_http(m2))

    # Configure election: m1 higher priority (leader), m2 lower priority (standby), each pointing at the other
    m1.setup_election(
        node_id="master-1",
        priority=10,
        known_nodes=[{"node_id": "master-2", "priority": 1, "ip_address": "127.0.0.1", "port": M2_PORT}],
    )
    m2.setup_election(
        node_id="master-2",
        priority=1,
        known_nodes=[{"node_id": "master-1", "priority": 10, "ip_address": "127.0.0.1", "port": M1_PORT}],
    )

    try:
        yield {"m1": m1, "m2": m2, "s1": s1, "s2": s2, "routing": routing}
    finally:
        await m1.stop()
        await m2.stop()
        await routing.aclose()


class TestHAVoteRoundTrip:
    # (a) m1 (higher priority) sends a vote solicitation HTTP to m2 (lower priority); m2 returns vote_granted.
    @pytest.mark.asyncio
    async def test_vote_http_round_trip(self, ha_pair):
        m1 = ha_pair["m1"]
        # m1 (higher priority) solicits votes from m2: m2 priority=1, candidate priority=10 -> satisfies the >=
        # condition
        vote_req = VoteRequest(
            term=1,
            candidate_id="master-1",
            candidate_priority=10,
        )
        resp = await m1._send_vote_request_cb(vote_req, "master-2")
        assert resp.voter_id == "master-2"
        assert resp.vote_granted is True

    # Vote solicitation to an address-less peer (bare string) is skipped, returning vote_granted=False.
    @pytest.mark.asyncio
    async def test_vote_no_address_peer_skipped(self, tmp_path):
        m = _make_master(tmp_path)
        m.setup_election(node_id="master-1", priority=10, known_nodes=[{"node_id": "peer-x"}])
        vote_req = VoteRequest(term=1, candidate_id="master-1", candidate_priority=10)
        resp = await m._send_vote_request_cb(vote_req, "peer-x")
        assert resp.vote_granted is False
        await m.stop()


class TestHATaskSync:
    # (b) Leader (m1) persists the task -> _persist_tasks pushes it to standby (m2) -> m2 local storage contains it.
    @pytest.mark.asyncio
    async def test_leader_sync_reaches_standby_store(self, ha_pair, tmp_path):
        m1 = ha_pair["m1"]
        m2 = ha_pair["m2"]
        # m1 is leader, m2 is standby
        m1._is_leader = True
        m2._is_leader = False
        await _register_node(m1, "n1")
        # m1 inserts a PENDING task and triggers _persist_tasks (including the HA push)
        async with m1._tasks_lock:
            m1.tasks["t-sync"] = _task("t-sync", TaskStatus.PENDING)
        await m1._persist_tasks()
        # Wait for the async push to finish (best-effort; the sync await already happens inside _persist_tasks)
        assert m2._task_store_path.exists()
        # m2 should have merged it in
        assert "t-sync" in m2.tasks
        assert m2.tasks["t-sync"].status == TaskStatus.PENDING

    # receive_synced_tasks idempotent: re-pushing the same task does not double-count, and terminal states are not
    # overwritten.
    @pytest.mark.asyncio
    async def test_receive_synced_tasks_idempotent(self, tmp_path):
        m = _make_master(tmp_path)
        task_dicts = [
            {
                "task_id": "t-idem",
                "name": "task-t-idem",
                "mode": "data",
                "model_name": "qwen-1b",
                "status": "pending",
                "created_at": time.time(),
            }
        ]
        n1 = await m.receive_synced_tasks(task_dicts)
        assert n1 == 1
        n2 = await m.receive_synced_tasks(task_dicts)
        assert n2 == 1  # Overwrites the same key, still counted once
        assert len(m.tasks) == 1
        await m.stop()

    # A standby's existing terminal-state task is not overwritten by the leader's stale snapshot.
    @pytest.mark.asyncio
    async def test_sync_does_not_overwrite_terminal(self, tmp_path):
        m = _make_master(tmp_path)
        # standby already has a COMPLETED task
        async with m._tasks_lock:
            m.tasks["t-done"] = _task("t-done", TaskStatus.COMPLETED)
        # Leader pushes a PENDING snapshot with the same task_id
        task_dicts = [
            {
                "task_id": "t-done",
                "name": "task-t-done",
                "mode": "data",
                "model_name": "qwen-1b",
                "status": "pending",
                "created_at": time.time(),
            }
        ]
        await m.receive_synced_tasks(task_dicts)
        assert m.tasks["t-done"].status == TaskStatus.COMPLETED
        await m.stop()


class TestHAStandbyGuard:
    # (c) standby (not leader) assign_task returns False.
    @pytest.mark.asyncio
    async def test_standby_refuses_assign_task(self, ha_pair):
        m2 = ha_pair["m2"]
        m2._is_leader = False
        await _register_node(m2, "n1")
        ok = await m2.assign_task(_task("t-refuse"))
        assert ok is False

    # The standby submit route returns 503 standby mode.
    @pytest.mark.asyncio
    async def test_standby_submit_route_503(self, ha_pair):
        s2 = ha_pair["s2"]
        m2 = ha_pair["m2"]
        m2._is_leader = False
        transport = ASGITransport(app=s2.app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post(
                "/api/tasks/submit",
                json={"name": "t-route", "model_name": "qwen-1b"},
                headers=AUTH_HEADERS,
            )
            assert resp.status_code == 503
            assert "standby" in resp.json()["detail"]

    # Leader assign_task works normally (not blocked by the standby guard).
    @pytest.mark.asyncio
    async def test_leader_assign_task_works(self, ha_pair):
        m1 = ha_pair["m1"]
        m1._is_leader = True
        await _register_node(m1, "n1")
        # Lightweight models (qwen-1b) hit the M4-02 local force, requiring preferred_node_id
        task = _task("t-ok")
        task.preferred_node_id = "n1"
        ok = await m1.assign_task(task)
        assert ok is True

    # P1-17: standby with no elected leader (election gap) -> assign_task refuses dispatch (returns False).
    @pytest.mark.asyncio
    async def test_standby_leader_unknown_rejects_assign(self, ha_pair):
        m2 = ha_pair["m2"]
        m2._is_leader = False
        # _leader_id defaults to None -> leader_known False (election gap)
        assert m2._election.leader_known is False
        await _register_node(m2, "n1")
        task = _task("t-window")
        task.preferred_node_id = "n1"
        ok = await m2.assign_task(task)
        assert ok is False


class TestSingleMasterUnaffected:
    # (d) Single-master mode (no election) has _is_leader=True and assign_task works.
    @pytest.mark.asyncio
    async def test_single_master_assign_task(self, tmp_path):
        m = _make_master(tmp_path)
        assert m._election is None
        assert m._is_leader is True
        await _register_node(m, "n1")
        task = _task("t-single")
        task.preferred_node_id = "n1"
        ok = await m.assign_task(task)
        assert ok is True
        await m.stop()

    # A single master receiving a vote solicitation returns vote_granted=False.
    @pytest.mark.asyncio
    async def test_single_master_vote_rejected(self, tmp_path):
        m = _make_master(tmp_path)
        req = VoteRequest(term=1, candidate_id="other", candidate_priority=5)
        resp = await m.handle_vote_request(req)
        assert resp.vote_granted is False
        await m.stop()

    # Single-master _sync_tasks_to_standbys_locked returns empty (no election).
    @pytest.mark.asyncio
    async def test_single_master_sync_no_targets(self, tmp_path):
        m = _make_master(tmp_path)
        async with m._tasks_lock:
            m.tasks["t1"] = _task("t1")
            targets = m._sync_tasks_to_standbys_locked()
        assert targets == []
        await m.stop()

    # Single-master /api/ha/sync-tasks still accepts (no election; receive_synced_tasks merges directly).
    @pytest.mark.asyncio
    async def test_single_master_sync_tasks_endpoint(self, tmp_path):
        m = _make_master(tmp_path)
        s = _make_server(m)
        transport = ASGITransport(app=s.app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post(
                "/api/ha/sync-tasks",
                json={"tasks": [{"task_id": "t-ep", "name": "n", "mode": "data", "status": "pending"}]},
                headers=AUTH_HEADERS,
            )
            assert resp.status_code == 200
            assert resp.json()["merged"] == 1
        assert "t-ep" in m.tasks
        await m.stop()


# GAP-1 (Phase C): leader full-state sync (nodes/kv/banned) to standby so failover can schedule immediately.
class TestHAStateSync:
    # Leader pushes nodes/kv/banned -> standby merges, holding the full topology.
    @pytest.mark.asyncio
    async def test_leader_state_sync_reaches_standby(self, ha_pair):
        m1 = ha_pair["m1"]
        m2 = ha_pair["m2"]
        m1._is_leader = True
        m2._is_leader = False
        # m1 registers a node
        await _register_node(m1, "n-sync")
        # m1 registers a KV cache
        await m1.register_kv_cache(
            KVCacheEntry(
                cache_id="kv-1",
                model_name="qwen-1b",
                node_id="n-sync",
                created_at=time.time(),
                size_mb=128.0,
            )
        )
        # m1 bans a node
        await m1.unregister_node("n-bad", reason="banned")

        # Trigger the leader full-state sync
        await m1._sync_state_to_standbys()

        # standby (m2) should hold the full topology
        assert "n-sync" in m2.nodes
        assert m2.nodes["n-sync"].hostname == "mac1"
        assert m2.nodes["n-sync"].total_memory_gb == 64.0
        assert "kv-1" in m2.kv_cache
        assert m2.kv_cache["kv-1"].model_name == "qwen-1b"
        assert m2.is_node_banned("n-bad")

    # receive_synced_state idempotent: re-pushing the same state does not grow counts again.
    @pytest.mark.asyncio
    async def test_receive_synced_state_idempotent(self, tmp_path):
        m = _make_master(tmp_path)
        state = {
            "nodes": [
                {
                    "node_id": "n-idem",
                    "hostname": "mac1",
                    "ip_address": "10.0.0.1",
                    "port": 11458,
                    "status": "online",
                    "total_memory_gb": 64.0,
                    "available_memory_gb": 48.0,
                }
            ],
            "kv_cache": [
                {
                    "cache_id": "kv-idem",
                    "model_name": "qwen-1b",
                    "node_id": "n-idem",
                    "created_at": time.time(),
                    "size_mb": 64.0,
                }
            ],
            "banned_nodes": {"n-bad": time.time() + 300},
        }
        c1 = await m.receive_synced_state(state)
        assert c1["nodes"] == 1
        assert c1["kv"] == 1
        assert c1["banned"] == 1
        c2 = await m.receive_synced_state(state)
        # Nodes/KV overwrite by key, still counted once; ban keeps the later time, equal values do not update -> 0
        assert c2["nodes"] == 1
        assert c2["kv"] == 1
        assert c2["banned"] == 0
        assert len(m.nodes) == 1
        assert len(m.kv_cache) == 1
        await m.stop()

    # Failover scenario: after receiving state, promoting the standby to leader allows immediate scheduling (it has
    # nodes).
    @pytest.mark.asyncio
    async def test_state_sync_preserves_standby_topology_on_failover(self, ha_pair):
        m1 = ha_pair["m1"]
        m2 = ha_pair["m2"]
        m1._is_leader = True
        m2._is_leader = False
        await _register_node(m1, "n-fo")
        await m1._sync_state_to_standbys()

        # Simulate m1 down, m2 promoted to leader
        m2._is_leader = True
        # m2 now holds the nodes synced from m1 and can schedule
        online = await m2.get_online_nodes()
        assert any(n.node_id == "n-fo" for n in online)
        # As the new leader, m2 can dispatch tasks to the synced nodes
        task = _task("t-fo")
        task.preferred_node_id = "n-fo"
        ok = await m2.assign_task(task)
        assert ok is True

    # The /api/ha/sync-state endpoint receives and merges full state.
    @pytest.mark.asyncio
    async def test_state_sync_endpoint_round_trip(self, ha_pair):
        s2 = ha_pair["s2"]
        m2 = ha_pair["m2"]
        m2._is_leader = False
        transport = ASGITransport(app=s2.app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post(
                "/api/ha/sync-state",
                json={
                    "nodes": [
                        {
                            "node_id": "n-ep",
                            "hostname": "mac-ep",
                            "ip_address": "10.0.0.9",
                            "port": 11458,
                            "status": "online",
                        }
                    ],
                    "kv_cache": [],
                    "banned_nodes": {},
                },
                headers=AUTH_HEADERS,
            )
            assert resp.status_code == 200
            assert resp.json()["counts"]["nodes"] == 1
        assert "n-ep" in m2.nodes

    # Single-master _build_state_sync_targets returns empty (no election).
    @pytest.mark.asyncio
    async def test_single_master_state_sync_no_targets(self, tmp_path):
        m = _make_master(tmp_path)
        targets = await m._build_state_sync_targets()
        assert targets == []
        await m.stop()

    # An invalid status string falls back to OFFLINE without raising.
    @pytest.mark.asyncio
    async def test_state_sync_bad_node_status_falls_back(self, tmp_path):
        m = _make_master(tmp_path)
        state = {
            "nodes": [{"node_id": "n-x", "status": "totally-bogus"}],
            "kv_cache": [],
            "banned_nodes": {},
        }
        counts = await m.receive_synced_state(state)
        assert counts["nodes"] == 1
        assert m.nodes["n-x"].status == NodeStatus.OFFLINE
        await m.stop()


class TestHAVoteEndpoint:
    # Single-master /api/ha/vote returns vote_granted=False (no election).
    @pytest.mark.asyncio
    async def test_vote_endpoint_single_master_rejects(self, tmp_path):
        m = _make_master(tmp_path)
        s = _make_server(m)
        transport = ASGITransport(app=s.app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post(
                "/api/ha/vote",
                json={"term": 1, "candidate_id": "other", "candidate_priority": 5},
                headers=AUTH_HEADERS,
            )
            assert resp.status_code == 200
            data = resp.json()
            assert data["vote_granted"] is False
        await m.stop()

    # An election-configured master's /api/ha/vote passes through to the election manager.
    @pytest.mark.asyncio
    async def test_vote_endpoint_with_election(self, tmp_path):
        m = _make_master(tmp_path)
        m.setup_election(node_id="master-1", priority=3)
        s = _make_server(m)
        transport = ASGITransport(app=s.app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post(
                "/api/ha/vote",
                json={"term": 1, "candidate_id": "master-2", "candidate_priority": 5},
                headers=AUTH_HEADERS,
            )
            assert resp.status_code == 200
            data = resp.json()
            assert data["vote_granted"] is True
            assert data["voter_id"] == "master-1"
        await m.stop()

    # /api/ha/vote with an invalid payload returns 422 (P1-10: pydantic validation takes over).
    @pytest.mark.asyncio
    async def test_vote_endpoint_bad_payload(self, tmp_path):
        m = _make_master(tmp_path)
        s = _make_server(m)
        transport = ASGITransport(app=s.app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post(
                "/api/ha/vote",
                json={"term": "not-an-int"},
                headers=AUTH_HEADERS,
            )
            # P1-10: pydantic HAVoteRequest.term:int rejects "not-an-int" -> 422 (FastAPI validation)
            assert resp.status_code == 422
        await m.stop()
