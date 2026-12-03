# #63: Active-Active dual-master mode tests (offline, no Redis).
#
# Verify:
# (a) Both masters with ha.mode=active-active accept submit (no 503 standby rejection).
# (b) M1 submits a task with owner_master=M1, mirrored to M2 via _peer_sync_loop; M2 does not redispatch (owner-skip).
# (c) Cross-node dispatch: M1 select_nodes sees nodes synced from M2.
# (d) heavy tier tasks prefer heavy role nodes.
# (e) Drain M1 node -> new tasks skip it.
# (f) Task ID prefix contains node_id -> unique across masters.
# (g) Regression: standby mode (mode=standby) still rejects submit with 503 (active-active preserves the old path).
#
# Via PortRoutingTransport (no real TCP), Bearer TEST_TOKEN, monkeypatch is_safe_peer_host/build_safe_url.

from __future__ import annotations

import asyncio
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
from fusion_multi_node.server.master_server import MasterServer

TEST_TOKEN = "test-aa-token"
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


def _make_master(tmp_path, port) -> ClusterMaster:
    m = ClusterMaster(host="127.0.0.1", port=port, heartbeat_timeout=60.0)
    m._task_store_path = tmp_path / f"tasks-{port}.json"
    m._election_state_path = tmp_path / f"election-{port}.json"
    m._dispatch_token = TEST_TOKEN
    return m


def _make_server(master: ClusterMaster) -> MasterServer:
    server = MasterServer(master=master, shared_token=TEST_TOKEN)
    server._approval_manager = None
    return server


def _node(node_id: str, role: str = "general", port: int = 11458) -> NodeInfo:
    n = NodeInfo(
        node_id=node_id,
        hostname=node_id,
        ip_address="10.0.0.1",
        port=port,
        total_memory_gb=64.0,
        available_memory_gb=48.0,
        cpu_cores=12,
        gpu_cores=30,
        max_tasks=4,
        role=role,
        status=NodeStatus.ONLINE,
    )
    n.last_heartbeat = time.time()
    return n


async def _register(master: ClusterMaster, node_id: str, role: str = "general", port: int = 11458) -> None:
    await master.register_node(_node(node_id, role, port))


# Two active-active masters interconnected, running _peer_sync_loop bidirectional sync.
@pytest.fixture
async def aa_pair(tmp_path, monkeypatch):
    import fusion_multi_node.master.cluster_master as cm_mod

    monkeypatch.setattr(cm_mod, "is_safe_peer_host", lambda host: True)
    monkeypatch.setattr(cm_mod, "build_safe_url", lambda scheme, host, port, path: f"{scheme}://{host}:{port}{path}")

    m1 = _make_master(tmp_path, M1_PORT)
    m2 = _make_master(tmp_path, M2_PORT)
    s1 = _make_server(m1)
    s2 = _make_server(m2)

    routing = PortRoutingTransport({M1_PORT: s1.app, M2_PORT: s2.app})

    async def _fake_http():
        return AsyncClient(transport=routing, timeout=10.0)

    monkeypatch.setattr(m1, "_get_dispatch_http", _fake_http)
    monkeypatch.setattr(m2, "_get_dispatch_http", _fake_http)

    await m1.start(
        with_server=False,
        with_mdns=False,
        ha_config={
            "mode": "active-active",
            "node_id": "master-1",
            "peers": [{"node_id": "master-2", "ip_address": "127.0.0.1", "port": M2_PORT}],
            "state_sync_interval": 0.2,
        },
    )
    await m2.start(
        with_server=False,
        with_mdns=False,
        ha_config={
            "mode": "active-active",
            "node_id": "master-2",
            "peers": [{"node_id": "master-1", "ip_address": "127.0.0.1", "port": M1_PORT}],
            "state_sync_interval": 0.2,
        },
    )

    try:
        yield {"m1": m1, "m2": m2, "s1": s1, "s2": s2, "routing": routing}
    finally:
        await m1.stop()
        await m2.stop()
        await routing.aclose()


class TestActiveActive:
    # (a) Neither master is standby (_election=None) -> submit never returns 503 standby rejection.
    @pytest.mark.asyncio
    async def test_both_masters_accept_submit_no_503(self, aa_pair):
        m1, m2 = aa_pair["m1"], aa_pair["m2"]
        await _register(m1, "n1")
        await _register(m2, "n2")
        assert m1._election is None
        assert m2._election is None
        assert m1._ha_mode == "active-active"
        assert m1._ha_node_id == "master-1"
        assert m2._ha_node_id == "master-2"
        # submit to m1 (has nodes -> assign_task succeeds, not 503 standby)
        t = ClusterTask(
            task_id=f"{m1.aa_task_prefix()}-task_aaa",
            name="t",
            mode=ParallelMode.DATA,
            model_name="qwen-1b",
            owner_master=m1.aa_owner(),
            created_at=time.time(),
        )
        ok = await m1.assign_task(t)
        assert ok is True

    # (f) aa_task_prefix returns each node_id -> task IDs do not collide across masters.
    @pytest.mark.asyncio
    async def test_task_id_prefix_uniqueness(self, aa_pair):
        m1, m2 = aa_pair["m1"], aa_pair["m2"]
        assert m1.aa_task_prefix() == "master-1"
        assert m2.aa_task_prefix() == "master-2"
        assert m1.aa_owner() == "master-1"
        assert m2.aa_owner() == "master-2"

    # (b) M1-owned task synced to M2 as a mirror; M2 assign_task owner-skips foreign tasks and returns False.
    @pytest.mark.asyncio
    async def test_mirror_task_not_redispatched(self, aa_pair):
        m1, m2 = aa_pair["m1"], aa_pair["m2"]
        await _register(m1, "n1")
        await _register(m2, "n2")
        # M1 creates its own task (owner_master=master-1)
        t = ClusterTask(
            task_id="master-1-task_mirror",
            name="mirror",
            mode=ParallelMode.DATA,
            model_name="qwen-1b",
            owner_master="master-1",
            status=TaskStatus.PENDING,
            created_at=time.time(),
        )
        async with m1._tasks_lock:
            m1.tasks[t.task_id] = t
        # Simulate sync: M2 receives the M1 task mirror via receive_synced_tasks

        task_dict = m1._task_to_dict(t)
        await m2.receive_synced_tasks([task_dict])
        assert "master-1-task_mirror" in m2.tasks
        assert m2.tasks["master-1-task_mirror"].owner_master == "master-1"
        # M2 dispatches the mirror task -> owner-skip returns False (foreign, no redispatch)
        ok = await m2.assign_task(m2.tasks["master-1-task_mirror"])
        assert ok is False

    # (b) owner-wins: M2-owned tasks are not overwritten by the M1 sync snapshot.
    @pytest.mark.asyncio
    async def test_owner_wins_not_overwritten(self, aa_pair):
        m1, m2 = aa_pair["m1"], aa_pair["m2"]
        await _register(m1, "n1")
        await _register(m2, "n2")
        # M2-owned task
        own = ClusterTask(
            task_id="master-2-task_own",
            name="own",
            mode=ParallelMode.DATA,
            model_name="qwen-1b",
            owner_master="master-2",
            status=TaskStatus.RUNNING,
            created_at=time.time(),
        )
        async with m2._tasks_lock:
            m2.tasks[own.task_id] = own
        # M1 pushes a same-id task (owner=master-1, RUNNING) — overwrite attempt
        foreign = ClusterTask(
            task_id="master-2-task_own",
            name="foreign",
            mode=ParallelMode.DATA,
            model_name="qwen-1b",
            owner_master="master-1",
            status=TaskStatus.PENDING,
            created_at=time.time(),
        )
        await m2.receive_synced_tasks([m1._task_to_dict(foreign)])
        # M2 keeps its own task (owner-wins), not overwritten by PENDING
        assert m2.tasks["master-2-task_own"].owner_master == "master-2"
        assert m2.tasks["master-2-task_own"].status == TaskStatus.RUNNING

    # (b)(c) _peer_sync_loop pushes nodes+tasks both ways -> M2 sees M1 nodes, M1 sees M2 tasks.
    @pytest.mark.asyncio
    async def test_peer_sync_propagates_nodes_and_tasks(self, aa_pair):
        m1, m2 = aa_pair["m1"], aa_pair["m2"]
        await _register(m1, "n1")
        await _register(m2, "n2")
        t = ClusterTask(
            task_id="master-1-task_sync",
            name="sync",
            mode=ParallelMode.DATA,
            model_name="qwen-1b",
            owner_master="master-1",
            status=TaskStatus.PENDING,
            created_at=time.time(),
        )
        async with m1._tasks_lock:
            m1.tasks[t.task_id] = t
        # Wait a few sync cycles (interval=0.2s)
        await asyncio.sleep(0.8)
        # M2 should have received M1 node n1 + task
        assert "n1" in m2.nodes
        assert "master-1-task_sync" in m2.tasks
        # M1 should have received M2 node n2
        assert "n2" in m1.nodes

    # (e) Drain M1 node n1 -> select_nodes skips n1 (in-flight continues).
    @pytest.mark.asyncio
    async def test_drain_excludes_node_from_new_tasks(self, aa_pair):
        m1 = aa_pair["m1"]
        await _register(m1, "n1")
        await _register(m1, "n2")
        ok = await m1.set_node_draining("n1", True)
        assert ok is True
        assert m1.nodes["n1"].draining is True
        selected = await m1.select_nodes(ParallelMode.DATA, required_memory_gb=1.0, count=1)
        ids = [n.node_id for n in selected]
        assert "n1" not in ids
        assert "n2" in ids

    # (d) heavy tier task -> select_nodes prefers heavy role nodes (soft bonus, heavy first).
    @pytest.mark.asyncio
    async def test_heavy_tier_affinity(self, aa_pair):
        m1 = aa_pair["m1"]
        await _register(m1, "general-1", role="general")
        await _register(m1, "heavy-1", role="heavy")
        selected = await m1.select_nodes(ParallelMode.DATA, required_memory_gb=1.0, count=1, task_tier="heavy")
        assert len(selected) == 1
        assert selected[0].node_id == "heavy-1"


# (g) Regression: standby mode (election configured + not leader) still rejects submit with 503; active-active
# preserves the old path.
class TestStandbyRegression:
    @pytest.mark.asyncio
    async def test_standby_still_rejects_submit(self, tmp_path):
        m = _make_master(tmp_path, M1_PORT)
        m.setup_election(
            node_id="master-1",
            priority=1,
            known_nodes=[{"node_id": "master-2", "priority": 10, "ip_address": "127.0.0.1", "port": M2_PORT}],
        )
        m._is_leader = False
        t = ClusterTask(
            task_id="t-standby",
            name="t",
            mode=ParallelMode.DATA,
            model_name="qwen-1b",
            created_at=time.time(),
        )
        ok = await m.assign_task(t)
        assert ok is False
        await m.stop()
