# Cluster Master tests.
#
# Tests ClusterMaster, NodeInfo, ClusterTask, KVCacheEntry, etc.
# User directive: require test coverage 90%+.
# No external API callers — these are internal unit tests.
# Data schemas: NodeInfo, ClusterTask, KVCacheEntry dataclasses from cluster_master module.

import asyncio
import time

import pytest

from fusion_multi_node.master.cluster_master import (
    ClusterMaster,
    ClusterTask,
    KVCacheEntry,
    NodeInfo,
    NodeStatus,
    ParallelMode,
    TaskStatus,
)


class TestNodeStatus:
    def test_values(self):
        assert NodeStatus.ONLINE.value == "online"
        assert NodeStatus.OFFLINE.value == "offline"
        assert NodeStatus.BUSY.value == "busy"
        assert NodeStatus.ERROR.value == "error"


class TestTaskStatus:
    def test_values(self):
        assert TaskStatus.PENDING.value == "pending"
        assert TaskStatus.RUNNING.value == "running"
        assert TaskStatus.COMPLETED.value == "completed"
        assert TaskStatus.FAILED.value == "failed"
        assert TaskStatus.MIGRATED.value == "migrated"
        assert TaskStatus.TIMEOUT.value == "timeout"


class TestNodeInfo:
    def test_basic(self):
        info = NodeInfo(node_id="n1", hostname="mac1", ip_address="10.0.0.1", port=11458)
        assert info.node_id == "n1"
        assert info.status == NodeStatus.OFFLINE
        assert info.active_tasks == 0
        assert info.max_tasks == 4

    def test_score_high_resources(self):
        info = NodeInfo(
            node_id="n1",
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            total_memory_gb=64.0,
            available_memory_gb=50.0,
            active_tasks=0,
            max_tasks=4,
            network_rtt_ms=5.0,
        )
        score = info.score
        assert 0 < score <= 1

    def test_score_low_resources(self):
        info = NodeInfo(
            node_id="n2",
            hostname="mac2",
            ip_address="10.0.0.2",
            port=11458,
            total_memory_gb=64.0,
            available_memory_gb=5.0,
            active_tasks=4,
            max_tasks=4,
            network_rtt_ms=50.0,
        )
        score = info.score
        assert 0 <= score <= 1


class TestClusterTask:
    def test_basic(self):
        task = ClusterTask(task_id="t1", name="inference", mode=ParallelMode.PIPELINE)
        assert task.status == TaskStatus.PENDING
        assert task.model_name == ""
        assert task.assigned_nodes == []

    def test_with_model(self):
        task = ClusterTask(
            task_id="t1",
            name="inference",
            mode=ParallelMode.DATA,
            model_name="llama",
            assigned_nodes=["n1", "n2"],
        )
        assert task.mode == ParallelMode.DATA
        assert len(task.assigned_nodes) == 2


class TestKVCacheEntry:
    def test_basic(self):
        entry = KVCacheEntry(
            cache_id="c1",
            model_name="test",
            node_id="n1",
            created_at=time.time(),
            size_mb=100.0,
        )
        assert entry.cache_id == "c1"
        assert entry.access_count == 0
        assert entry.ttl_seconds == 3600.0


class TestClusterMaster:
    def test_init(self):
        master = ClusterMaster()
        assert len(master.nodes) == 0
        assert len(master.tasks) == 0
        assert len(master.kv_cache) == 0

    @pytest.mark.asyncio
    async def test_start_stop_no_server(self):
        master = ClusterMaster()
        await master.start(with_server=False, with_mdns=False)
        assert master._running is True
        await master.stop()
        assert master._running is False

    @pytest.mark.asyncio
    async def test_start_wires_observability(self):
        # P0-8: start() wires up _observability (routes read via it; previously always None -> 503)
        master = ClusterMaster()
        assert master._observability is None
        await master.start(with_server=False, with_mdns=False)
        assert master._observability is not None
        await master.stop()

    @pytest.mark.asyncio
    async def test_collect_observability_records_metrics(self):
        # P0-8: register a node -> _collect_observability_locked records mem_used_gb/active_tasks
        master = ClusterMaster()
        await master.start(with_server=False, with_mdns=False)
        info = NodeInfo(
            node_id="n1",
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            total_memory_gb=64.0,
            available_memory_gb=48.0,
        )
        await master.register_node(info)
        await master._collect_observability_locked()
        obs = master._observability
        latest_mem = obs.get_latest_metric("mem_used_gb", node_id="n1")
        latest_tasks = obs.get_latest_metric("active_tasks", node_id="cluster")
        assert latest_mem is not None
        assert latest_mem.value == 16.0  # 64 - 48
        assert latest_tasks is not None
        assert latest_tasks.value == 0.0
        await master.stop()

    @pytest.mark.asyncio
    async def test_register_node(self):
        master = ClusterMaster()
        info = NodeInfo(node_id="n1", hostname="mac1", ip_address="10.0.0.1", port=11458)
        await master.register_node(info)
        assert "n1" in master.nodes
        assert master.nodes["n1"].status == NodeStatus.ONLINE

    @pytest.mark.asyncio
    async def test_unregister_node(self):
        master = ClusterMaster()
        info = NodeInfo(node_id="n1", hostname="mac1", ip_address="10.0.0.1", port=11458)
        await master.register_node(info)
        await master.unregister_node("n1")
        assert "n1" not in master.nodes

    @pytest.mark.asyncio
    async def test_get_online_nodes_empty(self):
        master = ClusterMaster()
        nodes = await master.get_online_nodes()
        assert len(nodes) == 0

    @pytest.mark.asyncio
    async def test_get_online_nodes(self):
        master = ClusterMaster()
        info = NodeInfo(
            node_id="n1",
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            status=NodeStatus.ONLINE,
            last_heartbeat=time.time(),
        )
        await master.register_node(info)
        nodes = await master.get_online_nodes()
        assert len(nodes) == 1

    @pytest.mark.asyncio
    async def test_assign_task(self):
        master = ClusterMaster()
        info = NodeInfo(
            node_id="n1",
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            status=NodeStatus.ONLINE,
            available_memory_gb=50.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
        )
        await master.register_node(info)
        task = ClusterTask(task_id="t1", name="infer", mode=ParallelMode.PIPELINE, model_name="test")
        ok = await master.assign_task(task)
        assert ok is True
        assert "t1" in master.tasks

    @pytest.mark.asyncio
    async def test_assign_task_no_nodes(self):
        # P1-H: no available node -> enqueue into the priority queue (not 503), return True, PENDING until a node comes
        # online.
        master = ClusterMaster()
        task = ClusterTask(task_id="t1", name="infer", mode=ParallelMode.PIPELINE)
        ok = await master.assign_task(task)
        assert ok is True
        assert task.status == TaskStatus.PENDING
        assert task.task_id in {t.task_id for t in master._pending_queue}

    # select_nodes runs outside the lock -> a concurrent claim fills the preferred node -> in-lock reselection picks
    # another idle node.
    # Simulate: preferred n1 concurrently filled to capacity (active_tasks=max_tasks) while n2/n3 stay idle,
    # assign_task must not fail; it should reselect an idle node.
    #
    @pytest.mark.asyncio
    async def test_assign_task_toctou_backfill(self):
        master = ClusterMaster()
        # n1 at capacity (after simulated concurrent claim), n2/n3 idle with similar scores
        for nid, active in (("n1", 4), ("n2", 0), ("n3", 0)):
            info = NodeInfo(
                node_id=nid,
                hostname=f"mac{nid}",
                ip_address=f"10.0.0.{nid[-1]}",
                port=11458,
                status=NodeStatus.ONLINE,
                available_memory_gb=50.0,
                total_memory_gb=64.0,
                active_tasks=active,
                max_tasks=4,
                last_heartbeat=time.time(),
            )
            await master.register_node(info)
        # PIPELINE single shard -> select_nodes picks n1 by score (highest; active_tasks is not part of PIPELINE
        # ordering)
        # In-lock reconfirm finds n1 full -> reselects n2 or n3
        task = ClusterTask(task_id="t-toctou", name="infer", mode=ParallelMode.PIPELINE, model_name="test")
        ok = await master.assign_task(task)
        assert ok is True
        # The dispatched node must not be the full n1
        assert "n1" not in task.assigned_nodes
        assert len(task.assigned_nodes) == 1
        assert task.assigned_nodes[0] in ("n2", "n3")

    @pytest.mark.asyncio
    async def test_complete_task(self):
        master = ClusterMaster()
        info = NodeInfo(
            node_id="n1",
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            status=NodeStatus.ONLINE,
            available_memory_gb=50.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
        )
        await master.register_node(info)
        task = ClusterTask(task_id="t1", name="infer", mode=ParallelMode.PIPELINE, model_name="test")
        await master.assign_task(task)
        await master.complete_task("t1")
        assert master.tasks["t1"].status == TaskStatus.COMPLETED

    @pytest.mark.asyncio
    async def test_complete_task_with_error_sets_failed(self):
        master = ClusterMaster()
        info = NodeInfo(
            node_id="n1",
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            status=NodeStatus.ONLINE,
            available_memory_gb=50.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
        )
        await master.register_node(info)
        task = ClusterTask(task_id="t1", name="infer", mode=ParallelMode.PIPELINE, model_name="test")
        await master.assign_task(task)
        await master.complete_task("t1", error="OOM")
        assert master.tasks["t1"].status == TaskStatus.FAILED
        assert master.tasks["t1"].error == "OOM"

    @pytest.mark.asyncio
    async def test_migrate_task(self):
        master = ClusterMaster()
        info1 = NodeInfo(
            node_id="n1",
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            status=NodeStatus.ONLINE,
            available_memory_gb=50.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
        )
        info2 = NodeInfo(
            node_id="n2",
            hostname="mac2",
            ip_address="10.0.0.2",
            port=11458,
            status=NodeStatus.ONLINE,
            available_memory_gb=60.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
        )
        await master.register_node(info1)
        await master.register_node(info2)
        task = ClusterTask(task_id="t1", name="infer", mode=ParallelMode.PIPELINE, model_name="test")
        await master.assign_task(task)
        ok = await master.migrate_task("t1")
        assert ok is True
        assert master.tasks["t1"].status == TaskStatus.RUNNING

    @pytest.mark.asyncio
    async def test_migrate_task_not_found(self):
        master = ClusterMaster()
        ok = await master.migrate_task("nope")
        assert ok is False

    @pytest.mark.asyncio
    async def test_check_heartbeat(self):
        master = ClusterMaster()
        info = NodeInfo(
            node_id="n1",
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            status=NodeStatus.ONLINE,
            last_heartbeat=time.time(),
        )
        await master.register_node(info)
        ok = await master.check_heartbeat("n1")
        assert ok is True

    @pytest.mark.asyncio
    async def test_check_heartbeat_stale_sets_offline(self):
        master = ClusterMaster(heartbeat_timeout=5.0)
        info = NodeInfo(node_id="n1", hostname="mac1", ip_address="10.0.0.1", port=11458)
        await master.register_node(info)
        master.nodes["n1"].last_heartbeat = time.time() - 100
        ok = await master.check_heartbeat("n1")
        assert ok is False
        assert master.nodes["n1"].status == NodeStatus.OFFLINE

    @pytest.mark.asyncio
    async def test_check_heartbeat_missing_node(self):
        master = ClusterMaster()
        ok = await master.check_heartbeat("nope")
        assert ok is False

    @pytest.mark.asyncio
    async def test_check_timeouts(self):
        master = ClusterMaster()
        info = NodeInfo(
            node_id="n1",
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            status=NodeStatus.ONLINE,
            available_memory_gb=50.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
        )
        await master.register_node(info)
        task = ClusterTask(
            task_id="t1",
            name="infer",
            mode=ParallelMode.PIPELINE,
            model_name="test",
            timeout_seconds=0.01,
        )
        await master.assign_task(task)
        master.tasks["t1"].status = TaskStatus.RUNNING
        master.tasks["t1"].started_at = time.time() - 1
        timed_out = await master.check_timeouts()
        assert "t1" in timed_out
        assert master.tasks["t1"].status == TaskStatus.PENDING

    @pytest.mark.asyncio
    async def test_select_nodes(self):
        master = ClusterMaster()
        info1 = NodeInfo(
            node_id="n1",
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            status=NodeStatus.ONLINE,
            available_memory_gb=50.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
        )
        info2 = NodeInfo(
            node_id="n2",
            hostname="mac2",
            ip_address="10.0.0.2",
            port=11458,
            status=NodeStatus.ONLINE,
            available_memory_gb=60.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
        )
        await master.register_node(info1)
        await master.register_node(info2)
        selected = await master.select_nodes(ParallelMode.PIPELINE, required_memory_gb=10.0, count=2)
        assert len(selected) == 2

    @pytest.mark.asyncio
    async def test_select_nodes_insufficient(self):
        master = ClusterMaster()
        info = NodeInfo(
            node_id="n1",
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            status=NodeStatus.ONLINE,
            available_memory_gb=5.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
        )
        await master.register_node(info)
        selected = await master.select_nodes(ParallelMode.PIPELINE, required_memory_gb=50.0, count=1)
        assert len(selected) == 0

    @pytest.mark.asyncio
    async def test_select_nodes_exclude_blacklist(self):
        master = ClusterMaster()
        info1 = NodeInfo(
            node_id="n1",
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            status=NodeStatus.ONLINE,
            available_memory_gb=50.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
        )
        info2 = NodeInfo(
            node_id="n2",
            hostname="mac2",
            ip_address="10.0.0.2",
            port=11458,
            status=NodeStatus.ONLINE,
            available_memory_gb=50.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
        )
        await master.register_node(info1)
        await master.register_node(info2)
        # #31 exclude_nodes hard blocklist: n1 excluded, only n2 left
        selected = await master.select_nodes(
            ParallelMode.DATA,
            required_memory_gb=10.0,
            count=1,
            exclude_nodes=["n1"],
        )
        assert len(selected) == 1
        assert selected[0].node_id == "n2"

    @pytest.mark.asyncio
    async def test_select_nodes_exclude_all_empty(self):
        master = ClusterMaster()
        info1 = NodeInfo(
            node_id="n1",
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            status=NodeStatus.ONLINE,
            available_memory_gb=50.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
        )
        await master.register_node(info1)
        # #31 all nodes excluded -> no candidates, returns empty (no fallback to blocklisted nodes)
        selected = await master.select_nodes(
            ParallelMode.DATA,
            required_memory_gb=10.0,
            count=1,
            exclude_nodes=["n1"],
        )
        assert selected == []

    @pytest.mark.asyncio
    async def test_select_nodes_preferred_soft_hint(self):
        master = ClusterMaster()
        info1 = NodeInfo(
            node_id="n1",
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            status=NodeStatus.ONLINE,
            available_memory_gb=50.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
        )
        info2 = NodeInfo(
            node_id="n2",
            hostname="mac2",
            ip_address="10.0.0.2",
            port=11458,
            status=NodeStatus.ONLINE,
            available_memory_gb=50.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
        )
        await master.register_node(info1)
        await master.register_node(info2)
        # preferred_node_id soft hint: prefer n1 (preferred_bonus)
        selected = await master.select_nodes(
            ParallelMode.DATA,
            required_memory_gb=10.0,
            count=1,
            preferred_node_id="n1",
        )
        assert len(selected) == 1
        assert selected[0].node_id == "n1"

    @pytest.mark.asyncio
    async def test_assign_task_exclude_nodes_passthrough(self):
        # #31 end-to-end: assign_task passes exclude_nodes through; excluded nodes get no dispatch
        master = ClusterMaster()
        bad = NodeInfo(
            node_id="bad",
            hostname="mac-bad",
            ip_address="10.0.0.9",
            port=11458,
            status=NodeStatus.ONLINE,
            available_memory_gb=50.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
        )
        good = NodeInfo(
            node_id="good",
            hostname="mac-good",
            ip_address="10.0.0.8",
            port=11458,
            status=NodeStatus.ONLINE,
            available_memory_gb=50.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
        )
        await master.register_node(bad)
        await master.register_node(good)
        task = ClusterTask(
            task_id="t-exclude-1",
            name="retry-avoid",
            mode=ParallelMode.DATA,
            model_name="small",
            timeout_seconds=30.0,
            user="u1",
            created_at=time.time(),
            required_capability="",
            preferred_node_id="",
            exclude_nodes=["bad"],
        )
        ok = await master.assign_task(task)
        assert ok
        assert task.status == TaskStatus.RUNNING
        assert task.assigned_nodes == ["good"]

    @pytest.mark.asyncio
    async def test_register_kv_cache(self):
        master = ClusterMaster()
        entry = KVCacheEntry(
            cache_id="c1",
            model_name="test",
            node_id="n1",
            created_at=time.time(),
            size_mb=100.0,
        )
        await master.register_kv_cache(entry)
        assert "c1" in master.kv_cache

    @pytest.mark.asyncio
    async def test_find_kv_cache(self):
        master = ClusterMaster()
        info = NodeInfo(
            node_id="n1",
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            status=NodeStatus.ONLINE,
            last_heartbeat=time.time(),
        )
        await master.register_node(info)
        entry = KVCacheEntry(
            cache_id="c1",
            model_name="test",
            node_id="n1",
            created_at=time.time(),
            size_mb=100.0,
        )
        await master.register_kv_cache(entry)
        found = await master.find_kv_cache("test")
        assert found is not None
        assert found.cache_id == "c1"

    @pytest.mark.asyncio
    async def test_find_kv_cache_missing(self):
        master = ClusterMaster()
        found = await master.find_kv_cache("nope")
        assert found is None

    @pytest.mark.asyncio
    async def test_find_kv_cache_offline_node_skips(self):
        master = ClusterMaster()
        info = NodeInfo(node_id="n1", hostname="mac1", ip_address="10.0.0.1", port=11458)
        await master.register_node(info)
        master.nodes["n1"].status = NodeStatus.OFFLINE
        entry = KVCacheEntry(
            cache_id="c1",
            model_name="test",
            node_id="n1",
            created_at=time.time(),
            size_mb=100.0,
        )
        await master.register_kv_cache(entry)
        found = await master.find_kv_cache("test")
        assert found is None
        assert "c1" in master.kv_cache

    @pytest.mark.asyncio
    async def test_find_kv_cache_expired(self):
        master = ClusterMaster()
        info = NodeInfo(
            node_id="n1",
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            status=NodeStatus.ONLINE,
            last_heartbeat=time.time(),
        )
        await master.register_node(info)
        entry = KVCacheEntry(
            cache_id="c1",
            model_name="test",
            node_id="n1",
            created_at=time.time() - 5000,
            size_mb=100.0,
            ttl_seconds=1.0,
        )
        await master.register_kv_cache(entry)
        found = await master.find_kv_cache("test")
        assert found is None
        assert "c1" not in master.kv_cache

    @pytest.mark.asyncio
    async def test_find_kv_cache_lock_order_no_nested_cross_domain(self):
        # P1-12 (audit §2.4/§4.4): find_kv_cache must follow nodes->kv order; the two locks must never nest.
        # Must not await cross-domain _nodes_lock while holding _kv_lock.
        master = ClusterMaster()
        info = NodeInfo(
            node_id="n1",
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            status=NodeStatus.ONLINE,
            last_heartbeat=time.time(),
        )
        await master.register_node(info)
        await master.register_kv_cache(
            KVCacheEntry(cache_id="c1", model_name="test", node_id="n1", created_at=time.time(), size_mb=100.0)
        )

        nested = {"kv_held_during_nodes_acquire": False}
        real_nodes_lock = master._nodes_lock
        real_kv_lock = master._kv_lock

        orig_nodes_acquire = real_nodes_lock.acquire
        orig_kv_release = real_kv_lock.release

        async def spy_nodes_acquire():
            if real_kv_lock.locked():
                nested["kv_held_during_nodes_acquire"] = True
            return await orig_nodes_acquire()

        async def spy_kv_release():
            return await orig_kv_release()

        master._nodes_lock.acquire = spy_nodes_acquire  # type: ignore[method-assign]
        master._kv_lock.release = spy_kv_release  # type: ignore[method-assign]
        try:
            found = await master.find_kv_cache("test")
        finally:
            master._nodes_lock.acquire = orig_nodes_acquire  # type: ignore[method-assign]
            master._kv_lock.release = orig_kv_release  # type: ignore[method-assign]
        assert found is not None
        assert found.cache_id == "c1"
        assert nested["kv_held_during_nodes_acquire"] is False, (
            "find_kv_cache 在 _kv_lock 持有区获取 _nodes_lock (kv→nodes 嵌套, 违反 nodes→kv 锁序)"
        )

    @pytest.mark.asyncio
    async def test_get_stats(self):
        master = ClusterMaster()
        info = NodeInfo(node_id="n1", hostname="mac1", ip_address="10.0.0.1", port=11458)
        await master.register_node(info)
        stats = await master.get_stats()
        assert "total_nodes" in stats
        assert "online_nodes" in stats

    @pytest.mark.asyncio
    async def test_start_mdns(self):
        from unittest.mock import MagicMock, patch

        master = ClusterMaster()
        # Mock the real Zeroconf to avoid a race between the background thread's event loop and close()
        # (Python 3.14 + zeroconf 0.150: close() before _async_setup completes -> RuntimeError Event loop is closed)
        mock_zc = MagicMock()
        with (
            patch("zeroconf.Zeroconf", return_value=mock_zc),
            patch("zeroconf.ServiceInfo"),
            patch.object(
                ClusterMaster,
                "_collect_mdns_props",
                return_value=("MacBookPro", "32.0"),
            ),
        ):
            await master._start_mdns()
            master._stop_mdns()
            mock_zc.register_service.assert_called_once()
            mock_zc.close.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_online_nodes_stale_excluded_pure_snapshot(self):
        # R6: get_online_nodes is a pure snapshot, no state change. Stale nodes are excluded but stay ONLINE.
        master = ClusterMaster(heartbeat_timeout=0.01)
        info = NodeInfo(node_id="n1", hostname="mac1", ip_address="10.0.0.1", port=11458)
        await master.register_node(info)
        master.nodes["n1"].last_heartbeat = time.time() - 100
        online = await master.get_online_nodes()
        assert len(online) == 0
        # Reads must not have side effects — state stays ONLINE; transitions are left to _refresh_node_statuses
        assert master.nodes["n1"].status == NodeStatus.ONLINE

    @pytest.mark.asyncio
    async def test_refresh_node_statuses_stale_goes_offline(self):
        # R6: state transitions happen only in _refresh_node_statuses (called by the health loop), not on read paths.
        master = ClusterMaster(heartbeat_timeout=0.01)
        info = NodeInfo(node_id="n1", hostname="mac1", ip_address="10.0.0.1", port=11458)
        await master.register_node(info)
        master.nodes["n1"].last_heartbeat = time.time() - 100
        await master._refresh_node_statuses()
        assert master.nodes["n1"].status == NodeStatus.OFFLINE

    @pytest.mark.asyncio
    async def test_refresh_node_statuses_busy_to_online(self):
        # R6: a BUSY node returns to ONLINE when active_tasks drops.
        master = ClusterMaster()
        info = NodeInfo(node_id="n1", hostname="mac1", ip_address="10.0.0.1", port=11458)
        info.status = NodeStatus.BUSY
        info.active_tasks = 0
        info.max_tasks = 4
        await master.register_node(info)
        master.nodes["n1"].last_heartbeat = time.time()
        await master._refresh_node_statuses()
        assert master.nodes["n1"].status == NodeStatus.ONLINE

    @pytest.mark.asyncio
    async def test_complete_task_decrements_active(self):
        master = ClusterMaster()
        info = NodeInfo(
            node_id="n1",
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            status=NodeStatus.ONLINE,
            available_memory_gb=50.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
        )
        await master.register_node(info)
        task = ClusterTask(task_id="t1", name="infer", mode=ParallelMode.PIPELINE, model_name="test")
        await master.assign_task(task)
        assert master.nodes["n1"].active_tasks >= 1
        await master.complete_task("t1")
        assert master.nodes["n1"].active_tasks == 0

    @pytest.mark.asyncio
    async def test_dispatch_http_timeout_follows_task_timeout_seconds(self):
        # P1-13 (audit §5.4): _dispatch_to_node HTTP timeout must follow task.timeout_seconds, not a fixed 300s.
        master = ClusterMaster()
        info = NodeInfo(
            node_id="n1",
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            status=NodeStatus.ONLINE,
            last_heartbeat=time.time(),
        )
        await master.register_node(info)
        nodes_snap = await master._snapshot_nodes(["n1"])
        token = master._get_dispatch_token()

        captured = {}

        class FakeResponse:
            status_code = 200

            def json(self):
                return {"status": "ok", "result": {"ok": True}}

        class FakeClient:
            async def post(self, url, json=None, headers=None, timeout=None):
                captured["timeout"] = timeout
                return FakeResponse()

        task = ClusterTask(
            task_id="t-long",
            name="infer",
            mode=ParallelMode.DATA,
            model_name="test",
            timeout_seconds=600.0,
        )
        result = await master._dispatch_to_node(FakeClient(), task, "n1", nodes_snap, token)
        assert result == {"ok": True, "node_id": "n1"}
        # 600s task -> HTTP timeout = 600 + 30 buffer = 630 (>300, no longer cut short)
        assert captured["timeout"] == 630.0

    @pytest.mark.asyncio
    async def test_dispatch_http_timeout_floor(self):
        # P1-13: a tiny timeout_seconds must not push the HTTP timeout below the 30s floor.
        master = ClusterMaster()
        info = NodeInfo(
            node_id="n1",
            hostname="mac1",
            ip_address="10.0.0.1",
            port=11458,
            status=NodeStatus.ONLINE,
            last_heartbeat=time.time(),
        )
        await master.register_node(info)
        nodes_snap = await master._snapshot_nodes(["n1"])
        token = master._get_dispatch_token()

        captured = {}

        class FakeResponse:
            status_code = 200

            def json(self):
                return {"status": "ok", "result": {"ok": True}}

        class FakeClient:
            async def post(self, url, json=None, headers=None, timeout=None):
                captured["timeout"] = timeout
                return FakeResponse()

        task = ClusterTask(
            task_id="t-tiny",
            name="infer",
            mode=ParallelMode.DATA,
            model_name="test",
            timeout_seconds=1.0,
        )
        await master._dispatch_to_node(FakeClient(), task, "n1", nodes_snap, token)
        # 1s + 30 buffer = 31, above the 30 floor
        assert captured["timeout"] == 31.0

    @pytest.mark.asyncio
    async def test_complete_task_missing(self):
        master = ClusterMaster()
        await master.complete_task("nope")

    @pytest.mark.asyncio
    async def test_health_check_loop(self):
        master = ClusterMaster()
        master._running = True
        task = asyncio.create_task(master._health_check_loop())
        await asyncio.sleep(0.05)
        master._running = False
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    def test_estimate_memory_70b(self):
        master = ClusterMaster()
        task = ClusterTask(
            task_id="t1",
            name="infer",
            mode=ParallelMode.PIPELINE,
            model_name="llama-70b",
        )
        mem = master._estimate_memory(task)
        assert mem > 30.0

    def test_estimate_memory_13b(self):
        master = ClusterMaster()
        task = ClusterTask(
            task_id="t1",
            name="infer",
            mode=ParallelMode.PIPELINE,
            model_name="llama-13b",
        )
        mem = master._estimate_memory(task)
        assert mem > 10.0

    def test_estimate_memory_8b(self):
        master = ClusterMaster()
        task = ClusterTask(
            task_id="t1",
            name="infer",
            mode=ParallelMode.PIPELINE,
            model_name="llama-8b",
        )
        mem = master._estimate_memory(task)
        assert mem > 6.0

    def test_estimate_memory_3b(self):
        master = ClusterMaster()
        task = ClusterTask(
            task_id="t1",
            name="infer",
            mode=ParallelMode.PIPELINE,
            model_name="llama-3b",
        )
        mem = master._estimate_memory(task)
        assert mem > 4.0

    def test_estimate_memory(self):
        master = ClusterMaster()
        task = ClusterTask(task_id="t1", name="infer", mode=ParallelMode.PIPELINE, model_name="test")
        mem = master._estimate_memory(task)
        assert isinstance(mem, float)
        assert mem >= 0


# P0-1: per-iteration exception isolation in background loops — a non-CancelledError in one iteration must not kill the
# loop.
class TestP01LoopFaultTolerance:
    @pytest.mark.asyncio
    async def test_persist_loop_survives_persist_failure(self):
        import fusion_multi_node.master.cluster_master as cm

        master = ClusterMaster()
        calls = {"n": 0}

        async def boom():
            calls["n"] += 1
            raise RuntimeError("模拟写盘失败")

        orig_persist = master._persist_tasks
        master._persist_tasks = boom
        orig_sleep = cm.asyncio.sleep

        async def fast_sleep(_d):
            await orig_sleep(0)

        cm.asyncio.sleep = fast_sleep
        try:
            await master.start(with_server=False, with_mdns=False)
            # P1-11: _persist_loop snapshots only when the dirty flag is set; with no dispatch the test must set the
            # flag manually to trigger the loop body.
            master._persist_dirty = True
            await orig_sleep(0.05)
            assert master._persist_task is not None
            assert not master._persist_task.done(), "持久化循环不应被异常杀死"
            assert calls["n"] >= 1, "循环体应已执行至少一次"
        finally:
            cm.asyncio.sleep = orig_sleep
            master._persist_tasks = orig_persist
            await master.stop()

    @pytest.mark.asyncio
    async def test_retry_loop_survives_assign_failure(self):
        import fusion_multi_node.master.cluster_master as cm

        master = ClusterMaster()
        task = ClusterTask(task_id="r1", name="infer", mode=ParallelMode.DATA, model_name="m")
        master._pending_retry.append(task)
        calls = {"n": 0}

        async def boom(_t):
            calls["n"] += 1
            raise RuntimeError("模拟派发失败")

        orig_assign = master.assign_task
        master.assign_task = boom
        orig_sleep = cm.asyncio.sleep

        async def fast_sleep(_d):
            await orig_sleep(0)

        cm.asyncio.sleep = fast_sleep
        try:
            await master.start(with_server=False, with_mdns=False)
            await orig_sleep(0.05)
            assert not master._retry_task.done(), "重试循环不应被异常杀死"
            assert calls["n"] >= 1, "循环体应已执行至少一次"
        finally:
            cm.asyncio.sleep = orig_sleep
            master.assign_task = orig_assign
            await master.stop()

    @pytest.mark.asyncio
    async def test_health_check_loop_survives_timeout_failure(self):
        import fusion_multi_node.master.cluster_master as cm

        master = ClusterMaster()

        async def boom():
            raise RuntimeError("模拟超时检查失败")

        master.check_timeouts = boom
        orig_sleep = cm.asyncio.sleep

        async def fast_sleep(_d):
            await orig_sleep(0)

        cm.asyncio.sleep = fast_sleep
        try:
            await master.start(with_server=False, with_mdns=False)
            await orig_sleep(0.05)
            assert not master._health_task.done(), "健康检查循环不应被异常杀死"
        finally:
            cm.asyncio.sleep = orig_sleep
            await master.stop()

    @pytest.mark.asyncio
    async def test_health_check_loop_survives_refresh_failure(self):
        import fusion_multi_node.master.cluster_master as cm

        master = ClusterMaster()

        async def ok():
            pass

        async def boom():
            raise RuntimeError("模拟刷新失败")

        master.check_timeouts = ok
        master._refresh_node_statuses = boom
        master._cleanup_completed_tasks = ok
        master._cleanup_offline_nodes = ok
        orig_sleep = cm.asyncio.sleep

        async def fast_sleep(_d):
            await orig_sleep(0)

        cm.asyncio.sleep = fast_sleep
        try:
            await master.start(with_server=False, with_mdns=False)
            await orig_sleep(0.05)
            assert not master._health_task.done(), "健康检查循环不应被刷新异常杀死"
        finally:
            cm.asyncio.sleep = orig_sleep
            await master.stop()


# Audit 0826 Batch2 P1 fault-tolerance/scheduling group — verification of 9 cluster_master fixes.
class TestP1FaultToleranceScheduling:
    def _online_node(self, node_id: str = "n1", port: int = 30001) -> NodeInfo:
        return NodeInfo(
            node_id=node_id,
            hostname=node_id,
            ip_address="10.0.0.1",
            port=port,
            status=NodeStatus.ONLINE,
            available_memory_gb=48.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
            max_tasks=4,
        )

    def _task(self, task_id: str = "t1", mode=ParallelMode.DATA) -> ClusterTask:
        return ClusterTask(
            task_id=task_id,
            name=task_id,
            mode=mode,
            model_name="qwen-1b",
            task_type="inference",
            params={"prompt": "hi", "messages": [], "max_tokens": 8},
        )

    # ── P1-1: H3 RUNNING->PENDING redispatch — _task_from_dict sets PENDING, clears assigned, merges exclude ──

    def test_p1_1_running_recovery_to_pending(self):
        master = ClusterMaster()
        d = {
            "task_id": "t-run",
            "name": "t-run",
            "mode": "data",
            "model_name": "qwen-1b",
            "status": "running",
            "assigned_nodes": ["bad-node"],
            "started_at": 123.0,
            "exclude_nodes": [],
            "params": {},
            "task_type": "inference",
            "priority": 1,
            "user": "",
            "timeout_seconds": 60,
            "created_at": 100.0,
        }
        t = master._task_from_dict(d)
        assert t.status == TaskStatus.PENDING, "RUNNING 恢复应转 PENDING"
        assert t.started_at == 0.0, "恢复清 started_at"
        assert t.assigned_nodes == [], "恢复清 assigned_nodes"
        assert "bad-node" in t.exclude_nodes, "原 assigned_nodes 应并入 exclude_nodes 不回坏节点"

    def test_p1_1_migrated_recovery_to_pending(self):
        master = ClusterMaster()
        d = {
            "task_id": "t-mig",
            "name": "t-mig",
            "mode": "data",
            "model_name": "qwen-1b",
            "status": "migrated",
            "assigned_nodes": ["n-old"],
            "started_at": 99.0,
            "exclude_nodes": ["n-existing"],
            "params": {},
            "task_type": "inference",
            "priority": 1,
            "user": "",
            "timeout_seconds": 60,
            "created_at": 100.0,
        }
        t = master._task_from_dict(d)
        assert t.status == TaskStatus.PENDING
        assert t.started_at == 0.0
        assert "n-old" in t.exclude_nodes and "n-existing" in t.exclude_nodes, "assigned 并入既有 exclude 不丢"

    # ── P1-14: timeout retry adds a bounded retry exclude + backoff ──

    @pytest.mark.asyncio
    async def test_p1_14_retry_merges_exclude(self):
        master = ClusterMaster()
        task = self._task("t-retry")
        task.assigned_nodes = ["bad-1"]
        task.exclude_nodes = []
        master._enqueue_retry(task)
        assert task.status == TaskStatus.PENDING
        assert task.retry_exclude_nodes == ["bad-1"], "#171 重试应把 assigned_nodes 记为本轮 bounded retry exclude"
        assert task.exclude_nodes == [], "#171 retry exclude 不再并入 exclude_nodes (用户排除保持原样)"
        assert task.assigned_nodes == [], "重试清 assigned_nodes"
        assert task.next_retry_at > 0.0, "P1-21 退避: next_retry_at 已设"

    @pytest.mark.asyncio
    async def test_p1_14_retry_dedup_exclude(self):
        master = ClusterMaster()
        task = self._task("t-dedup")
        task._last_failed_nodes = ["dup", "dup", "other"]
        task.assigned_nodes = []
        master._enqueue_retry(task)
        assert task.retry_exclude_nodes.count("dup") == 1, "#171 retry exclude 不重复"
        assert task.retry_exclude_nodes == ["dup", "other"]

    # ──
    # P1-21: exponential retry backoff + next_retry_at persistence ──

    @pytest.mark.asyncio
    async def test_p1_21_backoff_exponential(self):
        master = ClusterMaster()
        master._max_retry_attempts = 5  # Default
        # 1 (finalize path allows only 1 retry); raised to exercise exponential backoff
        task = self._task("t-bo")
        master._enqueue_retry(task)
        b1 = task.next_retry_at - time.time()
        assert 29 <= b1 <= 31, f"第 1 次退避 ~30s, 实际 {b1}"
        master._enqueue_retry(task)
        b2 = task.next_retry_at - time.time()
        assert 59 <= b2 <= 61, f"第 2 次退避 ~60s, 实际 {b2}"

    def test_p1_21_next_retry_at_persisted(self):
        master = ClusterMaster()
        task = self._task("t-persist")
        task.next_retry_at = 12345.0
        task._retry_count = 2
        d = master._task_to_dict(task)
        assert d["next_retry_at"] == 12345.0, "next_retry_at 须持久化"
        assert d["_retry_count"] == 2, "_retry_count 须持久化"

    # ── P1-23: agent 429 does not accumulate circuit-breaker faults (returns a rate_limited dict, no raise) ──

    @pytest.mark.asyncio
    async def test_p1_23_dispatch_429_no_fault(self, monkeypatch):
        from fusion_multi_node.master import cluster_master as _cm_mod
        from fusion_multi_node.utils import auth as _auth_mod

        master = ClusterMaster()
        master._dispatch_token = "tok"
        monkeypatch.setattr(_cm_mod, "is_safe_peer_host", lambda host: True)
        monkeypatch.setattr(_auth_mod, "is_safe_peer_host", lambda host: True)

        class _429Resp:
            status_code = 429
            text = "rate limited"
            headers = {"Retry-After": "5"}

        class _429Client:
            is_closed = False

            async def post(self, url, json=None, headers=None, timeout=None):
                return _429Resp()

            async def aclose(self):
                pass

        master._dispatch_http = _429Client()
        node = self._online_node("n1", 30001)
        r = await master._dispatch_to_node(_429Client(), self._task("t-429"), "n1", {"n1": node}, "tok")
        assert r.get("rate_limited") is True, "429 应返 rate_limited dict (不 raise)"
        assert "n1" not in master._banned_nodes, "429 不应 ban 节点"
        assert not master._fault_counts.get("n1"), "429 不应累熔断 fault"

    # ── P1-18: agent overload does not accumulate circuit-breaker faults (transient, retryable on other nodes) ──

    @pytest.mark.asyncio
    async def test_p1_18_dispatch_overload_no_fault(self, monkeypatch):
        master = ClusterMaster()
        master._dispatch_token = "tok"
        # _dispatch_data calls _dispatch_to_node concurrently; the mock returns an overload dict to verify
        # classification
        fault_calls = []

        async def _fake_dispatch(client, task, nid, nodes, tok):
            return {"task_id": task.task_id, "error": "节点任务已满", "overload": True}

        monkeypatch.setattr(master, "_dispatch_to_node", _fake_dispatch)
        original_report_fault = master.report_fault

        async def _spy_fault(node_id, fault_type="", message=""):
            fault_calls.append((node_id, fault_type))
            return await original_report_fault(node_id, fault_type, message)

        monkeypatch.setattr(master, "report_fault", _spy_fault)
        nodes_snap = {"n1": self._online_node("n1", 30001), "n2": self._online_node("n2", 30002)}
        task = self._task("t-overload")
        task.assigned_nodes = ["n1", "n2"]
        await master._dispatch_data(task, ["n1", "n2"], nodes_snap, "tok")
        # overload = transient; no report_fault call, no ban
        assert not fault_calls, "overload 不应累熔断 fault"
        assert "n1" not in master._banned_nodes and "n2" not in master._banned_nodes, "overload 不应 ban"

    # ── P1-19: priority queue cap — assign returns False when full ──

    @pytest.mark.asyncio
    async def test_p1_19_pending_queue_cap_rejects(self):
        master = ClusterMaster()
        master.configure_scheduling(0, max_pending_queue=3)  # Unlimited quota, queue cap 3
        for i in range(3):
            ok = await master.assign_task(self._task(f"q-{i}"))
            assert ok is True, f"前 3 个应入队: q-{i}"
        rejected = await master.assign_task(self._task("q-3"))
        assert rejected is False, "队列满第 4 个应返 False (submit 503)"
        assert len(master._pending_queue) == 3, "队列应保持 3 不超"

    @pytest.mark.asyncio
    async def test_p1_19_force_requeue_bypasses_cap(self):
        master = ClusterMaster()
        master.configure_scheduling(0, max_pending_queue=2)
        for i in range(2):
            await master.assign_task(self._task(f"q-{i}"))
        t = self._task("force-1")
        ok = master._enqueue_pending(t, force=True)
        assert ok is True, "force 重入队绕上限"
        assert len(master._pending_queue) == 3, "force 不受 cap"

    # ── P1-15: node OFFLINE auto-migrates in-flight tasks (to MIGRATED -> retry) ──

    @pytest.mark.asyncio
    async def test_p1_15_offline_requeues_running(self, monkeypatch):
        from fusion_multi_node.master import cluster_master as _cm_mod
        from fusion_multi_node.utils import auth as _auth_mod

        monkeypatch.setattr(_cm_mod, "is_safe_peer_host", lambda host: True)
        monkeypatch.setattr(_auth_mod, "is_safe_peer_host", lambda host: True)

        master = ClusterMaster()
        master._dispatch_token = "tok"

        class _HoldResp:
            status_code = 200
            text = "ok"

            def json(self):
                return {"status": "ok", "result": {"output": "ok"}}

        class _HoldClient:
            is_closed = False

            async def post(self, url, json=None, headers=None, timeout=None):
                await asyncio.sleep(30.0)
                return _HoldResp()

            async def aclose(self):
                pass

        master._dispatch_http = _HoldClient()
        node = self._online_node("n1", 30010)
        await master.register_node(node)
        task = self._task("t-offline")
        await master.assign_task(task)
        await asyncio.sleep(0.05)
        assert task.status == TaskStatus.RUNNING, f"任务应 RUNNING (派发挂起): {task.status}"
        assert task.assigned_nodes == ["n1"]

        async with master._nodes_lock:
            node.last_heartbeat = 0.0  # Heartbeat timeout -> refresh logic marks OFFLINE
        await master._refresh_node_statuses()
        assert node.status == NodeStatus.OFFLINE, "心跳超时应标 OFFLINE"
        assert "n1" in task.retry_exclude_nodes, "#171 OFFLINE 节点应记为本轮 bounded retry exclude"
        assert task.status in (TaskStatus.PENDING, TaskStatus.MIGRATED), f"在途任务应转 PENDING/MIGRATED: {task.status}"

    # ── P1-13: explicit httpx.Limits configuration ──

    @pytest.mark.asyncio
    async def test_p1_13_dispatch_http_limits(self):
        master = ClusterMaster()
        client = await master._get_dispatch_http()
        assert client is not None
        assert not client.is_closed, "派发 HTTP client 已建"

    @pytest.mark.asyncio
    async def test_p1_13_dispatch_http_limits_from_config(self, monkeypatch):
        from fusion_multi_node.config import ClusterConfig

        master = ClusterMaster()
        master._cluster_config = ClusterConfig.__new__(ClusterConfig)
        master._cluster_config._data = {
            "network": {"http_limits": {"max_connections": 8, "max_keepalive_connections": 2}}
        }
        master._cluster_config.config_path = ""
        client = await master._get_dispatch_http()
        assert not client.is_closed
        await client.aclose()

    # ── P1-11: dispatch hot-path persistence throttling — high-frequency assign does not write on every call ──

    @pytest.mark.asyncio
    async def test_p1_11_dispatch_persist_throttle(self, monkeypatch):
        from fusion_multi_node.master import cluster_master as _cm_mod
        from fusion_multi_node.utils import auth as _auth_mod

        monkeypatch.setattr(_cm_mod, "is_safe_peer_host", lambda host: True)
        monkeypatch.setattr(_auth_mod, "is_safe_peer_host", lambda host: True)

        master = ClusterMaster()
        master._dispatch_token = "tok"

        class _FastResp:
            status_code = 200
            text = "ok"

            def json(self):
                return {"status": "ok", "result": {"output": "ok"}}

        class _FastClient:
            is_closed = False

            async def post(self, url, json=None, headers=None, timeout=None):
                return _FastResp()

            async def aclose(self):
                pass

        master._dispatch_http = _FastClient()
        await master.register_node(self._online_node("n1", 30020))

        write_count = 0
        orig_write = master._write_task_store

        def counting_write(pending):
            nonlocal write_count
            write_count += 1
            orig_write(pending)

        master._write_task_store = counting_write
        await master.assign_task(self._task("t-a"))
        first_count = write_count
        assert first_count >= 1, "首次派发应即时落盘"
        await master.assign_task(self._task("t-b"))
        assert write_count == first_count, "节流窗内第二次派发不应即时写 (defer 给 persist_loop)"
        assert master._persist_dirty is True, "节流 defer 应设脏标"

    # ── P1-16: sync_kv_cache transient failure classification (metric recorded, never silent) ──

    @pytest.mark.asyncio
    async def test_p1_16_kv_sync_transient_metric(self, monkeypatch):
        from fusion_multi_node.master import cluster_master as _cm_mod
        from fusion_multi_node.utils import auth as _auth_mod

        monkeypatch.setattr(_cm_mod, "is_safe_peer_host", lambda host: True)
        monkeypatch.setattr(_auth_mod, "is_safe_peer_host", lambda host: True)

        master = ClusterMaster()
        master._dispatch_token = "tok"

        class _5xxResp:
            status_code = 503
            text = "overloaded"

            def json(self):
                return {}

        class _FailClient:
            is_closed = False

            async def post(self, url, json=None, headers=None, timeout=None, content=None):
                return _5xxResp()

            async def aclose(self):
                pass

        master._dispatch_http = _FailClient()
        await master.register_kv_cache(
            KVCacheEntry(
                cache_id="c-sync",
                model_name="llama-1b",
                node_id="src",
                created_at=time.time(),
                size_mb=0.1,
            )
        )
        for nid, port in (("src", 30030), ("tgt", 30031)):
            ni = NodeInfo(
                node_id=nid,
                hostname=nid,
                ip_address="127.0.0.1",
                port=port,
                status=NodeStatus.ONLINE,
                last_heartbeat=time.time(),
            )
            async with master._nodes_lock:
                master.nodes[nid] = ni
        from fusion_multi_node.observability.observability import ClusterObservability

        master._observability = ClusterObservability()
        ok = await master.sync_kv_cache("c-sync", "llama-1b", "src", 0.1, target_node_id="tgt")
        assert ok is False, "5xx 应返 False"
        found = any(m.metric_name == "kv_sync_transient_fail" for m in master._observability.metrics)
        assert found, "5xx 瞬时失败应记 kv_sync_transient_fail metric"

    @pytest.mark.asyncio
    async def test_p1_16_kv_sync_timeout_transient(self, monkeypatch):
        from fusion_multi_node.master import cluster_master as _cm_mod
        from fusion_multi_node.utils import auth as _auth_mod

        monkeypatch.setattr(_cm_mod, "is_safe_peer_host", lambda host: True)
        monkeypatch.setattr(_auth_mod, "is_safe_peer_host", lambda host: True)

        master = ClusterMaster()
        master._dispatch_token = "tok"
        import httpx

        class _TimeoutClient:
            is_closed = False

            async def post(self, url, json=None, headers=None, timeout=None, content=None):
                raise httpx.ConnectError("connection refused")

            async def aclose(self):
                pass

        master._dispatch_http = _TimeoutClient()
        await master.register_kv_cache(
            KVCacheEntry(
                cache_id="c-to",
                model_name="llama-1b",
                node_id="src",
                created_at=time.time(),
                size_mb=0.1,
            )
        )
        for nid, port in (("src", 30040), ("tgt", 30041)):
            ni = NodeInfo(
                node_id=nid,
                hostname=nid,
                ip_address="127.0.0.1",
                port=port,
                status=NodeStatus.ONLINE,
                last_heartbeat=time.time(),
            )
            async with master._nodes_lock:
                master.nodes[nid] = ni
        from fusion_multi_node.observability.observability import ClusterObservability

        master._observability = ClusterObservability()
        ok = await master.sync_kv_cache("c-to", "llama-1b", "src", 0.1, target_node_id="tgt")
        assert ok is False
        found = any(m.metric_name == "kv_sync_transient_fail" for m in master._observability.metrics)
        assert found, "连接拒 (瞬时) 应记 transient metric"


# P2-10 (audit §5.9): PARTIAL terminal-state crash recovery (env FUSION_PARTIAL_RECOVERY=1).
#
# PARTIAL = DATA parallelism with some nodes succeeded. Old behavior: PARTIAL was terminal and not persisted -> a crash
# lost the successful nodes' work.
# Fix: env on -> PARTIAL is persisted; _restore_tasks sets PENDING, excludes already-succeeded nodes, and keeps old
# outputs
# in _partial_prev_outputs; _dispatch_data merges outputs after the completion redispatch (merge, not overwrite).
# env off -> keeps the P3-29 old behavior (PARTIAL not stored, not redispatched).
#
class TestP2_10PartialRecovery:
    def _partial_dict(self, succeeded_nodes: list[str]) -> dict:
        return {
            "task_id": "t-partial",
            "name": "t-partial",
            "mode": "data",
            "model_name": "qwen-1b",
            "status": "partial",
            "assigned_nodes": ["n1", "n2"],
            "started_at": 99.0,
            "exclude_nodes": [],
            "params": {},
            "task_type": "inference",
            "priority": 1,
            "user": "",
            "timeout_seconds": 60,
            "created_at": 100.0,
            "result": {
                "outputs": [{"node_id": nid, "text": f"out-{nid}"} for nid in succeeded_nodes],
                "errors": ["n2: agent error"],
                "node_count": 2,
            },
        }

    def test_p2_10_partial_recovery_to_pending(self, monkeypatch):
        # env on -> PARTIAL becomes PENDING, the succeeded node (n1) joins exclude, and old outputs are stored in
        # _partial_prev_outputs.
        monkeypatch.setenv("FUSION_PARTIAL_RECOVERY", "1")
        master = ClusterMaster()
        t = master._task_from_dict(self._partial_dict(["n1"]))
        assert t.status == TaskStatus.PENDING, "PARTIAL 恢复应转 PENDING 重派"
        assert t.started_at == 0.0, "恢复清 started_at"
        assert t.assigned_nodes == [], "恢复清 assigned_nodes"
        assert "n1" in t.exclude_nodes, "已成功节点应并入 exclude (重派不回跑)"
        assert "n2" not in t.exclude_nodes, "失败节点不进 exclude (重派目标)"
        prev = getattr(t, "_partial_prev_outputs", None)
        assert prev is not None and len(prev) == 1 and prev[0]["node_id"] == "n1"

    def test_p2_10_partial_no_recovery_env_off(self, monkeypatch):
        # env off -> keeps the P3-29 old behavior: PARTIAL stays terminal, no PENDING conversion, exclude untouched.
        monkeypatch.delenv("FUSION_PARTIAL_RECOVERY", raising=False)
        master = ClusterMaster()
        t = master._task_from_dict(self._partial_dict(["n1"]))
        assert t.status == TaskStatus.PARTIAL, "env 关 PARTIAL 保持终态不重派"
        assert t.assigned_nodes == ["n1", "n2"], "终态保留 assigned_nodes"
        assert not hasattr(t, "_partial_prev_outputs") or not getattr(t, "_partial_prev_outputs", None)

    def test_p2_10_partial_persisted_when_env_on(self, monkeypatch):
        # env on -> PARTIAL enters the _persist_tasks_locked snapshot (persistable).
        monkeypatch.setenv("FUSION_PARTIAL_RECOVERY", "1")
        master = ClusterMaster()
        task = ClusterTask(task_id="t-p", name="t-p", mode=ParallelMode.DATA, model_name="m")
        task.status = TaskStatus.PARTIAL
        task.result = {"outputs": [{"node_id": "n1"}], "errors": ["n2: err"], "node_count": 2}
        master.tasks[task.task_id] = task
        snap = master._persist_tasks_locked()
        ids = [d["task_id"] for d in snap]
        assert "t-p" in ids, "env 开 PARTIAL 应入快照可落盘"

    def test_p2_10_partial_not_persisted_when_env_off(self, monkeypatch):
        # env off -> PARTIAL is left out of the snapshot (old behavior; terminal states are not stored).
        monkeypatch.delenv("FUSION_PARTIAL_RECOVERY", raising=False)
        master = ClusterMaster()
        task = ClusterTask(task_id="t-p2", name="t-p2", mode=ParallelMode.DATA, model_name="m")
        task.status = TaskStatus.PARTIAL
        master.tasks[task.task_id] = task
        snap = master._persist_tasks_locked()
        assert all(d["task_id"] != "t-p2" for d in snap), "env 关 PARTIAL 不应入快照"

    @pytest.mark.asyncio
    async def test_p2_10_dispatch_data_merges_prev_outputs(self, monkeypatch):
        # _dispatch_data completion redispatch: task carries _partial_prev_outputs (n1 succeeded previously) and n2
        # succeeds this round
        # -> result.outputs contains n1 (old) + n2 (new) merged, not a single n2 overwrite.
        # Mock _dispatch_to_node directly to return a success dict, bypassing SSRF/HTTP (focus on merge logic).
        monkeypatch.setenv("FUSION_PARTIAL_RECOVERY", "1")
        master = ClusterMaster()
        task = ClusterTask(
            task_id="t-merge",
            name="t-merge",
            mode=ParallelMode.DATA,
            model_name="qwen-1b",
            task_type="inference",
            params={"prompt": "hi", "messages": [], "max_tokens": 8},
        )
        task.assigned_nodes = ["n2"]  # Only incomplete nodes (n1 already excluded)
        task.status = TaskStatus.RUNNING  # _finalize_task only finalizes RUNNING tasks
        task._partial_prev_outputs = [{"node_id": "n1", "text": "out-n1"}]  # Succeeded last round
        master.tasks[task.task_id] = task

        async def _fake_dispatch_to_node(client, t, nid, nodes_snap, token, pipeline_step_params=None):
            return {"node_id": "n2", "text": "out-n2"}

        master._dispatch_to_node = _fake_dispatch_to_node
        await master._dispatch_data(task, ["n2"], master.nodes, "tok")
        # Completion succeeds -> COMPLETED; outputs contain n1 (old, merged) + n2 (this round)
        assert task.status == TaskStatus.COMPLETED, "补全全成功应 COMPLETED"
        outputs = task.result.get("outputs", [])
        node_ids = {o.get("node_id") for o in outputs}
        assert node_ids == {"n1", "n2"}, f"应合并旧+新 outputs, 实际 {node_ids}"


# P2-11 (audit §6.7): PIPELINE per-stage checkpointing (env FUSION_PIPELINE_CHECKPOINT=1).
#
# Each stage's hidden_states go to task.params["_pipeline_ckpt"]; after a retryable=True stage failure redispatch,
# execution resumes from the last completed stage (skipping succeeded stages), avoiding re-running expensive layer
# forwards. Semantics unchanged: any stage failure still fails the whole task.
#
class TestP2_11PipelineCheckpoint:
    def _pipeline_task(self, n_steps: int = 3, ckpt: dict | None = None) -> ClusterTask:
        task = ClusterTask(
            task_id="t-pipe",
            name="t-pipe",
            mode=ParallelMode.PIPELINE,
            model_name="big-model",
            task_type="inference",
            params={"model_id": "big-model", "input_ids": [1, 2, 3]},
        )
        task.model_shards = [{"shard_index": i, "layer_range": [i * 4, i * 4 + 4]} for i in range(n_steps)]
        if ckpt is not None:
            task.params["_pipeline_ckpt"] = ckpt
        return task

    async def _run_pipeline(self, master, task, dispatch_results: dict) -> None:
        # dispatch_results: node_id -> returned dict (or Exception). Called in node order.
        node_ids = task.assigned_nodes or [f"n{i}" for i in range(len(task.model_shards))]
        task.assigned_nodes = node_ids
        task.status = TaskStatus.RUNNING
        master.tasks[task.task_id] = task
        call_log: list[str] = []

        async def _fake_dispatch(client, t, nid, nodes_snap, token, pipeline_step_params=None):
            call_log.append(nid)
            res = dispatch_results[nid]
            if isinstance(res, Exception):
                raise res
            return res

        master._dispatch_to_node = _fake_dispatch
        await master._dispatch_pipeline(task, node_ids, master.nodes, "tok")
        return call_log

    @pytest.mark.asyncio
    async def test_p2_11_checkpoint_resumes_from_ckpt(self, monkeypatch):
        # env on + task with checkpoint (stage 0 done, hidden_states=hs0) -> resume from stage 1, skipping n0.
        # n1/n2 succeed -> COMPLETED, n0 never invoked.
        monkeypatch.setenv("FUSION_PIPELINE_CHECKPOINT", "1")
        master = ClusterMaster()
        task = self._pipeline_task(
            n_steps=3,
            ckpt={
                "step": 0,
                "hidden_states": "hs0",
                "steps": [{"node_id": "n0", "shard_id": "s0"}],
            },
        )
        results = {
            "n1": {"hidden_states": "hs1", "shard_id": "s1", "shape": [2, 8], "dtype": "float32"},
            "n2": {"hidden_states": "hs2", "shard_id": "s2", "shape": [2, 8], "dtype": "float32"},
        }
        call_log = await self._run_pipeline(master, task, results)
        assert "n0" not in call_log, "ckpt 段 0 已完成, 重派应跳过 n0"
        assert call_log == ["n1", "n2"], f"应从段 1 续跑, 实际 {call_log}"
        assert task.status == TaskStatus.COMPLETED
        assert "_pipeline_ckpt" not in task.params, "全成功应清检查点"

    @pytest.mark.asyncio
    async def test_p2_11_no_ckpt_runs_from_start(self, monkeypatch):
        # env on + no checkpoint -> runs all 3 stages from stage 0.
        monkeypatch.setenv("FUSION_PIPELINE_CHECKPOINT", "1")
        master = ClusterMaster()
        task = self._pipeline_task(n_steps=3)
        results = {
            "n0": {"hidden_states": "hs0", "shard_id": "s0"},
            "n1": {"hidden_states": "hs1", "shard_id": "s1"},
            "n2": {"hidden_states": "hs2", "shard_id": "s2"},
        }
        call_log = await self._run_pipeline(master, task, results)
        assert call_log == ["n0", "n1", "n2"], f"无 ckpt 应从头跑, 实际 {call_log}"
        assert task.status == TaskStatus.COMPLETED

    @pytest.mark.asyncio
    async def test_p2_11_env_off_no_checkpoint(self, monkeypatch):
        # env off -> even with _pipeline_ckpt in task.params it does not resume; runs from scratch (old behavior).
        monkeypatch.delenv("FUSION_PIPELINE_CHECKPOINT", raising=False)
        master = ClusterMaster()
        task = self._pipeline_task(n_steps=2, ckpt={"step": 0, "hidden_states": "hs0", "steps": []})
        results = {
            "n0": {"hidden_states": "hs0", "shard_id": "s0"},
            "n1": {"hidden_states": "hs1", "shard_id": "s1"},
        }
        call_log = await self._run_pipeline(master, task, results)
        assert call_log == ["n0", "n1"], "env 关应从头跑 (忽略 ckpt)"
        assert task.status == TaskStatus.COMPLETED

    @pytest.mark.asyncio
    async def test_p2_11_checkpoint_written_per_step(self, monkeypatch):
        # env on + full successful run from scratch -> each completed stage should write a checkpoint (cleared after
        # the last stage).
        # Verify: ckpt.step increments during the run; cleared after full success.
        monkeypatch.setenv("FUSION_PIPELINE_CHECKPOINT", "1")
        master = ClusterMaster()
        task = self._pipeline_task(n_steps=3)
        captured_ckpts: list[int | None] = []

        async def _fake_dispatch(client, t, nid, nodes_snap, token, pipeline_step_params=None):
            res = {"hidden_states": f"hs-{nid}", "shard_id": f"s-{nid}"}
            return res

        async def _spy_finalize(task_, success, error, result=None, retryable=False, partial=False):
            # Capture the checkpoint state at _finalize_task call time
            captured_ckpts.append(task_.params.get("_pipeline_ckpt", {}).get("step") if success else None)

        task.assigned_nodes = ["n0", "n1", "n2"]
        task.status = TaskStatus.RUNNING
        master.tasks[task.task_id] = task
        master._dispatch_to_node = _fake_dispatch
        master._finalize_task = _spy_finalize
        await master._dispatch_pipeline(task, ["n0", "n1", "n2"], master.nodes, "tok")
        # After the last stage _dispatch_pipeline clears the checkpoint before calling _finalize_task -> the captured
        # step should be None (already cleared).
        assert captured_ckpts == [None], f"全成功后 ckpt 应已清, 实际 {captured_ckpts}"
        assert "_pipeline_ckpt" not in task.params


# Audit 0826 Batch3 P2-5 — proactive health probing of expired bans (cluster_master.py).
#
# Old behavior: an expired ban was cleared lazily only when the next select_nodes called _is_node_banned,
# so a persistently banned bad node missed its recovery window. Fix: _health_check_loop calls _probe_banned_nodes
# to GET /api/health on nodes with expired bans; OK lifts the ban, failure keeps it.
#
class TestP2_5BanExpiryProactiveProbe:
    def _online_node(self, node_id: str = "n1", port: int = 30050) -> NodeInfo:
        return NodeInfo(
            node_id=node_id,
            hostname=node_id,
            ip_address="127.0.0.1",
            port=port,
            status=NodeStatus.ONLINE,
            available_memory_gb=48.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
            max_tasks=4,
        )

    def _ban_node(self, master: ClusterMaster, node_id: str, expired: bool) -> None:
        # Populate _banned_nodes directly: expired=True uses a past timestamp (expired), False a future one (not yet
        # expired).
        unban_at = time.time() - 10 if expired else time.time() + 300
        master._banned_nodes[node_id] = unban_at

    @pytest.mark.asyncio
    async def test_p2_5_probe_ok_unbans(self, monkeypatch):
        from fusion_multi_node.master import cluster_master as _cm_mod
        from fusion_multi_node.utils import auth as _auth_mod

        master = ClusterMaster()
        master._dispatch_token = "tok"
        monkeypatch.setattr(_cm_mod, "is_safe_peer_host", lambda host: True)
        monkeypatch.setattr(_auth_mod, "is_safe_peer_host", lambda host: True)
        node = self._online_node("n1", 30050)
        async with master._nodes_lock:
            master.nodes["n1"] = node
        self._ban_node(master, "n1", expired=True)

        class _OKResp:
            status_code = 200
            text = "ok"

        class _HealthClient:
            is_closed = False

            async def get(self, url, headers=None, timeout=None):
                return _OKResp()

            async def aclose(self):
                pass

        master._dispatch_http = _HealthClient()
        await master._probe_banned_nodes()
        assert "n1" not in master._banned_nodes, "探测 OK 应解封"
        assert not master._fault_counts.get("n1"), "解封应清故障计数"

    @pytest.mark.asyncio
    async def test_p2_5_probe_fail_rebans(self, monkeypatch):
        from fusion_multi_node.master import cluster_master as _cm_mod
        from fusion_multi_node.utils import auth as _auth_mod

        master = ClusterMaster()
        master._dispatch_token = "tok"
        monkeypatch.setattr(_cm_mod, "is_safe_peer_host", lambda host: True)
        monkeypatch.setattr(_auth_mod, "is_safe_peer_host", lambda host: True)
        node = self._online_node("n1", 30051)
        async with master._nodes_lock:
            master.nodes["n1"] = node
        self._ban_node(master, "n1", expired=True)

        class _FailClient:
            is_closed = False

            async def get(self, url, headers=None, timeout=None):
                raise ConnectionError("节点不可达")

            async def aclose(self):
                pass

        master._dispatch_http = _FailClient()
        await master._probe_banned_nodes()
        assert "n1" in master._banned_nodes, "探测失败应续 ban"
        assert master._banned_nodes["n1"] > time.time(), "续 ban 应设未来时刻"

    @pytest.mark.asyncio
    async def test_p2_5_not_expired_skip_probe(self, monkeypatch):
        # Nodes with unexpired bans must not be probed (client.get must not be called).
        master = ClusterMaster()
        master._dispatch_token = "tok"
        node = self._online_node("n1", 30052)
        async with master._nodes_lock:
            master.nodes["n1"] = node
        self._ban_node(master, "n1", expired=False)

        calls = []

        class _SpyClient:
            is_closed = False

            async def get(self, url, headers=None, timeout=None):
                calls.append(url)
                raise ConnectionError("不应被调")

            async def aclose(self):
                pass

        master._dispatch_http = _SpyClient()
        await master._probe_banned_nodes()
        assert not calls, "未到期 ban 节点不应探测"
        assert "n1" in master._banned_nodes, "未到期应保持 ban"

    @pytest.mark.asyncio
    async def test_p2_5_no_nodeinfo_lazy_clears(self, monkeypatch):
        # Ban entries without NodeInfo (external bans / cleaned-up nodes) — entry is cleared lazily, no probing.
        master = ClusterMaster()
        master._dispatch_token = "tok"
        master._banned_nodes["ghost"] = time.time() - 10

        class _NoCallClient:
            is_closed = False

            async def get(self, url, headers=None, timeout=None):
                raise AssertionError("无 NodeInfo 不应探测")

            async def aclose(self):
                pass

        master._dispatch_http = _NoCallClient()
        await master._probe_banned_nodes()
        assert "ghost" not in master._banned_nodes, "无 NodeInfo 到期 ban 应惰性清"

    @pytest.mark.asyncio
    async def test_p2_5_probe_http_500_rebans(self, monkeypatch):
        from fusion_multi_node.master import cluster_master as _cm_mod
        from fusion_multi_node.utils import auth as _auth_mod

        master = ClusterMaster()
        master._dispatch_token = "tok"
        monkeypatch.setattr(_cm_mod, "is_safe_peer_host", lambda host: True)
        monkeypatch.setattr(_auth_mod, "is_safe_peer_host", lambda host: True)
        node = self._online_node("n1", 30053)
        async with master._nodes_lock:
            master.nodes["n1"] = node
        self._ban_node(master, "n1", expired=True)

        class _500Resp:
            status_code = 500
            text = "err"

        class _500Client:
            is_closed = False

            async def get(self, url, headers=None, timeout=None):
                return _500Resp()

            async def aclose(self):
                pass

        master._dispatch_http = _500Client()
        await master._probe_banned_nodes()
        assert "n1" in master._banned_nodes, "HTTP 500 探测失败应续 ban"


class TestDrainStatePersistence:
    @pytest.mark.asyncio
    async def test_drain_intent_survives_master_restart(self):
        m1 = ClusterMaster()
        await m1.register_node(NodeInfo(node_id="n1", hostname="h1", ip_address="10.0.0.1", port=11458))
        assert await m1.set_node_draining("n1", True) is True
        m2 = ClusterMaster()
        assert m2._drain_state.get("n1") is True
        await m2.register_node(NodeInfo(node_id="n1", hostname="h1", ip_address="10.0.0.1", port=11458))
        assert m2.nodes["n1"].draining is True

    @pytest.mark.asyncio
    async def test_undrain_clears_persisted_state(self):
        m1 = ClusterMaster()
        await m1.register_node(NodeInfo(node_id="n1", hostname="h1", ip_address="10.0.0.1", port=11458))
        assert await m1.set_node_draining("n1", True) is True
        assert await m1.set_node_draining("n1", False) is True
        m2 = ClusterMaster()
        assert "n1" not in m2._drain_state
        await m2.register_node(NodeInfo(node_id="n1", hostname="h1", ip_address="10.0.0.1", port=11458))
        assert m2.nodes["n1"].draining is False

    def test_corrupt_drain_state_file_starts_empty(self):
        from fusion_multi_node.master.cluster_master import Path as _P

        p = _P.home() / ".fusion" / "multi-node" / "drain_state.json"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("not json")
        m = ClusterMaster()
        assert m._drain_state == {}


class TestIdempotencyPersistence:
    @pytest.mark.asyncio
    async def test_idempotency_keys_restored_from_task_store(self):
        m1 = ClusterMaster()
        await m1.register_idempotency("key-1", "task-1")
        snap = m1._persist_tasks_locked()
        m1._write_task_store(snap)
        m2 = ClusterMaster()
        await m2._restore_tasks()
        assert await m2.try_idempotency("key-1") == "task-1"

    @pytest.mark.asyncio
    async def test_expired_idempotency_keys_not_restored(self):
        m1 = ClusterMaster()
        await m1.register_idempotency("key-1", "task-1")
        m1._idempotency_keys["key-1"] = ("task-1", time.time() - 10)
        snap = m1._persist_tasks_locked()
        m1._write_task_store(snap)
        m2 = ClusterMaster()
        await m2._restore_tasks()
        assert await m2.try_idempotency("key-1") is None


# ── #168: user cancel is not a node fault; latched FAULT recovers on fresh heartbeat/re-register ──


class TestCancelNotFault:
    def _online_node(self, node_id: str = "n1", port: int = 30091) -> NodeInfo:
        return NodeInfo(
            node_id=node_id,
            hostname=node_id,
            ip_address="10.0.0.1",
            port=port,
            status=NodeStatus.ONLINE,
            available_memory_gb=48.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
            max_tasks=4,
        )

    def _task(self, task_id: str = "t-cancel") -> ClusterTask:
        return ClusterTask(
            task_id=task_id,
            name=task_id,
            mode=ParallelMode.DATA,
            model_name="qwen-1b",
            task_type="inference",
            params={"prompt": "hi", "messages": [], "max_tokens": 8},
        )

    @pytest.mark.asyncio
    async def test_cancelled_dispatch_result_no_fault(self, monkeypatch):
        master = ClusterMaster()
        fault_calls = []

        async def _fake_dispatch(client, task, nid, nodes, tok):
            return {"error": "cancelled", "cancelled": True}

        monkeypatch.setattr(master, "_dispatch_to_node", _fake_dispatch)

        async def _spy_fault(node_id, fault_type="", message=""):
            fault_calls.append((node_id, fault_type))

        monkeypatch.setattr(master, "report_fault", _spy_fault)
        task = self._task()
        task.assigned_nodes = ["n1"]
        task.status = TaskStatus.CANCELLED
        master.tasks[task.task_id] = task
        await master._dispatch_data(task, ["n1"], {"n1": self._online_node()}, "tok")
        assert not fault_calls, "#168 cancelled 结果不应 report_fault"
        assert "n1" not in master._banned_nodes, "#168 cancelled 不应 ban 节点"
        assert task.status == TaskStatus.CANCELLED, "#168 cancelled 不应覆盖 CANCELLED 终态"

    @pytest.mark.asyncio
    async def test_cancelled_pipeline_step_no_fault(self, monkeypatch):
        master = ClusterMaster()
        fault_calls = []

        async def _fake_dispatch(client, task, nid, nodes, tok, pipeline_step_params=None):
            return {"error": "cancelled", "cancelled": True}

        monkeypatch.setattr(master, "_dispatch_to_node", _fake_dispatch)

        async def _spy_fault(node_id, fault_type="", message=""):
            fault_calls.append((node_id, fault_type))

        monkeypatch.setattr(master, "report_fault", _spy_fault)
        task = self._task("t-cancel-pipe")
        task.status = TaskStatus.CANCELLED
        master.tasks[task.task_id] = task
        await master._dispatch_pipeline(task, ["n1"], {"n1": self._online_node()}, "tok")
        assert not fault_calls, "#168 流水线段 cancelled 不应 report_fault"
        assert task.status == TaskStatus.CANCELLED, "#168 流水线 cancelled 不应覆盖终态"

    @pytest.mark.asyncio
    async def test_fault_recovers_on_fresh_heartbeat(self):
        master = ClusterMaster()
        node = self._online_node("n1")
        node.status = NodeStatus.FAULT
        master.nodes["n1"] = node
        await master._refresh_node_statuses()
        assert node.status == NodeStatus.ONLINE, "#168 FAULT + 心跳新鲜应恢复 ONLINE"

    @pytest.mark.asyncio
    async def test_fault_survives_stale_heartbeat(self):
        master = ClusterMaster()
        node = self._online_node("n1")
        node.status = NodeStatus.FAULT
        node.last_heartbeat = time.time() - 999
        master.nodes["n1"] = node
        await master._refresh_node_statuses()
        assert node.status == NodeStatus.OFFLINE, "#168 FAULT + 心跳过期应转 OFFLINE"

    @pytest.mark.asyncio
    async def test_reregister_resets_fault(self):
        master = ClusterMaster()
        node = self._online_node("n1")
        node.status = NodeStatus.FAULT
        master.nodes["n1"] = node
        fresh = self._online_node("n1")
        ok = await master.register_node(fresh)
        assert ok is True
        assert master.nodes["n1"].status == NodeStatus.ONLINE, "#168 再注册应重置 FAULT → ONLINE"


# ── #171: bounded retry exclude — one transient failure must not starve a multi-node task ──


class TestBoundedRetryExclude:
    def _online_node(self, node_id: str, port: int) -> NodeInfo:
        return NodeInfo(
            node_id=node_id,
            hostname=node_id,
            ip_address="10.0.0.1",
            port=port,
            status=NodeStatus.ONLINE,
            available_memory_gb=48.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
            max_tasks=4,
        )

    def _task(self, task_id: str, mode=ParallelMode.DATA) -> ClusterTask:
        return ClusterTask(
            task_id=task_id,
            name=task_id,
            mode=mode,
            model_name="qwen-1b",
            task_type="inference",
            params={"prompt": "hi", "messages": [], "max_tokens": 8},
        )

    @pytest.mark.asyncio
    async def test_pipeline_429_retry_keeps_full_node_set(self, monkeypatch):
        master = ClusterMaster()

        async def _fake_dispatch(client, task, nid, nodes, tok, pipeline_step_params=None):
            return {"error": "rate limited", "rate_limited": True}

        monkeypatch.setattr(master, "_dispatch_to_node", _fake_dispatch)
        task = self._task("t-pp-429", ParallelMode.PIPELINE)
        task.model_shards = [{}, {}]
        task.assigned_nodes = ["n1", "n2"]
        task.status = TaskStatus.RUNNING
        master.tasks[task.task_id] = task
        _snap = {"n1": self._online_node("n1", 1), "n2": self._online_node("n2", 2)}
        await master._dispatch_pipeline(task, ["n1", "n2"], _snap, "tok")
        assert task.retry_exclude_nodes == [], "#171 pipeline 429 重试不得排除任何节点 (2 节点集群会永久无候选)"
        assert task.status == TaskStatus.PENDING, "429 可重试 → PENDING"

    @pytest.mark.asyncio
    async def test_data_429_only_retry_excludes_nothing(self, monkeypatch):
        master = ClusterMaster()

        async def _fake_dispatch(client, task, nid, nodes, tok):
            return {"error": "rate limited", "rate_limited": True}

        monkeypatch.setattr(master, "_dispatch_to_node", _fake_dispatch)
        task = self._task("t-data-429")
        task.assigned_nodes = ["n1", "n2"]
        task.status = TaskStatus.RUNNING
        master.tasks[task.task_id] = task
        _snap = {"n1": self._online_node("n1", 1), "n2": self._online_node("n2", 2)}
        await master._dispatch_data(task, ["n1", "n2"], _snap, "tok")
        assert task.retry_exclude_nodes == [], "#171 rate_limited 节点健康, 重试不排除"

    @pytest.mark.asyncio
    async def test_data_exception_retry_excludes_failed_only(self, monkeypatch):
        master = ClusterMaster()

        async def _fake_dispatch(client, task, nid, nodes, tok):
            if nid == "n1":
                raise ConnectionError("boom")
            return {"error": "rate limited", "rate_limited": True}

        monkeypatch.setattr(master, "_dispatch_to_node", _fake_dispatch)
        task = self._task("t-data-exc")
        task.assigned_nodes = ["n1", "n2"]
        task.status = TaskStatus.RUNNING
        master.tasks[task.task_id] = task
        _snap = {"n1": self._online_node("n1", 1), "n2": self._online_node("n2", 2)}
        await master._dispatch_data(task, ["n1", "n2"], _snap, "tok")
        assert task.retry_exclude_nodes == ["n1"], "#171 只排除真正失败的节点 (传输异常), 429 节点不排"

    @pytest.mark.asyncio
    async def test_retry_exclude_bounded_to_last_attempt(self):
        master = ClusterMaster()
        master._max_retry_attempts = 5
        task = self._task("t-bound")
        task.assigned_nodes = ["n1"]
        master._enqueue_retry(task)
        assert task.retry_exclude_nodes == ["n1"]
        task2 = task
        task2.assigned_nodes = ["n2"]
        master._enqueue_retry(task2)
        assert task2.retry_exclude_nodes == ["n2"], "#171 retry exclude 只保留最近一轮失败, 不累积"

    @pytest.mark.asyncio
    async def test_user_exclude_untouched_by_retry(self):
        master = ClusterMaster()
        task = self._task("t-user-exc")
        task.exclude_nodes = ["operator-banned"]
        task.assigned_nodes = ["n1"]
        master._enqueue_retry(task)
        assert task.exclude_nodes == ["operator-banned"], "#171 用户/运维排除不被重试逻辑改动"

    @pytest.mark.asyncio
    async def test_offline_migration_excludes_only_offline_nodes(self):
        master = ClusterMaster()
        n1 = self._online_node("n1", 1)
        n1.last_heartbeat = time.time() - 999
        master.nodes["n1"] = n1
        master.nodes["n2"] = self._online_node("n2", 2)
        task = self._task("t-off")
        task.assigned_nodes = ["n1", "n2"]
        task.status = TaskStatus.RUNNING
        master.tasks[task.task_id] = task
        await master._refresh_node_statuses()
        assert task.retry_exclude_nodes == ["n1"], "#171 离线迁移只排除离线节点, 健康节点不排"

    def test_retry_exclude_not_persisted(self):
        master = ClusterMaster()
        task = self._task("t-persist")
        task.retry_exclude_nodes = ["n1"]
        task._last_failed_nodes = ["n1"]
        d = master._task_to_dict(task)
        assert "retry_exclude_nodes" not in d, "#171 retry exclude 不落盘 (恢复任务必须可派发)"
        assert "_last_failed_nodes" not in d, "#171 瞬态失败集不落盘"


# ── #171 round 2: retry exclude is single-use — consumed on every selection attempt ──


class TestRetryExcludeSingleUse:
    def _online_node(self, node_id: str, port: int) -> NodeInfo:
        return NodeInfo(
            node_id=node_id,
            hostname=node_id,
            ip_address="10.0.0.1",
            port=port,
            status=NodeStatus.ONLINE,
            available_memory_gb=48.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
            max_tasks=4,
        )

    def _task(self, task_id: str, mode=ParallelMode.DATA) -> ClusterTask:
        return ClusterTask(
            task_id=task_id,
            name=task_id,
            mode=mode,
            model_name="qwen-1b",
            task_type="inference",
            params={"prompt": "hi", "messages": [], "max_tokens": 8},
        )

    @pytest.mark.asyncio
    async def test_stale_exclude_does_not_block_recovered_drain(self):
        master = ClusterMaster()
        master.nodes["n1"] = self._online_node("n1", 1)
        master.nodes["n2"] = self._online_node("n2", 2)
        task = self._task("t-recover")
        task.status = TaskStatus.PENDING
        task.assigned_nodes = ["n1", "n2"]
        # both nodes were excluded at the failed attempt (e.g. both agents down), both recovered since
        task.retry_exclude_nodes = ["n1", "n2"]
        ok = await master.assign_task(task)
        assert ok is True
        assert task.retry_exclude_nodes == [], "#171 retry exclude 单次使用: 第一次选择即消费"
        # second drain (the retry-loop cadence) no longer sees the stale exclusion and dispatches
        ok2 = await master.assign_task(task)
        assert ok2 is True, "#171 消费后的下一轮 drain 不得再被卡死 (修前永久 PENDING)"
        assert task.status == TaskStatus.RUNNING, f"应重新派发 RUNNING: {task.status}"

    @pytest.mark.asyncio
    async def test_zero_candidate_requeue_consumes_exclude(self):
        master = ClusterMaster()
        task = self._task("t-consume")
        task.status = TaskStatus.PENDING
        task.assigned_nodes = ["n1", "n2"]
        task.retry_exclude_nodes = ["n1", "n2"]
        ok = await master.assign_task(task)
        assert ok is True, "无候选 → 入 P1-H 队列等待 (返回 True)"
        assert task.retry_exclude_nodes == [], "#171 零候选 requeue 也要消费 retry exclude (节点恢复后可派发)"
        assert task.status == TaskStatus.PENDING


class TestPendingQueueRedrive:
    # #176: a task requeued by the retry-exclusion select-fail path had no redrive trigger once
    # nodes recovered — health loop now drains the queue when non-empty + a node is online, and
    # the dispatch-backfill completion path (_finalize_task) drains too.

    def _online_node(self, node_id: str, port: int) -> NodeInfo:
        return NodeInfo(
            node_id=node_id,
            hostname=node_id,
            ip_address="10.0.0.1",
            port=port,
            status=NodeStatus.ONLINE,
            available_memory_gb=48.0,
            total_memory_gb=64.0,
            last_heartbeat=time.time(),
            max_tasks=4,
        )

    def _task(self, task_id: str, mode=ParallelMode.DATA) -> ClusterTask:
        return ClusterTask(
            task_id=task_id,
            name=task_id,
            mode=mode,
            model_name="qwen-1b",
            task_type="inference",
            params={"prompt": "hi", "messages": [], "max_tokens": 8},
        )

    @pytest.mark.asyncio
    async def test_redrive_dispatches_when_node_online(self):
        master = ClusterMaster()
        master.nodes["n1"] = self._online_node("n1", 1)
        task = self._task("t-redrive")
        task.status = TaskStatus.PENDING
        master._enqueue_pending(task)
        assert len(master._pending_queue) == 1
        await master._redrive_pending_if_online()
        assert task.status == TaskStatus.RUNNING, f"#176 在线节点 + 队列非空应重驱派发: {task.status}"
        assert master._pending_queue == []

    @pytest.mark.asyncio
    async def test_redrive_noop_when_no_node_online(self):
        master = ClusterMaster()
        task = self._task("t-wait")
        task.status = TaskStatus.PENDING
        master._enqueue_pending(task)
        await master._redrive_pending_if_online()
        assert task.status == TaskStatus.PENDING, "#176 无在线节点不得派发"
        assert len(master._pending_queue) == 1, "无在线节点任务留在队列等自愈"

    @pytest.mark.asyncio
    async def test_redrive_noop_when_queue_empty(self):
        master = ClusterMaster()
        master.nodes["n1"] = self._online_node("n1", 1)
        await master._redrive_pending_if_online()
        assert master._pending_queue == []

    @pytest.mark.asyncio
    async def test_finalize_drains_pending_queue(self):
        master = ClusterMaster()
        master.nodes["n1"] = self._online_node("n1", 1)
        running = self._task("t-running")
        running.status = TaskStatus.RUNNING
        running.assigned_nodes = ["n1"]
        master.nodes["n1"].active_tasks = 1
        master.tasks[running.task_id] = running
        queued = self._task("t-queued")
        queued.status = TaskStatus.PENDING
        master._enqueue_pending(queued)
        # dispatch-backfill completion frees quota — the drain must fire here too (previously missing)
        await master._finalize_task(running, success=True, error="")
        assert running.status == TaskStatus.COMPLETED
        assert queued.status == TaskStatus.RUNNING, "#176 回填完成路径应触发队列排空"
        assert master._pending_queue == []
