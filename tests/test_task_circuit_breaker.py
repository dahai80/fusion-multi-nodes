# S1 task-level circuit breaker tests — repeated dispatch failures accumulate faults; at threshold auto-ban;
# select_nodes skips banned nodes.

from __future__ import annotations

import pytest

from fusion_multi_node.master.cluster_master import (
    ClusterMaster,
    ClusterTask,
    NodeInfo,
    NodeStatus,
    ParallelMode,
    TaskStatus,
)


def _node(node_id: str = "n1", **kw) -> NodeInfo:
    base = {
        "node_id": node_id,
        "hostname": f"mac-{node_id}",
        "ip_address": "10.0.0.1",
        "port": 11458,
        "total_memory_gb": 64.0,
        "available_memory_gb": 48.0,
        "cpu_cores": 12,
        "gpu_cores": 30,
    }
    base.update(kw)
    return NodeInfo(**base)


def _task(node_id: str = "n1", task_id: str = "t1") -> ClusterTask:
    return ClusterTask(
        task_id=task_id,
        name="probe",
        mode=ParallelMode.DATA,
        model_name="test-model",
        assigned_nodes=[node_id],
        task_type="inference",
        params={"prompt": "hi", "max_tokens": 4},
    )


# plant the task into master.tasks as RUNNING directly — _finalize_task only finalizes RUNNING tasks.
def _plant(master: ClusterMaster, task: ClusterTask) -> ClusterTask:
    task.status = TaskStatus.RUNNING
    master.tasks[task.task_id] = task
    return task


# fake httpx response — a non-200 triggers the dispatch-failure path.
class _Resp:
    def __init__(self, status_code: int, payload: dict):
        self.status_code = status_code
        self._payload = payload
        self.text = str(payload)

    def json(self) -> dict:
        return self._payload


# fake AsyncClient always returning 503 — _dispatch_to_node should report a fault and raise.
class _FailClient:
    is_closed = False

    async def post(self, url, json=None, headers=None, timeout=None):
        return _Resp(503, {"status": "error", "detail": "agent down"})


class _OkClient:
    is_closed = False

    async def post(self, url, json=None, headers=None, timeout=None):
        return _Resp(200, {"status": "ok", "result": {"output": "ok"}})


# C9: agent internal error — 200+ok but result carries an error key (OOM / bad model).
#
# _dispatch_to_node does not raise (status ok); _dispatch_data classifies logic_fail
# → report_fault("agent_internal_error") + non-retryable (FAILED, not PENDING).
#
class _ErrClient:
    is_closed = False

    async def post(self, url, json=None, headers=None, timeout=None):
        return _Resp(200, {"status": "ok", "result": {"error": "OOM: 内存不足"}})


# S1 gap1: _dispatch_to_node failure → report_fault(node_id) accumulates.
class TestDispatchFaultReports:
    @pytest.mark.asyncio
    async def test_dispatch_failure_reports_fault(self):
        master = ClusterMaster()
        await master.register_node(_node("n1"))
        master._dispatch_token = "test-token"
        master._dispatch_http = _FailClient()
        task = _plant(master, _task("n1"))

        await master._dispatch_task(task)

        # C8: transient transport failure (503) is retryable → enters the retry queue as PENDING (not directly FAILED)
        assert task.status == TaskStatus.PENDING
        assert task in master._pending_retry, "瞬时派发失败应入重试队列"
        # a single dispatch failure = 1 fault (below threshold 3, registration still allowed)
        assert not master.is_node_banned("n1")
        assert master._fault_counts["n1"], "派发失败应累计故障计数"

    @pytest.mark.asyncio
    async def test_repeated_dispatch_failure_bans_node(self):
        master = ClusterMaster()
        await master.register_node(_node("n1"))
        master._dispatch_token = "test-token"
        master._dispatch_http = _FailClient()
        threshold = master._FAULT_THRESHOLD

        # dispatch threshold times consecutively, reporting one fault per failure
        for i in range(threshold):
            t = _plant(master, _task("n1", task_id=f"t{i}"))
            await master._dispatch_task(t)

        assert master.is_node_banned("n1"), "派发失败达阈值应自动 ban"

    @pytest.mark.asyncio
    async def test_ok_dispatch_no_fault(self):
        master = ClusterMaster()
        await master.register_node(_node("n1"))
        master._dispatch_token = "test-token"
        master._dispatch_http = _OkClient()

        await master._dispatch_task(_plant(master, _task("n1")))

        assert task_status_ok(master, "t1")
        assert not master._fault_counts.get("n1"), "成功派发不应累计故障"


# P0-2: agent dedup interception — 200+ok, result carries dedup_blocked=True (master redispatches the same task_id).
class _DedupClient:
    is_closed = False

    async def post(self, url, json=None, headers=None, timeout=None):
        return _Resp(200, {"status": "ok", "result": {"dedup_blocked": True, "error": "重复派发, 任务已在运行"}})


# P0-2: agent sandbox rejection — 200+ok, result carries sandbox_blocked=True (task carries a forbidden path).
class _SandboxClient:
    is_closed = False

    async def post(self, url, json=None, headers=None, timeout=None):
        return _Resp(200, {"status": "ok", "result": {"sandbox_blocked": True, "error": "路径访问被拒: /etc"}})


# P0-2: fix for dedup_blocked/sandbox_blocked being misclassified as logic_fail + report_fault.
#
# Before: both hit 'error' in r → logic_fail + report_fault → a healthy node accumulates 3 faults/60s → ban 300s.
# After: classified separately — no report_fault (node healthy), not transient/logic (no retry back to the same node),
# task goes straight to FAILED (a master-side redispatch/config issue; retrying the same node+task would likely
# reproduce it).
#
class TestP02DedupSandboxNoFault:
    @pytest.mark.asyncio
    async def test_dedup_blocked_no_fault_no_ban(self):
        master = ClusterMaster()
        await master.register_node(_node("n1"))
        master._dispatch_token = "test-token"
        master._dispatch_http = _DedupClient()
        task = _plant(master, _task("n1"))

        await master._dispatch_task(task)

        assert not master._fault_counts.get("n1"), "去重阻塞非节点故障, 不应累计故障"
        assert not master.is_node_banned("n1"), "去重阻塞不应 ban 健康节点"
        assert task.status == TaskStatus.FAILED, "去重阻塞应 FAILED (master 重派问题, 不重试)"
        assert task not in master._pending_retry, "去重阻塞不应入重试队列 (重试回同节点复现)"

    @pytest.mark.asyncio
    async def test_sandbox_blocked_no_fault_no_ban(self):
        master = ClusterMaster()
        await master.register_node(_node("n1"))
        master._dispatch_token = "test-token"
        master._dispatch_http = _SandboxClient()
        task = _plant(master, _task("n1"))

        await master._dispatch_task(task)

        assert not master._fault_counts.get("n1"), "沙箱阻塞非节点故障, 不应累计故障"
        assert not master.is_node_banned("n1"), "沙箱阻塞不应 ban 健康节点"
        assert task.status == TaskStatus.FAILED, "沙箱阻塞应 FAILED (配置问题, 不重试)"
        assert task not in master._pending_retry, "沙箱阻塞不应入重试队列"

    # Contrast with test_repeated_dispatch_failure_bans_node: repeated dedup reaching the threshold still does not ban
    # (not a fault).
    @pytest.mark.asyncio
    async def test_repeated_dedup_never_bans(self):
        master = ClusterMaster()
        await master.register_node(_node("n1"))
        master._dispatch_token = "test-token"
        master._dispatch_http = _DedupClient()

        for i in range(master._FAULT_THRESHOLD * 2):
            t = _plant(master, _task("n1", task_id=f"dup{i}"))
            await master._dispatch_task(t)

        assert not master.is_node_banned("n1"), "反复去重达 2× 阈值仍不应 ban"
        assert not master._fault_counts.get("n1"), "反复去重零故障计数"


# S1 gap2: select_nodes skips nodes under ban.
class TestSelectNodesSkipsBanned:
    @pytest.mark.asyncio
    async def test_select_nodes_excludes_banned(self):
        master = ClusterMaster()
        await master.register_node(_node("n1"))
        await master.register_node(_node("n2", ip_address="10.0.0.2"))
        # ban n1 (reach threshold)
        for _ in range(master._FAULT_THRESHOLD):
            await master.report_fault("n1", "dispatch_failed", "x")
        assert master.is_node_banned("n1")

        selected = await master.select_nodes(ParallelMode.DATA, count=1)

        assert all(n.node_id != "n1" for n in selected), "ban 节点不应被选中"
        assert any(n.node_id == "n2" for n in selected), "正常节点仍可被选"

    @pytest.mark.asyncio
    async def test_select_nodes_returns_empty_when_all_banned(self):
        master = ClusterMaster()
        await master.register_node(_node("n1"))
        for _ in range(master._FAULT_THRESHOLD):
            await master.report_fault("n1", "dispatch_failed", "x")

        selected = await master.select_nodes(ParallelMode.DATA, count=1)

        assert selected == [], "全部 ban 应返回空, 调度侧须降级/回退"

    @pytest.mark.asyncio
    async def test_unbanned_node_reselected(self):
        master = ClusterMaster()
        await master.register_node(_node("n1"))
        for _ in range(master._FAULT_THRESHOLD):
            await master.report_fault("n1", "dispatch_failed", "x")
        assert await master.select_nodes(ParallelMode.DATA, count=1) == []

        master.unban_node("n1")
        # unban lifts the ban, but report_fault already set status FAULT; re-registration restores ONLINE (PATCH
        # semantics)
        master.nodes["n1"].status = NodeStatus.ONLINE

        selected = await master.select_nodes(ParallelMode.DATA, count=1)
        assert any(n.node_id == "n1" for n in selected), "解封后应重新可选"


# C9: agent internal errors (200+ok+result.error) are visible to the circuit breaker and non-retryable.
class TestAgentInternalErrorCircuit:
    @pytest.mark.asyncio
    async def test_agent_internal_error_reports_fault(self):
        master = ClusterMaster()
        await master.register_node(_node("n1"))
        master._dispatch_token = "test-token"
        master._dispatch_http = _ErrClient()
        task = _plant(master, _task("n1"))

        await master._dispatch_task(task)

        # C9: agent logic error → report_fault(agent_internal_error) counts into the fault window
        assert master._fault_counts.get("n1"), "agent 内部错误应累计故障"
        assert master.nodes["n1"].status == NodeStatus.FAULT, "agent 内部错误应置节点 FAULT (对熔断器可见)"
        # logic errors are non-retryable → straight to FAILED (not PENDING)
        assert task.status == TaskStatus.FAILED, "agent 内部错误应 FAILED 非 PENDING 重试"
        assert task not in master._pending_retry, "逻辑错误不应入重试队列"

    @pytest.mark.asyncio
    async def test_agent_internal_error_eventually_bans(self):
        master = ClusterMaster()
        await master.register_node(_node("n1"))
        master._dispatch_token = "test-token"
        master._dispatch_http = _ErrClient()
        threshold = master._FAULT_THRESHOLD

        for i in range(threshold):
            t = _plant(master, _task("n1", task_id=f"err{i}"))
            await master._dispatch_task(t)

        assert master.is_node_banned("n1"), "反复 agent 内部错误达阈值应 ban"

    # C8 retry exhaustion: after retrying a transient failure _max_retry_attempts times → FAILED (no infinite retry).
    @pytest.mark.asyncio
    async def test_retry_exhaustion_marks_failed(self):
        master = ClusterMaster()
        await master.register_node(_node("n1"))
        master._dispatch_token = "test-token"
        master._dispatch_http = _FailClient()
        task = _plant(master, _task("n1"))
        task._retry_count = master._max_retry_attempts  # retry budget exhausted

        await master._dispatch_task(task)

        assert task.status == TaskStatus.FAILED, "重试耗尽应 FAILED 非 PENDING"
        assert task not in master._pending_retry


def task_status_ok(master: ClusterMaster, task_id: str) -> bool:
    t = master.tasks.get(task_id)
    return t is not None and t.status == TaskStatus.COMPLETED
