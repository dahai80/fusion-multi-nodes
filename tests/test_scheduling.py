# P1-H multi-tenant rate-limit/quota/priority scheduling tests — priority queue + tenant quotas.
#
# Acceptance: over-quota tenants queue (not rejected); high-priority tasks get idle nodes first;
# task completion / node online drains the queue; cancel removes queued tasks.
#
# No real model — FakeBackend + real dispatch HTTP (PortRoutingTransport).

from __future__ import annotations

import asyncio
import logging

import pytest

from fusion_multi_node.agent.node_agent import InferenceBackend
from fusion_multi_node.master import ClusterMaster, ClusterTask, NodeInfo, ParallelMode, TaskStatus

logger = logging.getLogger(__name__)

TEST_TOKEN = "test-token-sched"


class FakeBackend(InferenceBackend):
    def __init__(self, delay: float = 0.0):
        self.delay = delay
        self.call_count = 0

    async def chat(self, model, messages, temperature=0.7, max_tokens=4096, **kwargs):
        self.call_count += 1
        if self.delay:
            await asyncio.sleep(self.delay)
        return {"choices": [{"message": {"content": "ok"}}], "usage": {"total_tokens": 1}}

    async def embed(self, model, input_text, **kwargs):
        self.call_count += 1
        return {"data": [{"embedding": [0.1]}]}

    async def health(self):
        return True


async def _drain(master: ClusterMaster) -> None:
    for _ in range(50):
        await asyncio.sleep(0.02)
        if (
            all(
                t.status in (TaskStatus.COMPLETED, TaskStatus.FAILED, TaskStatus.CANCELLED)
                for t in master.tasks.values()
            )
            and not master._pending_queue
        ):
            return
    await asyncio.sleep(0.1)


def _make_task(task_id: str, user: str = "", priority: int = 1) -> ClusterTask:
    return ClusterTask(
        task_id=task_id,
        name=task_id,
        mode=ParallelMode.DATA,
        model_name="qwen-1b",
        user=user,
        priority=priority,
        task_type="inference",
        params={"prompt": "hi", "messages": [], "max_tokens": 8},
    )


def _node(node_id: str, port: int) -> NodeInfo:
    return NodeInfo(
        node_id=node_id,
        hostname=node_id,
        ip_address="127.0.0.1",
        port=port,
        total_memory_gb=64.0,
        available_memory_gb=48.0,
        cpu_cores=12,
        max_tasks=4,
    )


class _HoldResp:
    status_code = 200

    def json(self):
        return {"status": "ok", "result": {"output": "ok"}}

    text = "ok"


class _HoldClient:
    # dispatch HTTP hangs (long sleep, no return) — keeps the task RUNNING, prevents a failed background dispatch from
    # finalizing and clearing counts.
    is_closed = False

    async def post(self, url, json=None, headers=None, timeout=None):
        await asyncio.sleep(30.0)
        return _HoldResp()

    async def aclose(self):
        pass


# tenant quota — over-quota queues, does not reject.
class TestTenantQuota:
    @pytest.mark.asyncio
    async def test_over_quota_enqueues(self):
        master = ClusterMaster()
        master._dispatch_token = TEST_TOKEN
        master.configure_scheduling(2)  # 2 concurrent per tenant
        await master.register_node(_node("n1", 21500))

        # submit 4 from the same tenant — first 2 dispatch, last 2 queue (without a backend mock dispatch would fail,
        # but assign_task returns True after marking RUNNING; quota counts RUNNING).
        tasks = [_make_task(f"q-{i}", user="tenant-A") for i in range(4)]
        results = []
        for t in tasks:
            results.append(await master.assign_task(t))

        assert all(results), "assign_task 须全部返回 True (入队非拒绝)"
        running = master._running_count_for_user("tenant-A")
        assert running == 2, f"租户 tenant-A RUNNING 应为 2, 实际 {running}"
        queued = [t for t in master._pending_queue if t.user == "tenant-A"]
        assert len(queued) == 2, f"队列应剩 2, 实际 {len(queued)}"

    @pytest.mark.asyncio
    async def test_different_tenants_independent_quota(self):
        master = ClusterMaster()
        master._dispatch_token = TEST_TOKEN
        master.configure_scheduling(1)
        await master.register_node(_node("n1", 21501))

        t_a = _make_task("a-1", user="tenant-A")
        t_b = _make_task("b-1", user="tenant-B")
        ok_a = await master.assign_task(t_a)
        ok_b = await master.assign_task(t_b)

        assert ok_a and ok_b, "不同租户各自配额, 互不阻塞"
        assert master._running_count_for_user("tenant-A") == 1
        assert master._running_count_for_user("tenant-B") == 1
        assert len(master._pending_queue) == 0

    @pytest.mark.asyncio
    async def test_quota_zero_unlimited(self, monkeypatch):
        # SSRF guard blocks 127.0.0.1 — allowed within test scope (consistent with the dispatch E2E tests); otherwise
        # background dispatch
        # accumulates 3 faults and bans the node → select_nodes returns empty → everything queues (not the target of
        # quota-semantics verification).
        from fusion_multi_node.master import cluster_master as _cm_mod
        from fusion_multi_node.utils import auth as _auth_mod

        monkeypatch.setattr(_cm_mod, "is_safe_peer_host", lambda host: True)
        # build_safe_url internally calls auth.is_safe_peer_host (bound in this module); it must allow the same hosts
        # or it raises ValueError.
        monkeypatch.setattr(_auth_mod, "is_safe_peer_host", lambda host: True)
        master = ClusterMaster()
        master._dispatch_token = TEST_TOKEN
        master.configure_scheduling(0)  # unlimited quota (node capacity still applies)
        await master.register_node(_node("n1", 21502))  # max_tasks=4
        # dispatch HTTP hangs (no return) — keeps the task RUNNING, prevents a failed background dispatch from
        # finalizing and clearing counts
        # (after assign_task returns True, background _dispatch_task runs concurrently; without a mock it fails and
        # writes FAILED →
        # running_count fluctuates with scheduling timing; the hanging client locks RUNNING counts stable).
        master._dispatch_http = _HoldClient()

        tasks = [_make_task(f"u-{i}", user="tenant-Z") for i in range(10)]
        for t in tasks:
            await master.assign_task(t)

        # unlimited quota → no queueing by quota; node max_tasks=4 → 4 RUNNING, 6 queued due to saturation.
        assert master._running_count_for_user("tenant-Z") == 4, "配额不限, 节点容量限 4 并发"
        assert len(master._pending_queue) == 6, "超节点容量的 6 个入队"


# #74 per-tenant quota overrides global — after set_tenant_quota the tenant uses its own limit, others use the global
# one.
class TestPerTenantQuota:
    @pytest.mark.asyncio
    async def test_per_tenant_overrides_global(self):
        master = ClusterMaster()
        master._dispatch_token = TEST_TOKEN
        master.configure_scheduling(2)  # global 2
        await master.register_node(_node("n1", 21510))
        # tenant-VIP own quota 1 (below global)
        await master.set_tenant_quota("tenant-VIP", 1)
        assert master._tenant_limit_for("tenant-VIP") == 1
        assert master._tenant_limit_for("tenant-A") == 2  # others use global

        t1 = _make_task("vip-1", user="tenant-VIP")
        t2 = _make_task("vip-2", user="tenant-VIP")
        ok1 = await master.assign_task(t1)
        ok2 = await master.assign_task(t2)
        assert ok1, "首个 VIP 任务入派发"
        assert master._running_count_for_user("tenant-VIP") == 1
        assert ok2, "超额入队非拒绝"
        queued = [t for t in master._pending_queue if t.user == "tenant-VIP"]
        assert len(queued) == 1, "VIP 独立配额 1 → 第 2 个入队"

    @pytest.mark.asyncio
    async def test_other_tenants_use_global(self):
        master = ClusterMaster()
        master._dispatch_token = TEST_TOKEN
        master.configure_scheduling(1)
        await master.register_node(_node("n1", 21511))
        await master.set_tenant_quota("tenant-VIP", 3)  # VIP own quota 3

        # tenant-A uses global 1
        a1 = _make_task("a-1", user="tenant-A")
        a2 = _make_task("a-2", user="tenant-A")
        await master.assign_task(a1)
        await master.assign_task(a2)
        assert master._running_count_for_user("tenant-A") == 1
        assert len([t for t in master._pending_queue if t.user == "tenant-A"]) == 1

    @pytest.mark.asyncio
    async def test_zero_quota_clears_override(self):
        master = ClusterMaster()
        master._dispatch_token = TEST_TOKEN
        master.configure_scheduling(2)
        await master.set_tenant_quota("tenant-VIP", 1)
        assert master._tenant_limit_for("tenant-VIP") == 1
        await master.set_tenant_quota("tenant-VIP", 0)  # 0=unlimited, clears the override
        assert master._tenant_limit_for("tenant-VIP") == 2  # falls back to global


# priority queue — higher priority gets idle nodes first.
class TestPriorityQueue:
    @pytest.mark.asyncio
    async def test_high_priority_dispatched_first(self):
        master = ClusterMaster()
        master._dispatch_token = TEST_TOKEN
        master.configure_scheduling(1)  # single concurrency, forces queueing
        await master.register_node(_node("n1", 21503))

        # a low-priority task fills the only concurrency slot (priority=1).
        low = _make_task("low-1", user="t", priority=1)
        await master.assign_task(low)
        assert master._running_count_for_user("t") == 1

        # three queued: low(1), high(3), mid(2). Deliberately enqueued out of order.
        low2 = _make_task("low-2", user="t", priority=1)
        high = _make_task("high-1", user="t", priority=3)
        mid = _make_task("mid-1", user="t", priority=2)
        await master.assign_task(low2)
        await master.assign_task(high)
        await master.assign_task(mid)

        # queue sorted by priority descending: high(3) > mid(2) > low2(1)
        prios = [t.priority for t in master._pending_queue]
        assert prios == [3, 2, 1], f"队列应为降序 [3,2,1], 实际 {prios}"

        # complete the slot-holding task → drain; queue head (high) should become RUNNING.
        await master.complete_task(low.task_id)
        assert high.status == TaskStatus.RUNNING, f"高优先级应先派发, 实际 {high.status}"

    @pytest.mark.asyncio
    async def test_drain_on_node_register(self):
        master = ClusterMaster()
        master._dispatch_token = TEST_TOKEN
        master.configure_scheduling(0)

        # no nodes → queued.
        t = _make_task("reg-1", user="t", priority=1)
        await master.assign_task(t)
        assert t.task_id in {x.task_id for x in master._pending_queue}

        # register a node → drain, task becomes RUNNING.
        await master.register_node(_node("n1", 21504))
        assert t.status == TaskStatus.RUNNING, f"节点上线应排空派发, 实际 {t.status}"
        assert len(master._pending_queue) == 0

    @pytest.mark.asyncio
    async def test_cancel_removes_from_queue(self):
        master = ClusterMaster()
        master._dispatch_token = TEST_TOKEN
        master.configure_scheduling(1)
        await master.register_node(_node("n1", 21505))

        holder = _make_task("hold-1", user="t", priority=1)
        await master.assign_task(holder)
        queued = _make_task("queued-1", user="t", priority=1)
        await master.assign_task(queued)
        assert queued.task_id in {x.task_id for x in master._pending_queue}

        ok = await master.cancel_task(queued.task_id)
        assert ok is True
        assert queued.status == TaskStatus.CANCELLED
        assert queued.task_id not in {x.task_id for x in master._pending_queue}

    @pytest.mark.asyncio
    async def test_cancel_running_drains_queue(self):
        master = ClusterMaster()
        master._dispatch_token = TEST_TOKEN
        master.configure_scheduling(1)
        await master.register_node(_node("n1", 21506))

        holder = _make_task("hold-2", user="t", priority=1)
        await master.assign_task(holder)
        nxt = _make_task("next-1", user="t", priority=2)
        await master.assign_task(nxt)
        assert nxt.task_id in {x.task_id for x in master._pending_queue}

        # cancel the slot-holding task → frees the concurrency slot → drain, nxt becomes RUNNING.
        await master.cancel_task(holder.task_id)
        assert nxt.status == TaskStatus.RUNNING, f"取消后队列应排空, 实际 {nxt.status}"
