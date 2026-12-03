# P5 real multi-node dispatch integration tests — full chain submit->dispatch->COMPLETED.
#
# Covers the P1-fixed real dispatch loop: MasterServer /api/tasks/submit -> ClusterMaster background dispatch
# -> httpx POST /api/execute -> AgentServer real FastAPI route -> NodeAgent.execute_task
# -> injected FakeInferenceBackend (no real model) -> COMPLETED + result written back.
#
# Real stack: two AgentServer real FastAPI apps (with Bearer auth/routes/execute_task),
# MasterServer real FastAPI app. Dispatch httpx routes by port via a custom async transport to the
# corresponding agent ASGITransport (real FastAPI execution, no real TCP port flakiness, reusing the existing ASGI test
# conventions).
# SSRF guard is_safe_peer_host monkeypatched to allow 127.0.0.1 within the test (test scope only,
# production SSRF protection untouched).

from __future__ import annotations

import asyncio
import logging
from typing import Any

import pytest
from httpx import ASGITransport, AsyncBaseTransport, AsyncClient, Request, Response

from fusion_multi_node.agent import AgentConfig, NodeAgent
from fusion_multi_node.agent.node_agent import InferenceBackend
from fusion_multi_node.agent.rate_pacer import RateLimitExhausted
from fusion_multi_node.master import ClusterMaster, ClusterTask, ParallelMode, TaskStatus
from fusion_multi_node.server.agent_server import AgentServer
from fusion_multi_node.server.master_server import MasterServer

logger = logging.getLogger(__name__)

TEST_TOKEN = "test-cluster-token"
AUTH_HEADERS = {"Authorization": f"Bearer {TEST_TOKEN}"}

# Agent ports (transport routes by port within the test, nothing actually listens)
AGENT_PORT_A = 21445
AGENT_PORT_B = 21446


# Fake inference backend — returns a fixed chat response, no real model loading.
#
# content embeds node_id so tests can assert which node received the dispatch.
#
class FakeInferenceBackend(InferenceBackend):
    def __init__(self, node_id: str):
        self._node_id = node_id
        self.chat_calls: list[dict[str, Any]] = []

    async def chat(
        self,
        model: str,
        messages: list[dict[str, Any]],
        temperature: float = 0.7,
        max_tokens: int = 4096,
        **kwargs: Any,
    ) -> dict[str, Any]:
        self.chat_calls.append({"model": model, "messages": messages, "node_id": self._node_id})
        return {
            "choices": [{"message": {"content": f"echo@{self._node_id}:{messages[0]['content']}"}}],
            "usage": {"total_tokens": 10},
        }

    async def embed(self, model: str, input_text: str, **kwargs: Any) -> dict[str, Any]:
        return {"data": [{"embedding": [0.1, 0.2]}]}

    async def health(self) -> bool:
        return True


# Async transport — routes by URL port to the corresponding agent ASGI app.
#
# Master dispatch builds URLs as http://127.0.0.1:<port>/api/execute; this transport parses the port,
# hands off to the corresponding agent ASGITransport (real FastAPI stack), and returns 404 for unmatched ports.
#
class PortRoutingTransport(AsyncBaseTransport):
    def __init__(self, port_to_app: dict[int, Any]):
        self._port_to_app = port_to_app
        self._clients: dict[int, AsyncClient] = {
            p: AsyncClient(transport=ASGITransport(app=app), base_url="http://test") for p, app in port_to_app.items()
        }

    async def handle_async_request(self, request: Request) -> Response:
        port = request.url.port
        client = self._clients.get(port)
        if client is None:
            return Response(404, text=f"no agent for port {port}")
        return await client.request(
            request.method,
            str(request.url),
            content=request.content,
            headers=dict(request.headers),
        )

    async def aclose(self) -> None:
        for c in self._clients.values():
            await c.aclose()


# Build a real AgentServer + a NodeAgent with an injected FakeInferenceBackend.
def _make_agent_server(node_id: str) -> tuple[AgentServer, FakeInferenceBackend]:
    backend = FakeInferenceBackend(node_id)
    agent = NodeAgent(
        config=AgentConfig(node_id=node_id, cluster_token=TEST_TOKEN, agent_port=AGENT_PORT_A),
        backend=backend,
    )
    server = AgentServer(agent=agent, shared_token=TEST_TOKEN)
    return server, backend


def _register_node(client: AsyncClient, node_id: str, port: int) -> Any:
    payload = {
        "node_id": node_id,
        "hostname": f"mac-{node_id}",
        "ip_address": "127.0.0.1",
        "port": port,
        "arch": "arm64",
        "total_memory_gb": 64.0,
        "available_memory_gb": 48.0,
        "cpu_cores": 12,
        "gpu_cores": 30,
    }
    return client.post("/api/nodes/register", json=payload, headers=AUTH_HEADERS)


# Real multi-node dispatch full-chain integration tests.
class TestDispatchIntegration:
    # Start master + two agents, dispatch over real ASGI routes, SSRF allow 127.0.0.1 in-test.
    @pytest.fixture
    async def cluster(self, monkeypatch):
        # SSRF test allowance — test scope only, production protection untouched
        monkeypatch.setattr(
            "fusion_multi_node.master.cluster_master.is_safe_peer_host",
            lambda host: True,
        )
        monkeypatch.setattr(
            "fusion_multi_node.master.cluster_master.build_safe_url",
            lambda scheme, host, port, path: f"{scheme}://{host}:{port}{path}",
        )

        server_a, backend_a = _make_agent_server("agent-a")
        server_b, backend_b = _make_agent_server("agent-b")
        port_to_app = {AGENT_PORT_A: server_a.app, AGENT_PORT_B: server_b.app}
        routing_transport = PortRoutingTransport(port_to_app)

        master = ClusterMaster(heartbeat_timeout=60.0)
        master_server = MasterServer(master=master, shared_token=TEST_TOKEN)
        master_server._approval_manager = None

        # Dispatch httpx client uses the port-routing transport (real ASGI stack, no real TCP)
        async def _fake_dispatch_http():
            return AsyncClient(transport=routing_transport, timeout=10.0)

        monkeypatch.setattr(master, "_get_dispatch_http", _fake_dispatch_http)
        # Dispatch token uses the fixed test token — same source as the agent BearerAuthMiddleware
        # (load_or_create_token reads the real cluster token file, which differs from TEST_TOKEN -> 401)
        master._dispatch_token = TEST_TOKEN

        master_app = master_server.app
        try:
            yield {
                "master": master,
                "master_server": master_server,
                "master_app": master_app,
                "server_a": server_a,
                "server_b": server_b,
                "backend_a": backend_a,
                "backend_b": backend_b,
                "routing_transport": routing_transport,
            }
        finally:
            await master.stop()
            await routing_transport.aclose()

    # Poll the task until it reaches the target state (COMPLETED/FAILED) or times out.
    async def _wait_status(
        self, client: AsyncClient, task_id: str, target: str, timeout_s: float = 5.0
    ) -> dict[str, Any]:
        for _ in range(int(timeout_s * 20)):
            resp = await client.get(f"/api/tasks/{task_id}", headers=AUTH_HEADERS)
            assert resp.status_code == 200
            data = resp.json()
            if data["status"] == target:
                return data
            if data["status"] in ("FAILED", "COMPLETED", "TIMEOUT"):
                return data
            await asyncio.sleep(0.05)
        return data

    async def _register_both(self, client: AsyncClient) -> None:
        r1 = await _register_node(client, "agent-a", AGENT_PORT_A)
        r2 = await _register_node(client, "agent-b", AGENT_PORT_B)
        assert r1.status_code == 200 and r2.status_code == 200

    # Wait for all dispatch background tasks to finish (dispatch is a fire-and-forget asyncio.Task).
    async def _drain_dispatch(self, master: ClusterMaster, timeout_s: float = 5.0) -> None:
        deadline_iters = int(timeout_s * 20)
        for _ in range(deadline_iters):
            pending = [t for t in master._dispatch_tasks.values() if not t.done()]
            if not pending:
                return
            await asyncio.sleep(0.05)

    # DATA parallel two nodes — model_shards=[{},{}] selects two nodes, dispatches concurrently, writes back COMPLETED
    # + both node outputs.
    #
    # Proves the P1 full dispatch chain: assign_task -> _trigger_dispatch -> httpx POST /api/execute
    # -> AgentServer real route -> NodeAgent.execute_task -> FakeBackend -> _finalize_task.
    # Both nodes received the dispatch; active_tasks drops back to 0 afterwards.
    #
    @pytest.mark.asyncio
    async def test_data_parallel_two_node_dispatch(self, cluster):
        master = cluster["master"]
        backend_a = cluster["backend_a"]
        backend_b = cluster["backend_b"]

        transport = ASGITransport(app=cluster["master_app"])
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            await self._register_both(client)

            # DATA + two shards -> select_nodes count=2 -> two nodes selected
            task = ClusterTask(
                task_id="task-data-2node",
                name="integration-data",
                mode=ParallelMode.DATA,
                model_name="qwen-3b",
                model_shards=[{"id": "s0"}, {"id": "s1"}],
                task_type="inference",
                params={"prompt": "hello", "messages": [], "max_tokens": 64, "temperature": 0.7},
            )
            ok = await master.assign_task(task)
            assert ok
            assert task.assigned_nodes == ["agent-a", "agent-b"]

            await self._drain_dispatch(master)

            final = await master.get_task(task.task_id)

        assert final.status == TaskStatus.COMPLETED, f"期望 COMPLETED 实得 {final.status}: {final.error}"
        assert final.error == ""
        # Each node received exactly one chat
        assert len(backend_a.chat_calls) == 1
        assert len(backend_b.chat_calls) == 1
        assert backend_a.chat_calls[0]["messages"][0]["content"] == "hello"
        assert backend_b.chat_calls[0]["messages"][0]["content"] == "hello"
        # result aggregates both nodes
        assert final.result["node_count"] == 2
        assert len(final.result["outputs"]) == 2
        contents = {o["content"] for o in final.result["outputs"]}
        assert contents == {"echo@agent-a:hello", "echo@agent-b:hello"}
        # active_tasks drops back to 0 after dispatch
        assert master.nodes["agent-a"].active_tasks == 0
        assert master.nodes["agent-b"].active_tasks == 0

    # The HTTP /api/tasks/submit route also wires the dispatch chain — single-node DATA via the real FastAPI submit
    # route.
    #
    # The submit route defaults to model_shards=[] -> count=1 -> single node (the route does not expose a shard field;
    # multi-node requires model_shards, see test_data_parallel_two_node_dispatch). This verifies
    # the HTTP submit entry point also reaches real dispatch, not just in-memory assign_task state.
    #
    @pytest.mark.asyncio
    async def test_http_submit_route_dispatches(self, cluster):
        master = cluster["master"]
        backend_a = cluster["backend_a"]

        transport = ASGITransport(app=cluster["master_app"])
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            await self._register_both(client)

            resp = await client.post(
                "/api/tasks/submit",
                json={
                    "name": "http-submit",
                    "mode": "data",
                    "model_name": "qwen-3b",
                    "task_type": "inference",
                    "prompt": "ping",
                },
                headers=AUTH_HEADERS,
            )
            assert resp.status_code == 200, resp.text
            task_id = resp.json()["task_id"]
            assert len(resp.json()["assigned_nodes"]) == 1

            await self._drain_dispatch(master)
            final = await master.get_task(task_id)

        assert final.status == TaskStatus.COMPLETED, f"期望 COMPLETED 实得 {final.status}: {final.error}"
        assigned = final.assigned_nodes[0]
        hit_backend = backend_a if assigned == "agent-a" else cluster["backend_b"]
        assert len(hit_backend.chat_calls) == 1
        assert hit_backend.chat_calls[0]["messages"][0]["content"] == "ping"
        assert final.result["node_count"] == 1
        assert master.nodes[assigned].active_tasks == 0


# Fake inference backend — chat always raises, simulating an agent internal error (OOM/bad model).
#
# execute_task catches it and returns {"error": ...} -> master _dispatch_to_node takes the logic_fail path
# (200+ok+result.error) -> _dispatch_data aggregates as PARTIAL (one success, one failure).
#
class FailingInferenceBackend(InferenceBackend):
    async def chat(self, model, messages, temperature=0.7, max_tokens=4096, **kwargs):
        raise RuntimeError("simulated backend failure")

    async def embed(self, model, input_text, **kwargs):
        raise RuntimeError("simulated backend failure")

    async def health(self):
        return False


# P3-29 (audit §5.9): DATA parallelism with some nodes succeeded -> PARTIAL terminal state, partial results preserved.
class TestPartialSuccess:
    @pytest.fixture
    async def cluster_partial(self, monkeypatch):
        # SSRF test allowance — test scope only
        monkeypatch.setattr(
            "fusion_multi_node.master.cluster_master.is_safe_peer_host",
            lambda host: True,
        )
        monkeypatch.setattr(
            "fusion_multi_node.master.cluster_master.build_safe_url",
            lambda scheme, host, port, path: f"{scheme}://{host}:{port}{path}",
        )

        # agent-a succeeds, agent-b fails -> PARTIAL
        ok_backend = FakeInferenceBackend("agent-a")
        agent_a = NodeAgent(
            config=AgentConfig(node_id="agent-a", cluster_token=TEST_TOKEN, agent_port=AGENT_PORT_A),
            backend=ok_backend,
        )
        server_a = AgentServer(agent=agent_a, shared_token=TEST_TOKEN)

        fail_backend = FailingInferenceBackend()
        agent_b = NodeAgent(
            config=AgentConfig(node_id="agent-b", cluster_token=TEST_TOKEN, agent_port=AGENT_PORT_B),
            backend=fail_backend,
        )
        server_b = AgentServer(agent=agent_b, shared_token=TEST_TOKEN)

        port_to_app = {AGENT_PORT_A: server_a.app, AGENT_PORT_B: server_b.app}
        routing_transport = PortRoutingTransport(port_to_app)

        master = ClusterMaster(heartbeat_timeout=60.0)
        master_server = MasterServer(master=master, shared_token=TEST_TOKEN)
        master_server._approval_manager = None

        async def _fake_dispatch_http():
            return AsyncClient(transport=routing_transport, timeout=10.0)

        monkeypatch.setattr(master, "_get_dispatch_http", _fake_dispatch_http)
        master._dispatch_token = TEST_TOKEN

        try:
            yield {
                "master": master,
                "ok_backend": ok_backend,
                "routing_transport": routing_transport,
            }
        finally:
            await master.stop()
            await routing_transport.aclose()

    # DATA parallel: agent-a succeeds + agent-b fails -> PARTIAL, agent-a's output preserved.
    #
    # Proves the P3-29 partial-success semantics: successful nodes' work is not wasted, the task is not wholly FAILED,
    # and the client can read
    # the partial results from result.outputs. Only total failure is FAILED (logic errors are not retried).
    #
    @pytest.mark.asyncio
    async def test_data_parallel_partial_success(self, cluster_partial):
        master = cluster_partial["master"]
        ok_backend = cluster_partial["ok_backend"]
        master_server = MasterServer(master=master, shared_token=TEST_TOKEN)
        master_server._approval_manager = None

        transport = ASGITransport(app=master_server.app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            r1 = await _register_node(client, "agent-a", AGENT_PORT_A)
            r2 = await _register_node(client, "agent-b", AGENT_PORT_B)
            assert r1.status_code == 200 and r2.status_code == 200

            task = ClusterTask(
                task_id="task-partial",
                name="partial-test",
                mode=ParallelMode.DATA,
                model_name="qwen-3b",
                model_shards=[{"id": "s0"}, {"id": "s1"}],
                task_type="inference",
                params={"prompt": "hello", "messages": [], "max_tokens": 64, "temperature": 0.7},
            )
            ok = await master.assign_task(task)
            assert ok
            assert task.assigned_nodes == ["agent-a", "agent-b"]

            await self._drain_dispatch(master)
            final = await master.get_task(task.task_id)

        assert final.status == TaskStatus.PARTIAL, f"期望 PARTIAL 实得 {final.status}: {final.error}"
        # Partial results from the successful node are preserved
        assert len(final.result["outputs"]) == 1
        assert final.result["outputs"][0]["content"] == "echo@agent-a:hello"
        assert len(final.result["errors"]) == 1
        assert "agent-b" in final.result["errors"][0]
        # The successful node actually executed
        assert len(ok_backend.chat_calls) == 1
        # active_tasks drops back
        assert master.nodes["agent-a"].active_tasks == 0
        assert master.nodes["agent-b"].active_tasks == 0

    async def _drain_dispatch(self, master: ClusterMaster, timeout_s: float = 5.0) -> None:
        deadline_iters = int(timeout_s * 20)
        for _ in range(deadline_iters):
            pending = [t for t in master._dispatch_tasks.values() if not t.done()]
            if not pending:
                return
            await asyncio.sleep(0.05)


# Fake inference backend — chat always raises RateLimitExhausted, simulating fusion-mlx 429 rate-limit exhaustion.
#
# NodeAgent._execute_inference catches it and returns {"error":..., "rate_limited": True} ->
# master _dispatch_data takes the transient_fail path (retryable, node not banned).
# Distinct from FailingInferenceBackend (raises RuntimeError -> logic_fail -> ban).
#
class RateLimitedBackend(InferenceBackend):
    def __init__(self, node_id: str):
        self._node_id = node_id
        self.chat_calls: list[dict[str, Any]] = []

    async def chat(self, model, messages, temperature=0.7, max_tokens=4096, **kwargs):
        self.chat_calls.append({"model": model, "node_id": self._node_id})
        raise RateLimitExhausted(last_status=429, retry_after=0.01, attempts=2)

    async def embed(self, model, input_text, **kwargs):
        raise RateLimitExhausted(last_status=429, retry_after=0.01, attempts=2)

    async def health(self) -> bool:
        return True


# GAP-6: 429 rate limiting is classified as a transient failure (retryable), not logic_fail (healthy nodes are not
# banned).
#
# Old defect: 429 -> raise_for_status -> {"error":...} without a rate_limited marker ->
# master classified logic_fail -> report_fault accumulated -> circuit breaker banned the node for 300s (a healthy node
# got blacklisted for being rate-limited).
#
class TestRateLimitedDispatch:
    @pytest.fixture
    async def cluster_rl(self, monkeypatch):
        # SSRF test allowance — test scope only
        monkeypatch.setattr(
            "fusion_multi_node.master.cluster_master.is_safe_peer_host",
            lambda host: True,
        )
        monkeypatch.setattr(
            "fusion_multi_node.master.cluster_master.build_safe_url",
            lambda scheme, host, port, path: f"{scheme}://{host}:{port}{path}",
        )

        rl_backend = RateLimitedBackend("agent-rl")
        agent = NodeAgent(
            config=AgentConfig(node_id="agent-rl", cluster_token=TEST_TOKEN, agent_port=AGENT_PORT_A),
            backend=rl_backend,
        )
        server = AgentServer(agent=agent, shared_token=TEST_TOKEN)

        port_to_app = {AGENT_PORT_A: server.app}
        routing_transport = PortRoutingTransport(port_to_app)

        master = ClusterMaster(heartbeat_timeout=60.0)
        master_server = MasterServer(master=master, shared_token=TEST_TOKEN)
        master_server._approval_manager = None

        async def _fake_dispatch_http():
            return AsyncClient(transport=routing_transport, timeout=10.0)

        monkeypatch.setattr(master, "_get_dispatch_http", _fake_dispatch_http)
        master._dispatch_token = TEST_TOKEN

        try:
            yield {
                "master": master,
                "rl_backend": rl_backend,
                "master_server": master_server,
                "routing_transport": routing_transport,
            }
        finally:
            await master.stop()
            await routing_transport.aclose()

    # Single-node rate limit -> final state FAILED (retries exhausted), but the node does not enter the ban list (no
    # circuit-breaker count).
    @pytest.mark.asyncio
    async def test_rate_limited_classified_transient_not_banned(self, cluster_rl):
        from fusion_multi_node.master.cluster_master import TaskStatus as _TS

        master = cluster_rl["master"]
        master_server = cluster_rl["master_server"]
        transport = ASGITransport(app=master_server.app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            r = await _register_node(client, "agent-rl", AGENT_PORT_A)
            assert r.status_code == 200

            task = ClusterTask(
                task_id="task-rl",
                name="rate-limit-test",
                mode=ParallelMode.DATA,
                model_name="qwen-3b",
                task_type="inference",
                params={"prompt": "hello", "messages": [], "max_tokens": 64, "temperature": 0.7},
            )
            ok = await master.assign_task(task)
            assert ok

            await self._drain_dispatch(master)
            final = await master.get_task(task.task_id)

        # Rate limiting = transient and retryable; FAILED after retries are exhausted (no cloud fallback)
        assert final.status in (_TS.FAILED, _TS.PENDING), (
            f"期望 FAILED/PENDING(重试中) 实得 {final.status}: {final.error}"
        )
        # Key assertion: rate limiting does not ban the node — not in the ban list, no persistent FAULT state
        assert not master.is_node_banned("agent-rl"), "限流节点不该被 ban"
        # Rate limiting did not accumulate circuit-breaker faults (the rate_limited path does not call report_fault)
        assert master._fault_counts.get("agent-rl", []) == []

    # DATA parallel: one node rate-limited + one succeeded -> PARTIAL (not all FAILED), the rate-limited node is not
    # banned.
    @pytest.mark.asyncio
    async def test_rate_limited_partial_with_one_healthy(self, monkeypatch, tmp_path):
        monkeypatch.setattr(
            "fusion_multi_node.master.cluster_master.is_safe_peer_host",
            lambda host: True,
        )
        monkeypatch.setattr(
            "fusion_multi_node.master.cluster_master.build_safe_url",
            lambda scheme, host, port, path: f"{scheme}://{host}:{port}{path}",
        )

        ok_backend = FakeInferenceBackend("agent-ok")
        agent_ok = NodeAgent(
            config=AgentConfig(node_id="agent-ok", cluster_token=TEST_TOKEN, agent_port=AGENT_PORT_A),
            backend=ok_backend,
        )
        server_ok = AgentServer(agent=agent_ok, shared_token=TEST_TOKEN)

        rl_backend = RateLimitedBackend("agent-rl")
        agent_rl = NodeAgent(
            config=AgentConfig(node_id="agent-rl", cluster_token=TEST_TOKEN, agent_port=AGENT_PORT_B),
            backend=rl_backend,
        )
        server_rl = AgentServer(agent=agent_rl, shared_token=TEST_TOKEN)

        port_to_app = {AGENT_PORT_A: server_ok.app, AGENT_PORT_B: server_rl.app}
        routing_transport = PortRoutingTransport(port_to_app)

        master = ClusterMaster(heartbeat_timeout=60.0)
        master_server = MasterServer(master=master, shared_token=TEST_TOKEN)
        master_server._approval_manager = None

        async def _fake_dispatch_http():
            return AsyncClient(transport=routing_transport, timeout=10.0)

        monkeypatch.setattr(master, "_get_dispatch_http", _fake_dispatch_http)
        master._dispatch_token = TEST_TOKEN

        try:
            transport = ASGITransport(app=master_server.app)
            async with AsyncClient(transport=transport, base_url="http://test") as client:
                r1 = await _register_node(client, "agent-ok", AGENT_PORT_A)
                r2 = await _register_node(client, "agent-rl", AGENT_PORT_B)
                assert r1.status_code == 200 and r2.status_code == 200

                task = ClusterTask(
                    task_id="task-rl-partial",
                    name="rl-partial",
                    mode=ParallelMode.DATA,
                    model_name="qwen-3b",
                    model_shards=[{"id": "s0"}, {"id": "s1"}],
                    task_type="inference",
                    params={"prompt": "hi", "messages": [], "max_tokens": 64, "temperature": 0.7},
                )
                ok = await master.assign_task(task)
                assert ok

                for _ in range(100):
                    pending = [t for t in master._dispatch_tasks.values() if not t.done()]
                    if not pending:
                        break
                    await asyncio.sleep(0.05)
                final = await master.get_task(task.task_id)

            # One success + one rate-limited -> PARTIAL (successful node's output preserved)
            assert final.status == TaskStatus.PARTIAL, f"期望 PARTIAL 实得 {final.status}: {final.error}"
            assert len(final.result["outputs"]) == 1
            assert not master.is_node_banned("agent-rl"), "限流节点不该被 ban"
            assert master._fault_counts.get("agent-rl", []) == []
        finally:
            await master.stop()
            await routing_transport.aclose()

    async def _drain_dispatch(self, master: ClusterMaster, timeout_s: float = 5.0) -> None:
        deadline_iters = int(timeout_s * 20)
        for _ in range(deadline_iters):
            pending = [t for t in master._dispatch_tasks.values() if not t.done()]
            if not pending:
                return
            await asyncio.sleep(0.05)
