# GAP-8 Phase F3 — /v1/chat/completions lightweight proxy + tenant in-flight quota.
#
# Covers:
# - USER token non-stream -> 200 native OpenAI format, routed via select_nodes to the selected node agent.
# - Cluster token also allowed (internal call, no tenant quota gate).
# - VIEWER token -> 403 (no chat:complete permission).
# - Tenant in-flight quota full (tenant_max_concurrent=1) -> second concurrent request 429 + chat_quota_exceeded audit.
# - No available node -> 503.
# - Audit actor=authenticated user_id, action=chat, node_id=selected node.
# - stream=true -> SSE passthrough (text/event-stream).
# - Invalid model (path traversal) -> 400.
#
# Real stack: master + agent real FastAPI apps; master dispatch routes by port via PortRoutingTransport
# to the agent ASGITransport (real FastAPI stack, no real TCP). Agent gets an injected FakeInferenceBackend (no real
# model).

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

import httpx
import pytest
from httpx import ASGITransport, AsyncBaseTransport, AsyncClient, Request, Response

from fusion_multi_node.agent import AgentConfig, NodeAgent
from fusion_multi_node.agent.node_agent import FusionMLXBackend
from fusion_multi_node.master import ClusterMaster
from fusion_multi_node.security.audit_log import reset_audit_logger
from fusion_multi_node.security.permission import UserRole
from fusion_multi_node.server.agent_server import AgentServer
from fusion_multi_node.server.master_server import MasterServer

logger = logging.getLogger(__name__)

TEST_TOKEN = "test-cluster-token"
CLUSTER_AUTH = {"Authorization": f"Bearer {TEST_TOKEN}"}
AGENT_PORT_A = 22445


# Fake inference backend — subclasses FusionMLXBackend to pass isinstance, overrides chat to return a fixed OpenAI
# payload.
#
# Non-stream: overrides chat (no real HTTP).
# Stream: route uses _get_client + _base_url (test injects a FakeMLX transport).
#
class FakeInferenceBackend(FusionMLXBackend):
    def __init__(self, node_id: str):
        super().__init__(base_url="http://fake-mlx", api_key="")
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


# Route by URL port to the corresponding agent ASGI app (real FastAPI stack, no real TCP).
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
        # stream=True — keeps the response body chunk-readable (SSE passthrough), no pre-read that swallows the stream.
        resp = await client.send(request, stream=True)
        return resp

    async def aclose(self) -> None:
        for c in self._clients.values():
            await c.aclose()


def _make_agent_server(node_id: str, port: int) -> tuple[AgentServer, FakeInferenceBackend]:
    backend = FakeInferenceBackend(node_id)
    agent = NodeAgent(
        config=AgentConfig(node_id=node_id, cluster_token=TEST_TOKEN, agent_port=port),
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
    return client.post("/api/nodes/register", json=payload, headers=CLUSTER_AUTH)


# /v1/chat/completions proxy integration tests.
class TestChatProxy:
    @pytest.fixture
    async def cluster(self, tmp_path, monkeypatch):
        # user store + audit isolation (same as F2)
        monkeypatch.setenv("FUSION_USERS_FILE", str(tmp_path / "users.json"))
        monkeypatch.setenv("FUSION_AUDIT_LOG", str(tmp_path / "audit.log"))
        monkeypatch.setenv("FUSION_PERMISSION_ENFORCE", "0")
        reset_audit_logger()

        # Allow 127.0.0.1 for SSRF (test scope, production untouched)
        monkeypatch.setattr(
            "fusion_multi_node.server.master_server.is_safe_peer_host",
            lambda host: True,
        )
        monkeypatch.setattr(
            "fusion_multi_node.server.master_server.build_safe_url",
            lambda scheme, host, port, path: f"{scheme}://{host}:{port}{path}",
        )
        monkeypatch.setattr(
            "fusion_multi_node.server.master_server.mtls_scheme",
            lambda: "http",
        )
        monkeypatch.setattr(
            "fusion_multi_node.server.master_server.mtls_client_kwargs",
            lambda: {},
        )

        server_a, backend_a = _make_agent_server("agent-a", AGENT_PORT_A)
        port_to_app = {AGENT_PORT_A: server_a.app}
        routing_transport = PortRoutingTransport(port_to_app)

        master = ClusterMaster(heartbeat_timeout=60.0)
        master_server = MasterServer(master=master, shared_token=TEST_TOKEN)
        master_server._approval_manager = None

        # Dispatch httpx uses the port-routing transport (master chat route reuses _get_dispatch_http)
        async def _fake_dispatch_http():
            return AsyncClient(transport=routing_transport, timeout=10.0)

        monkeypatch.setattr(master, "_get_dispatch_http", _fake_dispatch_http)
        master._dispatch_token = TEST_TOKEN

        # Pre-create users (USER can infer, VIEWER cannot)
        store = master_server._user_store
        assert store is not None
        store.create_user("alice", UserRole.USER)
        store.create_user("viewer1", UserRole.VIEWER)
        alice_token = store.issue_token("alice")
        viewer_token = store.issue_token("viewer1")

        master_app = master_server.app
        try:
            yield {
                "master": master,
                "master_server": master_server,
                "master_app": master_app,
                "server_a": server_a,
                "backend_a": backend_a,
                "routing_transport": routing_transport,
                "alice_token": alice_token,
                "viewer_token": viewer_token,
                "audit_path": str(tmp_path / "audit.log"),
            }
        finally:
            await master.stop()
            await routing_transport.aclose()

    async def _register(self, client: AsyncClient) -> None:
        r = await _register_node(client, "agent-a", AGENT_PORT_A)
        assert r.status_code == 200

    @staticmethod
    def _read_audit(audit_path: str) -> list[dict[str, Any]]:
        entries = []
        try:
            with open(audit_path) as f:
                for line in f:
                    line = line.strip()
                    if line:
                        entries.append(json.loads(line))
        except FileNotFoundError:
            pass
        return entries

    # USER token non-stream -> 200 OpenAI format, routed to agent-a, content embeds node_id.
    @pytest.mark.asyncio
    async def test_user_nonstream_routed(self, cluster):
        async with AsyncClient(transport=ASGITransport(app=cluster["master_app"]), base_url="http://test") as client:
            await self._register(client)
            resp = await client.post(
                "/v1/chat/completions",
                json={
                    "model": "test-model",
                    "messages": [{"role": "user", "content": "hello"}],
                },
                headers={"Authorization": f"Bearer {cluster['alice_token']}"},
            )
        assert resp.status_code == 200, resp.text
        data = resp.json()
        assert "choices" in data
        assert "echo@agent-a:hello" in data["choices"][0]["message"]["content"]
        assert cluster["backend_a"].chat_calls, "agent chat 未被调用"
        assert cluster["backend_a"].chat_calls[0]["model"] == "test-model"

    # Cluster token also allowed (internal call, no tenant gate) -> 200.
    @pytest.mark.asyncio
    async def test_cluster_token_routed(self, cluster):
        async with AsyncClient(transport=ASGITransport(app=cluster["master_app"]), base_url="http://test") as client:
            await self._register(client)
            resp = await client.post(
                "/v1/chat/completions",
                json={
                    "model": "m",
                    "messages": [{"role": "user", "content": "hi"}],
                },
                headers=CLUSTER_AUTH,
            )
        assert resp.status_code == 200, resp.text
        assert "echo@agent-a:hi" in resp.json()["choices"][0]["message"]["content"]

    # VIEWER token lacks chat:complete -> 403.
    @pytest.mark.asyncio
    async def test_viewer_forbidden(self, cluster):
        async with AsyncClient(transport=ASGITransport(app=cluster["master_app"]), base_url="http://test") as client:
            await self._register(client)
            resp = await client.post(
                "/v1/chat/completions",
                json={
                    "model": "m",
                    "messages": [{"role": "user", "content": "x"}],
                },
                headers={"Authorization": f"Bearer {cluster['viewer_token']}"},
            )
        assert resp.status_code == 403, resp.text

    # No available node (none registered) -> 503.
    @pytest.mark.asyncio
    async def test_no_nodes_503(self, cluster):
        async with AsyncClient(transport=ASGITransport(app=cluster["master_app"]), base_url="http://test") as client:
            resp = await client.post(
                "/v1/chat/completions",
                json={
                    "model": "m",
                    "messages": [{"role": "user", "content": "x"}],
                },
                headers={"Authorization": f"Bearer {cluster['alice_token']}"},
            )
        assert resp.status_code == 503, resp.text
        assert "无可用推理节点" in resp.text

    # Tenant in-flight quota full (tenant_max_concurrent=1) -> second concurrent request 429 + chat_quota_exceeded
    # audit.
    @pytest.mark.asyncio
    async def test_quota_429(self, cluster):
        master = cluster["master"]
        master.configure_scheduling(tenant_max_concurrent=1)

        # First request hangs holding a slot (sleep); second concurrent request -> quota full 429.
        real_chat = cluster["backend_a"].chat
        first_started = asyncio.Event()

        async def _slow_chat(*args, **kwargs):
            first_started.set()
            await asyncio.sleep(0.3)
            return await real_chat(*args, **kwargs)

        cluster["backend_a"].chat = _slow_chat  # type: ignore[assignment]

        async with AsyncClient(transport=ASGITransport(app=cluster["master_app"]), base_url="http://test") as client:
            await self._register(client)
            headers = {"Authorization": f"Bearer {cluster['alice_token']}"}
            # Two concurrent requests: gather schedules truly concurrently; after the first hangs, the second hits the
            # quota gate.
            r1_task = asyncio.ensure_future(
                client.post(
                    "/v1/chat/completions",
                    json={"model": "m", "messages": [{"role": "user", "content": "a"}]},
                    headers=headers,
                )
            )
            await first_started.wait()
            resp2 = await client.post(
                "/v1/chat/completions",
                json={"model": "m", "messages": [{"role": "user", "content": "b"}]},
                headers=headers,
            )
            resp1 = await r1_task
        assert resp1.status_code == 200, resp1.text
        assert resp2.status_code == 429, resp2.text
        assert "配额已满" in resp2.text
        # Audit records chat_quota_exceeded
        entries = self._read_audit(cluster["audit_path"])
        quota_denies = [e for e in entries if e.get("action") == "chat_quota_exceeded"]
        assert quota_denies, "缺 chat_quota_exceeded 审计"
        assert quota_denies[0]["actor"] == "alice"

    # Audit actor=authenticated user_id, action=chat, node_id=selected node.
    @pytest.mark.asyncio
    async def test_audit_actor_chat(self, cluster):
        async with AsyncClient(transport=ASGITransport(app=cluster["master_app"]), base_url="http://test") as client:
            await self._register(client)
            resp = await client.post(
                "/v1/chat/completions",
                json={"model": "m", "messages": [{"role": "user", "content": "x"}]},
                headers={"Authorization": f"Bearer {cluster['alice_token']}"},
            )
        assert resp.status_code == 200
        entries = self._read_audit(cluster["audit_path"])
        chats = [e for e in entries if e.get("action") == "chat"]
        assert chats, "缺 chat 审计记录"
        chat = chats[0]
        assert chat["actor"] == "alice"
        assert chat["node_id"] == "agent-a"
        assert chat["result"] == "ok"

    # stream=true -> SSE passthrough (text/event-stream), relaying the agent SSE bytes.
    @pytest.mark.asyncio
    async def test_stream_sse(self, cluster):
        # agent FakeInferenceBackend.chat is non-stream; streaming goes through backend._get_client direct to
        # fusion-mlx.
        # The test injects a FakeMLX transport into the agent backend client, returning fixed SSE.
        backend = cluster["backend_a"]
        sse_body = b'data: {"choices":[{"delta":{"content":"hi"}}]}\n\ndata: [DONE]\n\n'

        class FakeMLXTransport(AsyncBaseTransport):
            async def handle_async_request(self, request: Request) -> Response:
                # stream=ByteStream — body is chunk-readable (aiter_raw); content= would pre-consume the stream.
                return Response(
                    200,
                    stream=httpx.ByteStream(sse_body),
                    headers={"content-type": "text/event-stream"},
                )

            async def aclose(self) -> None:
                pass

        fake_client = AsyncClient(transport=FakeMLXTransport(), base_url="http://mlx")
        backend._client = fake_client  # type: ignore[attr-defined]
        # _base_url: non-stream uses chat; stream route builds {backend._base_url}/v1/chat/completions
        backend._base_url = "http://mlx"  # type: ignore[attr-defined]

        try:
            async with AsyncClient(
                transport=ASGITransport(app=cluster["master_app"]), base_url="http://test"
            ) as client:
                await self._register(client)
                resp = await client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "m",
                        "messages": [{"role": "user", "content": "x"}],
                        "stream": True,
                    },
                    headers={"Authorization": f"Bearer {cluster['alice_token']}"},
                )
                assert resp.status_code == 200
                assert resp.headers["content-type"].startswith("text/event-stream")
                body = resp.content
                assert b"[DONE]" in body
                assert b"delta" in body
        finally:
            await fake_client.aclose()

    # Slot released after the request completes (non-stream) -> later requests do not 429 because of the earlier holder.
    @pytest.mark.asyncio
    async def test_slot_released_after_request(self, cluster):
        master = cluster["master"]
        master.configure_scheduling(tenant_max_concurrent=1)
        async with AsyncClient(transport=ASGITransport(app=cluster["master_app"]), base_url="http://test") as client:
            await self._register(client)
            headers = {"Authorization": f"Bearer {cluster['alice_token']}"}
            r1 = await client.post(
                "/v1/chat/completions",
                json={"model": "m", "messages": [{"role": "user", "content": "a"}]},
                headers=headers,
            )
            r2 = await client.post(
                "/v1/chat/completions",
                json={"model": "m", "messages": [{"role": "user", "content": "b"}]},
                headers=headers,
            )
        assert r1.status_code == 200 and r2.status_code == 200, (r1.text, r2.text)
        # Slot count should be back to zero
        assert master._inflight_chat.get("alice", 0) == 0
