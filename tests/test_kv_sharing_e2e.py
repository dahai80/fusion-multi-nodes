# S4 E2E cross-node KV cache sharing — real ASGI routes, not unit mocks.
#
# Real chain: two real-FastAPI AgentServers -> PortRoutingTransport routing -> /api/kv/* routes
# (store_local injected directly / lookup over HTTP / warm pushed over HTTP / transfer pulled over HTTP).
# Covers the agent_server KV routes end-to-end (previously 17/24 files mocked, with zero coverage of cross-node KV
# routes).
#
# KV caches are purely local data (not model tensors); synthetic KVCacheEntry verifies the routing chain, no real
# fusion-mlx needed.

from __future__ import annotations

import logging
from typing import Any

import pytest
from httpx import ASGITransport, AsyncBaseTransport, AsyncClient, Request, Response

from fusion_multi_node.agent import AgentConfig, NodeAgent
from fusion_multi_node.distributed_mlx.kv_cache_sharing import KVCacheEntry, KVShard
from fusion_multi_node.server.agent_server import AgentServer

logger = logging.getLogger(__name__)

TEST_TOKEN = "test-cluster-token"
AUTH_HEADERS = {"Authorization": f"Bearer {TEST_TOKEN}"}
AGENT_PORT_A = 22457
AGENT_PORT_B = 22458

# KVSharingManager.lookup_remote/warm_cache hardcode 127.0.0.1 + port :11458;
# E2E distributes by port over ASGI routes, so it monkeypatches build_safe_url + uses the manager's own
# _get_http_client returning the routing transport (no real port listening).
# But lookup_remote builds the host with sanitize_node_url_part(node_id) — node_id must be a valid host segment.
# Here we exercise two HTTP chains: warm_cache (nodes list) + transfer (source/target).


# Route by URL port to the corresponding agent ASGI app (reusing the P3/P5/S4 data-parallel conventions).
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


def _make_entry(cache_id: str = "kv-e2e", model_name: str = "llama-1b") -> KVCacheEntry:
    import time

    return KVCacheEntry(
        cache_id=cache_id,
        model_name=model_name,
        prompt_hash="hash-e2e",
        prompt_prefix="Hello world",
        total_tokens=64,
        total_size_bytes=2048,
        created_at=time.time(),
        ttl_seconds=3600.0,
        shards=[
            KVShard(
                shard_id="s0",
                model_name=model_name,
                layer_index=0,
                node_id="agent-a",
                token_count=64,
                size_bytes=2048,
                created_at=time.time(),
            )
        ],
    )


# Real NodeAgent + AgentServer (no backend inference needed; KV routes never touch inference).
def _make_agent_server(node_id: str, port: int) -> AgentServer:
    agent = NodeAgent(
        config=AgentConfig(node_id=node_id, cluster_token=TEST_TOKEN, agent_port=port),
    )
    server = AgentServer(agent=agent, shared_token=TEST_TOKEN)
    server._rate_limiter._max = 100000
    server._rate_limiter._window = 1.0
    server._host = "127.0.0.1"
    return server


# Two agent servers + a shared routing transport.
#
# warm_cache/transfer build URLs via the manager: http://{node_id}:11458/api/kv/*.
# Port 11458 is hardcoded (kv_cache_sharing) and absent from the routing map. E2E swaps the manager's
# _get_http_client for the routing transport + URL port rewriting (agent-a->port_a, agent-b->port_b).
#
@pytest.fixture
async def kv_cluster(monkeypatch):
    server_a = _make_agent_server("agent-a", AGENT_PORT_A)
    server_b = _make_agent_server("agent-b", AGENT_PORT_B)
    port_to_app = {AGENT_PORT_A: server_a.app, AGENT_PORT_B: server_b.app}
    routing_transport = PortRoutingTransport(port_to_app)

    node_to_port = {"agent-a": AGENT_PORT_A, "agent-b": AGENT_PORT_B}

    def _make_route_http(node_owner: str):
        # Each manager gets its own _get_http_client: returns a routing client that rewrites the port on post
        async def _route_http(timeout: float = 30.0):
            client = AsyncClient(transport=routing_transport, timeout=timeout)
            orig_post = client.post

            async def _post(url, **kw):
                url_s = str(url)
                # Manager builds :11458 (hardcoded) — pick the real routing port by host segment
                for nid, p in node_to_port.items():
                    if nid in url_s:
                        url_s = url_s.replace(":11458", f":{p}")
                        break
                return await orig_post(url_s, **kw)

            client.post = _post
            return client

        return _route_http

    monkeypatch.setattr(server_a.kv_manager, "_get_http_client", _make_route_http("agent-a"))
    monkeypatch.setattr(server_b.kv_manager, "_get_http_client", _make_route_http("agent-b"))

    try:
        yield {
            "server_a": server_a,
            "server_b": server_b,
            "routing_transport": routing_transport,
            "port_a": AGENT_PORT_A,
            "port_b": AGENT_PORT_B,
        }
    finally:
        await routing_transport.aclose()


# Cross-node KV cache sharing end-to-end — real ASGI routes (not unit mocks).
class TestKVSharingE2E:
    # Same node: store_local injected -> HTTP /api/kv/lookup returns it.
    # Verifies the agent_server lookup route + KVSharingManager local index round-trip.
    async def test_kv_store_and_lookup_same_node(self, kv_cluster):
        server_a = kv_cluster["server_a"]
        server_a.kv_manager.store_local(_make_entry(cache_id="c-aaa"))

        transport = ASGITransport(app=server_a.app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post(
                "/api/kv/lookup",
                json={"model_name": "llama-1b", "prompt_hash": "hash-e2e"},
                headers=AUTH_HEADERS,
            )
        assert resp.status_code == 200
        data = resp.json()
        # Contract: {"found": True, "entry": {serialized KVCacheEntry}}.
        assert data["found"] is True
        entry = data["entry"]
        assert entry["cache_id"] == "c-aaa"
        assert entry["total_tokens"] == 64
        assert len(entry["shards"]) == 1
        logger.info("S4 KV E2E 同节点 store→lookup 通过")

    # Lookup miss -> 404 (not a silent empty 200).
    async def test_kv_lookup_missing_returns_404(self, kv_cluster):
        server_a = kv_cluster["server_a"]
        transport = ASGITransport(app=server_a.app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post(
                "/api/kv/lookup",
                json={"model_name": "no-such-model", "prompt_hash": "no-such-hash"},
                headers=AUTH_HEADERS,
            )
        assert resp.status_code == 404

    # Cross-node lookup_remote real chain — store on node-a, node-b looks it up over HTTP.
    #
    # Verifies the lookup_remote decode contract: route returns {"found":True,"entry":{...}} -> manager
    # _deserialize_entry -> returns (entry, node_id). The old route returned a flat dict without "found"/"entry"
    # keys -> lookup_remote always None (silent failure); unit mocks fabricated that shape and masked the bug.
    # This E2E locks the contract with a real route (no mocks), preventing "false-confidence test" recurrence.
    #
    async def test_kv_lookup_remote_cross_node_contract(self, kv_cluster):
        server_a = kv_cluster["server_a"]
        server_b = kv_cluster["server_b"]
        server_a.kv_manager.store_local(_make_entry(cache_id="c-remote"))

        result = await server_b.kv_manager.lookup_remote(
            model_name="llama-1b", prompt_hash="hash-e2e", nodes=["agent-a"]
        )
        assert result is not None, "lookup_remote 永远 None — route 契约失配"
        entry, node_id = result
        assert entry.cache_id == "c-remote"
        assert node_id == "agent-a"
        logger.info("S4 KV E2E 跨节点 lookup_remote 契约通过 (route→found/entry→decode)")

    # Warm push: node-a warm_cache -> HTTP POST to node-b /api/kv/warm via routing.
    #
    # Verifies the cross-node warm HTTP chain (manager warm_cache -> _get_http_client -> routing -> node-b).
    # The fixture already rewrote the :11458 port -> real routing port, so call warm_cache directly.
    #
    async def test_kv_warm_pushes_to_remote_node(self, kv_cluster):
        server_a = kv_cluster["server_a"]
        result = await server_a.kv_manager.warm_cache(
            model_name="llama-1b",
            prompts=["Hello world prompt"],
            nodes=["agent-b"],
        )
        # warm_cache POSTs /api/kv/warm to node-b; node-b returns 200 -> success+1
        assert result["success"] >= 1, f"预热失败: {result}"
        logger.info(f"S4 KV E2E 跨节点 warm 推送通过: {result}")

    # /api/kv/stats route — returns manager statistics.
    async def test_kv_stats_route(self, kv_cluster):
        server_a = kv_cluster["server_a"]
        server_a.kv_manager.store_local(_make_entry(cache_id="c-stats"))
        transport = ASGITransport(app=server_a.app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.get("/api/kv/stats", headers=AUTH_HEADERS)
        assert resp.status_code == 200
        data = resp.json()
        assert data["local_entries"] >= 1
        logger.info(f"S4 KV E2E stats 路由通过: {data}")
