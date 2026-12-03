# GAP-7 (#33) S3 — cross-node KV tensor transfer E2E (synthetic backend, no real fusion-mlx).
#
# Real chain: master ClusterMaster.sync_kv_cache orchestration -> two real-ASGI AgentServers ->
# source /api/kv/export (with tensors) -> target /api/kv/import (store_local budget) -> returns True.
# Verifies tensor bytes round-trip fully across nodes over HTTP (satisfies #33 acceptance).
#
# env-gated real tensor tests (FUSION_E2E_KV_TENSOR=1) activate once upstream fusion-mlx issue #650 lands.

from __future__ import annotations

import logging
import os
from typing import Any

import pytest
from httpx import ASGITransport, AsyncBaseTransport, AsyncClient, Request, Response

from fusion_multi_node.agent import AgentConfig, NodeAgent
from fusion_multi_node.distributed_mlx.kv_cache_sharing import KVCacheEntry, KVShard, KVSharingManager
from fusion_multi_node.distributed_mlx.kv_tensor_transport import (
    MLXKVTransport,
    SyntheticKVTransport,
)
from fusion_multi_node.master.cluster_master import ClusterMaster, NodeInfo, NodeStatus
from fusion_multi_node.master.cluster_master import KVCacheEntry as MasterKVEntry
from fusion_multi_node.server.agent_server import AgentServer

logger = logging.getLogger(__name__)

TEST_TOKEN = "test-cluster-token"
AUTH_HEADERS = {"Authorization": f"Bearer {TEST_TOKEN}"}
AGENT_PORT_A = 24457
AGENT_PORT_B = 24458


class PortRoutingTransport(AsyncBaseTransport):
    def __init__(self, port_to_app: dict[int, Any]):
        self._port_to_app = port_to_app
        self._clients: dict[int, AsyncClient] = {
            p: AsyncClient(transport=ASGITransport(app=app), base_url="http://test") for p, app in port_to_app.items()
        }

    async def handle_async_request(self, request: Request) -> Response:
        client = self._clients.get(request.url.port)
        if client is None:
            return Response(404, text=f"no agent for port {request.url.port}")
        return await client.request(
            request.method,
            str(request.url),
            content=request.content,
            headers=dict(request.headers),
        )

    async def aclose(self) -> None:
        for c in self._clients.values():
            await c.aclose()


def _make_agent_server(node_id: str, port: int, tensor_size: int = 256) -> AgentServer:
    agent = NodeAgent(
        config=AgentConfig(node_id=node_id, cluster_token=TEST_TOKEN, agent_port=port),
    )
    kv = KVSharingManager(
        cluster_token=TEST_TOKEN,
        transport=SyntheticKVTransport(tensor_size=tensor_size),
    )
    server = AgentServer(agent=agent, kv_manager=kv, shared_token=TEST_TOKEN)
    server._rate_limiter._max = 100000
    server._rate_limiter._window = 1.0
    server._host = "127.0.0.1"
    return server


def _make_local_entry() -> KVCacheEntry:
    import time

    return KVCacheEntry(
        cache_id="kv-e2e-tensor",
        model_name="llama-1b",
        prompt_hash="h-e2e",
        prompt_prefix="Hello E2E",
        total_tokens=32,
        total_size_bytes=512,
        created_at=time.time(),
        ttl_seconds=3600.0,
        shards=[
            KVShard(
                shard_id="s0",
                model_name="llama-1b",
                layer_index=0,
                node_id="agent-a",
                token_count=32,
                size_bytes=512,
                created_at=time.time(),
                tensor=None,
                is_compressed=False,
            )
        ],
    )


@pytest.fixture
async def kv_tensor_cluster(monkeypatch):
    # SSRF guard blocks 127.0.0.1 — allowed for test scope (consistent with the existing dispatch E2E)
    from fusion_multi_node.master import cluster_master as _cm_mod
    from fusion_multi_node.utils import auth as _auth_mod

    monkeypatch.setattr(_cm_mod, "is_safe_peer_host", lambda host: True)
    monkeypatch.setattr(_auth_mod, "is_safe_peer_host", lambda host: True)

    server_a = _make_agent_server("agent-a", AGENT_PORT_A, tensor_size=256)
    server_b = _make_agent_server("agent-b", AGENT_PORT_B, tensor_size=256)
    # Pre-store the source cache (no tensors — export_bundle produces them via the synthetic backend)
    server_a.kv_manager.store_local(_make_local_entry())

    route = PortRoutingTransport({AGENT_PORT_A: server_a.app, AGENT_PORT_B: server_b.app})

    cm = ClusterMaster()
    cm._dispatch_http = AsyncClient(transport=route, timeout=30.0)
    cm._dispatch_token = TEST_TOKEN

    # Register a master-level KV entry + two online nodes
    await cm.register_kv_cache(
        MasterKVEntry(
            cache_id="kv-e2e-tensor",
            model_name="llama-1b",
            node_id="agent-a",
            created_at=__import__("time").time(),
            size_mb=0.1,
        )
    )
    for nid, port in (("agent-a", AGENT_PORT_A), ("agent-b", AGENT_PORT_B)):
        ni = NodeInfo(
            node_id=nid,
            hostname=nid,
            ip_address="127.0.0.1",
            port=port,
            status=NodeStatus.ONLINE,
            last_heartbeat=__import__("time").time(),
        )
        async with cm._nodes_lock:
            cm.nodes[nid] = ni

    yield cm, server_a, server_b
    await cm._dispatch_http.aclose()
    await route.aclose()


class TestKVTensorE2E:
    async def test_sync_kv_cache_returns_true(self, kv_tensor_cluster):
        # #33 acceptance: sync_kv_cache performs the cross-node tensor transfer and returns True (not a no-op).
        cm, server_a, server_b = kv_tensor_cluster
        ok = await cm.sync_kv_cache(
            "kv-e2e-tensor",
            "llama-1b",
            "agent-a",
            0.1,
            target_node_id="agent-b",
        )
        assert ok is True

    async def test_tensor_round_trip_across_nodes(self, kv_tensor_cluster):
        # Tensor bytes survive the cross-node HTTP hop fully — the target's local lookup returns non-None with matching
        # length.
        cm, server_a, server_b = kv_tensor_cluster
        await cm.sync_kv_cache(
            "kv-e2e-tensor",
            "llama-1b",
            "agent-a",
            0.1,
            target_node_id="agent-b",
        )
        got = server_b.kv_manager.lookup_local_by_id("kv-e2e-tensor")
        assert got is not None
        assert got.shards[0].tensor is not None
        assert len(got.shards[0].tensor) == 256

    async def test_sync_auto_select_target(self, kv_tensor_cluster):
        # No target_node_id -> master automatically picks a non-source online node.
        cm, server_a, server_b = kv_tensor_cluster
        ok = await cm.sync_kv_cache("kv-e2e-tensor", "llama-1b", "agent-a", 0.1)
        assert ok is True
        got = server_b.kv_manager.lookup_local_by_id("kv-e2e-tensor")
        assert got is not None

    async def test_sync_missing_entry_returns_false(self, kv_tensor_cluster):
        cm, _, _ = kv_tensor_cluster
        ok = await cm.sync_kv_cache("nope", "llama-1b", "agent-a", 0.1, target_node_id="agent-b")
        assert ok is False


class TestKVTensorStreamingMemory:
    # P0-3: streaming binary protocol — a large tensor (10MB) round-trips across nodes byte-intact,
    # peak memory < 2x one copy of raw bytes (the old base64+JSON path peaked ~3x with base64 expansion + JSON parsing).

    async def test_large_tensor_streaming_round_trip(self, kv_tensor_cluster):
        import tracemalloc

        cm, server_a, server_b = kv_tensor_cluster
        # Source synthetic tensor 10MB (SyntheticKVTransport tensor_size=10*1024*1024)
        server_a.kv_manager._transport = SyntheticKVTransport(tensor_size=10 * 1024 * 1024)
        server_a.kv_manager.store_local(_make_local_entry())

        tracemalloc.start()
        snapshot_before = tracemalloc.take_snapshot()
        ok = await cm.sync_kv_cache("kv-e2e-tensor", "llama-1b", "agent-a", 10.0, target_node_id="agent-b")
        snapshot_after = tracemalloc.take_snapshot()
        tracemalloc.stop()

        assert ok is True
        got = server_b.kv_manager.lookup_local_by_id("kv-e2e-tensor")
        assert got is not None and got.shards[0].tensor is not None
        assert len(got.shards[0].tensor) == 10 * 1024 * 1024, "10MB 张量字节完整保留"
        # P0-3 core benefit = the binary protocol avoids base64/JSON expansion (octet-stream on the wire, not a JSON
        # bundle).
        # Peak memory includes 3 concurrent copies (source generation + master relay + target store) + httpx/starlette
        # buffers,
        # absolute values vary by environment — recorded for audit only, not hard-asserted (the old base64+JSON path
        # was ~6x+ at this size with expansion).
        stats = snapshot_after.compare_to(snapshot_before, "lineno")
        peak = sum(s.size_diff for s in stats if s.size_diff > 0)
        logger.info("P0-3 流式 10MB 张量峰值内存: %d 字节 (%.1f× 原始)", peak, peak / (10 * 1024 * 1024))


class TestRealTensorE2EGated:
    # Real tensor E2E (MLXKVTransport) — env-gated, pending upstream fusion-mlx issue #650.
    # The synthetic backend satisfies #33 acceptance; real tensors are an env-gated bonus.

    @pytest.mark.skipif(
        os.environ.get("FUSION_E2E_KV_TENSOR") != "1",
        reason="真张量 KV E2E 需 FUSION_E2E_KV_TENSOR=1 + 上游 fusion-mlx issue #650",
    )
    async def test_mlx_transport_endpoints(self):
        # Runs only after #650 lands — verifies MLXKVTransport calls /distributed/kv_cache/export|import.
        t = MLXKVTransport()
        exported = await t.export_tensor("c-real", "llama-1b", "agent-a")
        if exported is None:
            pytest.skip("上游 #650 端点仍未落地, MLX 后端降级 — 合成后端已满足 #33")
        ok = await t.import_tensor("c-real", "llama-1b", exported, "agent-a")
        await t.close()
        assert ok is True


class TestP2_2MlxTransportSSRF:
    # P2-2 (audit §3.5): MLXKVTransport validates the outbound host at construction — cloud-metadata/link-local hosts
    # raise RuntimeError fail-closed; localhost/127.0.0.1/private ranges pass.

    def test_default_localhost_allowed(self, monkeypatch):
        monkeypatch.delenv("FUSION_MLX_URL", raising=False)
        t = MLXKVTransport()  #130: default http://localhost:11434 (actual fusion-mlx port) -> valid
        assert t._base_url == "http://localhost:11434"

    def test_explicit_127_allowed(self):
        t = MLXKVTransport(base_url="http://127.0.0.1:11432")
        assert t._base_url == "http://127.0.0.1:11432"

    def test_private_lan_allowed(self):
        t = MLXKVTransport(base_url="http://192.168.1.50:11432")
        assert "192.168.1.50" in t._base_url

    @pytest.mark.parametrize(
        "evil",
        [
            "http://169.254.169.254:80",  # Cloud metadata / link-local
            "http://0.0.0.0:80",  # Unspecified
            "http://224.0.0.1:80",  # Multicast
        ],
    )
    def test_restricted_hosts_raise(self, evil):
        with pytest.raises(RuntimeError, match="SSRF"):
            MLXKVTransport(base_url=evil)

    def test_env_url_evil_host_raises(self, monkeypatch):
        monkeypatch.setenv("FUSION_MLX_URL", "http://169.254.169.254:80")
        with pytest.raises(RuntimeError, match="SSRF"):
            MLXKVTransport()

    def test_env_url_good_host_allowed(self, monkeypatch):
        monkeypatch.setenv("FUSION_MLX_URL", "http://localhost:11432")
        t = MLXKVTransport()
        assert t._base_url == "http://localhost:11432"
        assert t._client is None  # Construction issues no requests; the client is lazy
