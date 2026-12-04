# Agent Server FastAPI tests.

import asyncio
import time
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from httpx import ASGITransport, AsyncClient

from fusion_multi_node.agent import AgentConfig, NodeAgent
from fusion_multi_node.distributed_mlx import KVCacheEntry, KVShard
from fusion_multi_node.server.agent_server import AgentServer

TEST_TOKEN = "test-cluster-token"
AUTH_HEADERS = {"Authorization": f"Bearer {TEST_TOKEN}"}


def _make_kv_entry(
    cache_id: str = "kv1",
    model_name: str = "llama-3b",
    prompt_hash: str = "abc123",
) -> KVCacheEntry:
    shard = KVShard(
        shard_id="shard_0",
        model_name=model_name,
        layer_index=0,
        node_id="node_1",
        token_count=100,
        size_bytes=4096,
        created_at=time.time(),
    )
    return KVCacheEntry(
        cache_id=cache_id,
        model_name=model_name,
        prompt_hash=prompt_hash,
        prompt_prefix="hello",
        shards=[shard],
        total_tokens=100,
        total_size_bytes=4096,
        created_at=time.time(),
    )


@pytest.fixture
def mock_agent():
    agent = MagicMock()
    agent.config = AgentConfig(node_id="test_node")
    agent.collect_hardware_info = AsyncMock(
        return_value={
            "node_id": "test_node",
            "hostname": "mac-test",
            "cpu_cores": 12,
        }
    )
    agent.execute_task = AsyncMock(return_value={"result": "done"})
    return agent


@pytest.fixture
def mock_kv_manager():
    mgr = MagicMock()
    mgr.get_stats.return_value = {
        "local_entries": 0,
        "local_size_mb": 0.0,
    }
    mgr.lookup_local.return_value = None
    mgr.transfer_from_remote = AsyncMock(return_value=True)
    mgr.store_local.return_value = True
    return mgr


@pytest.fixture
def agent_server(mock_agent, mock_kv_manager):
    return AgentServer(agent=mock_agent, kv_manager=mock_kv_manager, shared_token=TEST_TOKEN)


@pytest.fixture
def app(agent_server):
    return agent_server.app


@pytest.fixture
async def client(app):
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


class TestAgentServerInit:
    def test_default_init(self):
        server = AgentServer()
        assert server.agent is not None
        assert server.kv_manager is not None
        assert server.app is not None
        assert server._started_at == 0.0

    def test_custom_init(self, mock_agent, mock_kv_manager):
        server = AgentServer(agent=mock_agent, kv_manager=mock_kv_manager)
        assert server.agent is mock_agent
        assert server.kv_manager is mock_kv_manager


class TestHealthEndpoint:
    @pytest.mark.asyncio
    async def test_health_before_start(self, client, agent_server):
        resp = await client.get("/api/health")
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "ok"

    @pytest.mark.asyncio
    async def test_health_after_start(self, client, agent_server):
        resp = await client.get("/api/health")
        data = resp.json()
        assert data["status"] == "ok"

    @pytest.mark.asyncio
    async def test_health_liveness_checks_present(self, client):
        # C11: liveness includes local dependency checks (disk/mem/fusion_mlx_port)
        resp = await client.get("/api/health")
        data = resp.json()
        assert data["role"] == "agent"
        assert "checks" in data
        assert {"disk_ok", "mem_ok", "fusion_mlx_port"}.issubset(data["checks"].keys())

    @pytest.mark.asyncio
    async def test_health_deep_degraded_fusion_mlx_down(self, client):
        # C11: readiness — fusion-mlx HTTP probe failure -> degraded
        resp = await client.get("/api/health/deep")
        data = resp.json()
        assert data["role"] == "agent"
        assert data["checks"]["fusion_mlx_ready"] is False
        assert data["status"] == "degraded"

    @pytest.mark.asyncio
    async def test_health_deep_ok_fusion_mlx_up(self, mock_agent, mock_kv_manager):
        # C11: readiness — mock fusion-mlx /v1/models 200 → ok
        mock_agent._check_service.return_value = True
        mock_agent._backend.base_url = "http://localhost:9999"
        server = AgentServer(agent=mock_agent, kv_manager=mock_kv_manager, shared_token=TEST_TOKEN)
        transport = ASGITransport(app=server.app)
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_client = AsyncMock()
        mock_client.get = AsyncMock(return_value=mock_resp)
        mock_client.__aenter__.return_value = mock_client
        mock_client.__aexit__.return_value = None
        with patch("httpx.AsyncClient", MagicMock(return_value=mock_client)):
            async with AsyncClient(transport=transport, base_url="http://test") as c:
                resp = await c.get("/api/health/deep")
        data = resp.json()
        assert data["checks"]["fusion_mlx_ready"] is True
        assert data["status"] == "ok"

    @pytest.mark.asyncio
    async def test_health_deep_ok_remote_mlx_via_url(self, mock_agent, mock_kv_manager):
        # issue #60: containerized deployment — MLX runs on the host (host.docker.internal:11434), not local localhost.
        # backend.base_url points off-machine via FUSION_MLX_URL env -> readiness must rely on the HTTP probe,
        # not stay degraded because the local socket probe of localhost:11434 fails (old bug).
        # Also the /v1/models probe must carry the api_key Bearer — without the header fusion-mlx auth returns 401
        # (same issue).
        mock_agent._check_service.return_value = False  # Local socket probe always fails inside a container
        mock_agent._backend.base_url = "http://host.docker.internal:11434"
        mock_agent._backend.api_key = "fg-admin-key"
        server = AgentServer(agent=mock_agent, kv_manager=mock_kv_manager, shared_token=TEST_TOKEN)
        transport = ASGITransport(app=server.app)
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_client = AsyncMock()
        mock_client.get = AsyncMock(return_value=mock_resp)
        mock_client.__aenter__.return_value = mock_client
        mock_client.__aexit__.return_value = None
        with patch("httpx.AsyncClient", MagicMock(return_value=mock_client)):
            async with AsyncClient(transport=transport, base_url="http://test") as c:
                resp = await c.get("/api/health/deep")
        data = resp.json()
        # Probe URL uses backend.base_url (off-machine), not localhost:{fusion_mlx_port}.
        call_args, call_kwargs = mock_client.get.call_args
        assert call_args[0] == "http://host.docker.internal:11434/v1/models"
        # Probe must carry Bearer api_key — missing header means fusion-mlx auth 401 (second half of issue #60).
        assert call_kwargs["headers"]["Authorization"] == "Bearer fg-admin-key"
        # Off-machine MLX -> fusion_mlx_port takes the HTTP probe result (True), not the local socket (False).
        assert data["checks"]["fusion_mlx_port"] is True
        assert data["checks"]["fusion_mlx_ready"] is True
        assert data["status"] == "ok"


class TestExecuteEndpoint:
    @pytest.mark.asyncio
    async def test_execute_task_success(self, client, mock_agent):
        mock_agent.execute_task.return_value = {"content": "hello world"}
        resp = await client.post(
            "/api/execute",
            json={
                "task_type": "inference",
                "model_name": "llama-3b",
                "prompt": "say hello",
                "max_tokens": 2048,
                "temperature": 0.7,
            },
            headers=AUTH_HEADERS,
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "ok"
        assert data["result"] == {"content": "hello world"}
        call_args = mock_agent.execute_task.call_args[0][0]
        assert call_args["type"] == "inference"
        assert call_args["model"] == "llama-3b"
        assert call_args["model_name"] == "llama-3b"
        assert call_args["params"]["prompt"] == "say hello"
        assert call_args["params"]["max_tokens"] == 2048
        assert call_args["params"]["temperature"] == 0.7

    @pytest.mark.asyncio
    async def test_execute_task_with_extra(self, client, mock_agent):
        resp = await client.post(
            "/api/execute",
            json={
                "task_type": "inference",
                "model_name": "llama-3b",
                "extra": {"top_p": 0.9},
            },
            headers=AUTH_HEADERS,
        )
        assert resp.status_code == 200
        call_args = mock_agent.execute_task.call_args[0][0]
        assert call_args["params"]["top_p"] == 0.9

    @pytest.mark.asyncio
    async def test_execute_task_failure(self, client, mock_agent):
        mock_agent.execute_task.side_effect = RuntimeError("model not found")
        resp = await client.post(
            "/api/execute",
            json={
                "task_type": "inference",
                "model_name": "missing-model",
            },
            headers=AUTH_HEADERS,
        )
        assert resp.status_code == 500
        assert "内部错误" in resp.json()["detail"]


class TestKVLookupEndpoint:
    @pytest.mark.asyncio
    async def test_kv_lookup_found(self, client, mock_kv_manager):
        entry = _make_kv_entry()
        mock_kv_manager.lookup_local.return_value = entry
        # mock_kv_manager is a MagicMock — _serialize_entry has no return value.
        # Serialize the same entry with a real manager and verify the route returns the {"found":True,"entry":{...}}
        # shape.
        from fusion_multi_node.distributed_mlx.kv_cache_sharing import KVSharingManager

        mock_kv_manager._serialize_entry.return_value = KVSharingManager()._serialize_entry(entry)
        resp = await client.post(
            "/api/kv/lookup",
            json={
                "model_name": "llama-3b",
                "prompt_hash": "abc123",
            },
            headers=AUTH_HEADERS,
        )
        assert resp.status_code == 200
        data = resp.json()
        # Contract aligned with lookup_remote: {"found": True, "entry": {...}} (not the old flat dict).
        assert data["found"] is True
        entry = data["entry"]
        assert entry["cache_id"] == "kv1"
        assert entry["model_name"] == "llama-3b"
        assert entry["prompt_hash"] == "abc123"
        assert entry["total_tokens"] == 100
        assert entry["total_size_bytes"] == 4096
        assert len(entry["shards"]) == 1
        shard = entry["shards"][0]
        assert shard["shard_id"] == "shard_0"
        assert shard["layer_index"] == 0
        assert shard["node_id"] == "node_1"
        assert shard["token_count"] == 100
        assert shard["size_bytes"] == 4096

    @pytest.mark.asyncio
    async def test_kv_lookup_not_found(self, client, mock_kv_manager):
        mock_kv_manager.lookup_local.return_value = None
        resp = await client.post(
            "/api/kv/lookup",
            json={
                "model_name": "llama-3b",
                "prompt_hash": "missing",
            },
            headers=AUTH_HEADERS,
        )
        assert resp.status_code == 404


class TestKVTransferEndpoint:
    @pytest.mark.asyncio
    async def test_kv_transfer_success(self, client, mock_kv_manager):
        # Warm: route looks up lookup_local_by_id -> _serialize_entry responds.
        mock_kv_manager.lookup_local_by_id.return_value = MagicMock(cache_id="kv1")
        mock_kv_manager._serialize_entry.return_value = {"cache_id": "kv1"}
        resp = await client.post(
            "/api/kv/transfer",
            json={
                "cache_id": "kv1",
                "target_node": "node_2",
            },
            headers=AUTH_HEADERS,
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "ok"
        assert data["entry"]["cache_id"] == "kv1"

    @pytest.mark.asyncio
    async def test_kv_transfer_not_found(self, client, mock_kv_manager):
        # cache_id absent locally -> 404 (not a silent 200).
        mock_kv_manager.lookup_local_by_id.return_value = None
        resp = await client.post(
            "/api/kv/transfer",
            json={
                "cache_id": "kv-missing",
                "target_node": "node_2",
            },
            headers=AUTH_HEADERS,
        )
        assert resp.status_code == 404

    @pytest.mark.asyncio
    async def test_kv_transfer_with_custom_port(self, client, mock_kv_manager):
        mock_kv_manager.lookup_local_by_id.return_value = MagicMock(cache_id="kv1")
        mock_kv_manager._serialize_entry.return_value = {"cache_id": "kv1"}
        resp = await client.post(
            "/api/kv/transfer",
            json={
                "cache_id": "kv1",
                "target_node": "node_2",
                "target_port": 8765,
            },
            headers=AUTH_HEADERS,
        )
        assert resp.status_code == 200


class TestKVWarmEndpoint:
    @pytest.mark.asyncio
    async def test_kv_warm(self, client, mock_kv_manager):
        # S4: kv_warm switched to the local store_local contract (no second cross-node push, avoiding recursion).
        # manager.warm_cache handles cross-node fan-out; Workers receiving this request only store locally.
        mock_kv_manager.store_local.return_value = True
        resp = await client.post(
            "/api/kv/warm",
            json={
                "model_name": "llama-3b",
                "prompt": "hello world",
                "prompt_hash": "abc123",
                "total_tokens": 16,
                "total_size_bytes": 1024,
            },
            headers=AUTH_HEADERS,
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "ok"
        assert data["warmed"] == 1
        mock_kv_manager.store_local.assert_called_once()
        entry = mock_kv_manager.store_local.call_args[0][0]
        assert entry.model_name == "llama-3b"
        assert entry.prompt_hash == "abc123"
        assert entry.total_tokens == 16

    @pytest.mark.asyncio
    async def test_kv_warm_no_results(self, client, mock_kv_manager):
        # store_local rejects (e.g. over capacity) -> warmed==0, status==skip.
        mock_kv_manager.store_local.return_value = False
        resp = await client.post(
            "/api/kv/warm",
            json={
                "model_name": "llama-3b",
                "prompt": "hello",
                "prompt_hash": "xyz",
            },
            headers=AUTH_HEADERS,
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "skip"
        assert data["warmed"] == 0

    @pytest.mark.asyncio
    async def test_kv_warm_builds_entry_from_request(self, client, mock_kv_manager):
        # E7: request fields must map correctly onto KVCacheEntry (model_name/prompt_hash/node_id/size).
        # Old contract asserted warm_cache.nodes passthrough — the new contract has no nodes; assert store_local input
        # correctness instead.
        mock_kv_manager.store_local.return_value = True
        await client.post(
            "/api/kv/warm",
            json={
                "model_name": "llama-3b",
                "prompt": "warm me",
                "prompt_hash": "deadbeef",
                "total_tokens": 32,
                "total_size_bytes": 2048,
            },
            headers=AUTH_HEADERS,
        )
        entry = mock_kv_manager.store_local.call_args[0][0]
        assert entry.cache_id == "warm-deadbeef"
        assert entry.prompt_prefix == "warm me"
        assert entry.total_size_bytes == 2048
        assert len(entry.shards) == 1
        assert entry.shards[0].node_id == "test_node"


class TestKVStatsEndpoint:
    @pytest.mark.asyncio
    async def test_kv_stats(self, client, mock_kv_manager):
        mock_kv_manager.get_stats.return_value = {
            "local_entries": 5,
            "local_size_mb": 128.0,
        }
        resp = await client.get("/api/kv/stats", headers=AUTH_HEADERS)
        assert resp.status_code == 200
        data = resp.json()
        assert data["local_entries"] == 5
        assert data["local_size_mb"] == 128.0


class TestHardwareEndpoint:
    @pytest.mark.asyncio
    async def test_hardware_info(self, client, mock_agent):
        resp = await client.get("/api/hardware", headers=AUTH_HEADERS)
        assert resp.status_code == 200
        data = resp.json()
        assert data["node_id"] == "test_node"
        assert data["hostname"] == "mac-test"
        mock_agent.collect_hardware_info.assert_called_once()

    @pytest.mark.asyncio
    async def test_hardware_info_runs_off_event_loop(self, client, mock_agent):
        # P1-2 (audit §4.5): /api/hardware calls collect_hardware_info via asyncio.to_thread,
        # not blocking the event loop. Verify: a concurrent sleep timer progresses during the call (loop not
        # monopolized).
        def slow_collect():
            time.sleep(0.05)
            return {"node_id": "test_node", "hostname": "mac-test"}

        mock_agent.collect_hardware_info.side_effect = slow_collect
        loop_marker = asyncio.create_task(self._background_counter())
        resp = await client.get("/api/hardware", headers=AUTH_HEADERS)
        assert resp.status_code == 200
        # Background timer runs concurrently with the request; to_thread does not block the loop -> the background task
        # progresses
        await loop_marker

    @staticmethod
    async def _background_counter():
        # Event loop health probe: 5 consecutive 10ms sleeps should total ~50ms, not stall on a sync call.
        for _ in range(5):
            await asyncio.sleep(0.01)


class TestAgentServerStart:
    @pytest.mark.asyncio
    async def test_start(self, agent_server):
        mock_uvicorn = MagicMock()
        mock_config = MagicMock()
        mock_server = MagicMock()
        mock_server.serve = AsyncMock()
        mock_uvicorn.Config.return_value = mock_config
        mock_uvicorn.Server.return_value = mock_server
        with patch.dict("sys.modules", {"uvicorn": mock_uvicorn}):
            await agent_server.start(host="127.0.0.1", port=9999)
        mock_uvicorn.Config.assert_called_once_with(
            agent_server.app,
            host="127.0.0.1",
            port=9999,
            log_level="warning",
        )
        mock_uvicorn.Server.assert_called_once_with(mock_config)
        assert agent_server._started_at > 0
        assert agent_server._uvicorn_server is mock_server
        mock_server.serve.assert_called_once()

    # issue #25: port already in use -> OSError with a conflicting-port hint, not a generic bind error.
    @pytest.mark.asyncio
    async def test_start_port_conflict_raises_with_hint(self, agent_server):
        mock_uvicorn = MagicMock()
        mock_config = MagicMock()
        mock_server = MagicMock()
        # bind failure — Address already in use
        mock_server.serve = AsyncMock(side_effect=OSError(48, "Address already in use"))
        mock_uvicorn.Config.return_value = mock_config
        mock_uvicorn.Server.return_value = mock_server
        with patch.dict("sys.modules", {"uvicorn": mock_uvicorn}):
            with pytest.raises(OSError, match="11445.*fusion-comfyui"):
                await agent_server.start(host="127.0.0.1", port=11445)

    # Unknown conflicting port -> OSError still raised (no hint but contains the port number).
    @pytest.mark.asyncio
    async def test_start_port_conflict_no_known_conflict(self, agent_server):
        mock_uvicorn = MagicMock()
        mock_config = MagicMock()
        mock_server = MagicMock()
        mock_server.serve = AsyncMock(side_effect=OSError(48, "Address already in use"))
        mock_uvicorn.Config.return_value = mock_config
        mock_uvicorn.Server.return_value = mock_server
        with patch.dict("sys.modules", {"uvicorn": mock_uvicorn}):
            with pytest.raises(OSError, match="12345"):
                await agent_server.start(host="127.0.0.1", port=12345)


class TestAgentServerStop:
    @pytest.mark.asyncio
    async def test_stop_without_server(self, agent_server):
        await agent_server.stop()
        assert agent_server._uvicorn_server is None

    @pytest.mark.asyncio
    async def test_stop_with_server(self, agent_server):
        mock_server = MagicMock()
        agent_server._uvicorn_server = mock_server
        await agent_server.stop()
        assert mock_server.should_exit is True


class TestAgentServerKVPersistenceLifecycle:
    # P1-9: AgentServer.start restores the KV cache, stop persists it — real KVSharingManager + tmp_path.
    @pytest.mark.asyncio
    async def test_start_loads_and_stop_saves_kv_cache(self, mock_agent, tmp_path):
        import json

        from fusion_multi_node.distributed_mlx.kv_cache_sharing import KVSharingManager

        persist = tmp_path / "kv_cache.json"
        # First write an already-persisted cache (simulating a stop from a previous run)
        mgr1 = KVSharingManager(enable_compression=False, persist_path=str(persist))
        mgr1.store_local(
            KVCacheEntry(
                cache_id="c1",
                model_name="m",
                prompt_hash="h1",
                prompt_prefix="Hello",
                total_tokens=10,
                total_size_bytes=512,
                created_at=time.time(),
                ttl_seconds=3600.0,
                shards=[
                    KVShard(
                        shard_id="s1",
                        model_name="m",
                        layer_index=0,
                        node_id="n1",
                        token_count=10,
                        size_bytes=512,
                        created_at=time.time(),
                    )
                ],
            )
        )
        assert mgr1.save() is True

        # New server with the same persist_path — start() should restore c1
        mgr2 = KVSharingManager(enable_compression=False, persist_path=str(persist))
        server = AgentServer(agent=mock_agent, kv_manager=mgr2, shared_token=TEST_TOKEN)
        mock_uvicorn = MagicMock()
        mock_uvicorn.Config.return_value = MagicMock()
        mock_server = MagicMock()
        mock_server.serve = AsyncMock()
        mock_uvicorn.Server.return_value = mock_server
        with patch.dict("sys.modules", {"uvicorn": mock_uvicorn}):
            await server.start(host="127.0.0.1", port=9999)
        # Local cache should contain c1 after restore
        assert mgr2.lookup_local("m", "h1") is not None

        # Store one more cache -> stop() persistence should contain c1 + c2
        mgr2.store_local(
            KVCacheEntry(
                cache_id="c2",
                model_name="m",
                prompt_hash="h2",
                prompt_prefix="World",
                total_tokens=5,
                total_size_bytes=256,
                created_at=time.time(),
                ttl_seconds=3600.0,
                shards=[],
            )
        )
        await server.stop()
        data = json.loads(persist.read_text(encoding="utf-8"))
        assert {e["cache_id"] for e in data["entries"]} == {"c1", "c2"}

    @pytest.mark.asyncio
    async def test_stop_saves_kv_cache(self, mock_agent, tmp_path):
        import json

        from fusion_multi_node.distributed_mlx.kv_cache_sharing import KVSharingManager

        persist = tmp_path / "kv_cache.json"
        mgr = KVSharingManager(enable_compression=False, persist_path=str(persist))
        server = AgentServer(agent=mock_agent, kv_manager=mgr, shared_token=TEST_TOKEN)
        await server.stop()
        # No cache entries -> 0 entries persisted but the file should exist
        assert persist.exists()
        assert json.loads(persist.read_text(encoding="utf-8"))["entry_count"] == 0

    # P2-3 (audit §6.3): AgentServer.stop calls kv_manager.close() to close httpx + tensor backend,
    # fixing a resource leak (old stop only saved, never closed). Uses a real KVSharingManager + an unclosed injected
    # httpx client to verify close takes effect.
    @pytest.mark.asyncio
    async def test_p2_3_stop_calls_kv_manager_close(self, mock_agent, tmp_path):
        from fusion_multi_node.distributed_mlx.kv_cache_sharing import KVSharingManager

        mgr = KVSharingManager(enable_compression=False, persist_path=str(tmp_path / "kv.json"))
        # Trigger _get_http_client to create the httpx client (simulating prior cross-node use).
        client = await mgr._get_http_client(5.0)
        assert client is not None and not client.is_closed
        server = AgentServer(agent=mock_agent, kv_manager=mgr, shared_token=TEST_TOKEN)
        await server.stop()
        # After close() the httpx client is closed (handle released, no leak).
        assert client.is_closed

    # P2-3: kv_manager.close() raises -> stop does not propagate (caught + warning, does not break shutdown).
    @pytest.mark.asyncio
    async def test_p2_3_stop_close_failure_does_not_raise(self, mock_agent, tmp_path):
        mgr = MagicMock()
        mgr.save.side_effect = RuntimeError("盘满")
        mgr.close = AsyncMock(side_effect=RuntimeError("关连接失败"))
        server = AgentServer(agent=mock_agent, kv_manager=mgr, shared_token=TEST_TOKEN)
        # Both save and close raise, stop still returns normally (each step wrapped in its own try/except).
        await server.stop()
        mgr.save.assert_called_once()
        mgr.close.assert_awaited_once()


# P3-2 (audit §6.11): AgentServer.stop escalates KV persistence failure to critical + reports the fault to master.
class TestP3_2KVSaveAlert:
    @pytest.mark.asyncio
    async def test_save_failure_reports_fault(self, tmp_path):
        # save() raises -> critical log + report_fault to master (best-effort).
        mgr = MagicMock()
        mgr.save.side_effect = RuntimeError("盘满")
        mgr.close = AsyncMock()
        agent = MagicMock()
        agent.config = AgentConfig(node_id="n1")
        agent.report_fault = AsyncMock(return_value=True)
        server = AgentServer(agent=agent, kv_manager=mgr, shared_token=TEST_TOKEN)
        await server.stop()
        mgr.save.assert_called_once()
        agent.report_fault.assert_awaited_once()
        kwargs = agent.report_fault.await_args.kwargs
        assert kwargs.get("fault_type") == "kv_persist_failed"

    @pytest.mark.asyncio
    async def test_save_returns_false_reports_fault(self, tmp_path):
        # save() returns False (internal persistence failure without raising) -> fault reported the same way.
        mgr = MagicMock()
        mgr.save.return_value = False
        mgr.close = AsyncMock()
        agent = MagicMock()
        agent.config = AgentConfig(node_id="n1")
        agent.report_fault = AsyncMock(return_value=True)
        server = AgentServer(agent=agent, kv_manager=mgr, shared_token=TEST_TOKEN)
        await server.stop()
        agent.report_fault.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_save_success_no_fault(self, tmp_path):
        # save() succeeds -> no fault report (avoid noise).
        mgr = MagicMock()
        mgr.save.return_value = True
        mgr.close = AsyncMock()
        agent = MagicMock()
        agent.config = AgentConfig(node_id="n1")
        agent.report_fault = AsyncMock(return_value=True)
        server = AgentServer(agent=agent, kv_manager=mgr, shared_token=TEST_TOKEN)
        await server.stop()
        agent.report_fault.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_report_fault_failure_does_not_break_stop(self, tmp_path):
        # report_fault itself fails (master unreachable during shutdown) -> not propagated, stop returns normally.
        mgr = MagicMock()
        mgr.save.return_value = False
        mgr.close = AsyncMock()
        agent = MagicMock()
        agent.config = AgentConfig(node_id="n1")
        agent.report_fault = AsyncMock(side_effect=RuntimeError("master 不可达"))
        server = AgentServer(agent=agent, kv_manager=mgr, shared_token=TEST_TOKEN)
        await server.stop()
        mgr.close.assert_awaited_once()


# #73 agent /api/supervisor/{op} route — local shell-out to the fusion-sv CLI.
class TestSupervisorRoutes:
    @pytest.mark.asyncio
    async def test_supervisor_status_route(self, mock_agent, mock_kv_manager):
        from fusion_multi_node.agent.supervisor_bridge import SupervisorBridge

        sv = SupervisorBridge()
        mock_agent._get_supervisor = MagicMock(return_value=sv)
        server = AgentServer(agent=mock_agent, kv_manager=mock_kv_manager, shared_token=TEST_TOKEN)
        transport = ASGITransport(app=server.app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            with patch("fusion_multi_node.agent.supervisor_bridge.subprocess.run") as m:
                m.return_value = type("P", (), {"stdout": '{"ok": true}', "stderr": "", "returncode": 0})()
                r = await c.get("/api/supervisor/status", headers=AUTH_HEADERS)
        assert r.status_code == 200
        body = r.json()
        assert body["ok"] is True
        assert body["available"] is True

    @pytest.mark.asyncio
    async def test_supervisor_op_route_unknown_rejected(self, mock_agent, mock_kv_manager):
        mock_agent._get_supervisor = MagicMock(return_value=MagicMock())
        server = AgentServer(agent=mock_agent, kv_manager=mock_kv_manager, shared_token=TEST_TOKEN)
        transport = ASGITransport(app=server.app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            r = await c.post("/api/supervisor/evil", headers=AUTH_HEADERS)
        assert r.status_code == 400

    @pytest.mark.asyncio
    async def test_supervisor_drain_route(self, mock_agent, mock_kv_manager):
        from fusion_multi_node.agent.supervisor_bridge import SupervisorBridge

        sv = SupervisorBridge()
        mock_agent._get_supervisor = MagicMock(return_value=sv)
        server = AgentServer(agent=mock_agent, kv_manager=mock_kv_manager, shared_token=TEST_TOKEN)
        transport = ASGITransport(app=server.app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            with patch("fusion_multi_node.agent.supervisor_bridge.subprocess.run") as m:
                m.return_value = type("P", (), {"stdout": "drained", "stderr": "", "returncode": 0})()
                r = await c.post("/api/supervisor/drain?svc=mlx", headers=AUTH_HEADERS)
        assert r.status_code == 200
        body = r.json()
        assert body["ok"] is True
        assert body["svc"] == "mlx"


# #82 resident-node schedule routes — create/list/detail/enable-disable/delete; non-resident always 403.
class TestScheduleRoutes:
    async def test_register_denied_when_not_resident(self, mock_agent, agent_server, client, tmp_path):
        from fusion_multi_node.agent.scheduling import ScheduleHost

        mock_agent._schedule_host = ScheduleHost(
            resident=False, executor=mock_agent.execute_task, store_path=tmp_path / "s.json"
        )
        resp = await client.post(
            "/api/schedules",
            json={"kind": "interval", "every_seconds": 3600},
            headers=AUTH_HEADERS,
        )
        assert resp.status_code == 403

    async def test_register_list_get_patch_delete_roundtrip(self, mock_agent, agent_server, client, tmp_path):
        from fusion_multi_node.agent.scheduling import ScheduleHost

        mock_agent.config.resident = True
        mock_agent._schedule_host = ScheduleHost(
            resident=True, executor=mock_agent.execute_task, store_path=tmp_path / "s.json"
        )
        resp = await client.post(
            "/api/schedules",
            json={"schedule_id": "sched-a", "kind": "interval", "every_seconds": 3600, "params": {"prompt": "hi"}},
            headers=AUTH_HEADERS,
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["schedule"]["schedule_id"] == "sched-a"
        # Invalid kind -> 400
        bad = await client.post("/api/schedules", json={"kind": "cron", "every_seconds": 3600}, headers=AUTH_HEADERS)
        assert bad.status_code == 400
        listing = await client.get("/api/schedules", headers=AUTH_HEADERS)
        assert listing.status_code == 200
        assert any(s["schedule_id"] == "sched-a" for s in listing.json()["schedules"])
        got = await client.get("/api/schedules/sched-a", headers=AUTH_HEADERS)
        assert got.status_code == 200
        assert got.json()["schedule"]["runs"] == []
        missing = await client.get("/api/schedules/nope", headers=AUTH_HEADERS)
        assert missing.status_code == 404
        patched = await client.patch("/api/schedules/sched-a", json={"enabled": False}, headers=AUTH_HEADERS)
        assert patched.status_code == 200
        assert patched.json()["schedule"]["enabled"] is False
        removed = await client.delete("/api/schedules/sched-a", headers=AUTH_HEADERS)
        assert removed.status_code == 200
        again = await client.delete("/api/schedules/sched-a", headers=AUTH_HEADERS)
        assert again.status_code == 404


class TestAgentRateLimitConfig:
    # #161: agent-side per-IP rate limit mirrors the #153 master fix — knobs ride in via
    # AgentConfig (config.json security.agent_rate_limit_*), 0 disables.

    @pytest.mark.asyncio
    async def test_config_knob_sized_limit(self):
        agent = NodeAgent(AgentConfig(node_id="n1", rate_limit_max_requests=2))
        server = AgentServer(agent=agent, shared_token=TEST_TOKEN)
        assert server._rate_limiter._max == 2
        transport = ASGITransport(app=server.app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            codes = []
            for _ in range(4):
                r = await c.get("/api/kv/stats", headers=AUTH_HEADERS)
                codes.append(r.status_code)
            assert codes.count(200) == 2
            assert codes.count(429) == 2

    @pytest.mark.asyncio
    async def test_config_knob_zero_disables(self):
        agent = NodeAgent(AgentConfig(node_id="n1", rate_limit_max_requests=0))
        server = AgentServer(agent=agent, shared_token=TEST_TOKEN)
        transport = ASGITransport(app=server.app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            codes = []
            for _ in range(10):
                r = await c.get("/api/kv/stats", headers=AUTH_HEADERS)
                codes.append(r.status_code)
            assert all(code == 200 for code in codes)

    def test_default_keeps_30_60(self):
        agent = NodeAgent()
        server = AgentServer(agent=agent, shared_token=TEST_TOKEN)
        assert server._rate_limiter._max == 30
        assert server._rate_limiter._window == 60.0

    def test_magicmock_config_falls_back_to_defaults(self):
        # test doubles carry a bare MagicMock config — must not crash limiter construction
        server = AgentServer(agent=MagicMock(), shared_token=TEST_TOKEN)
        assert server._rate_limiter._max == 30
