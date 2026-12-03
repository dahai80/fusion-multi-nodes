# #65: pipeline mode gating — early reject when pipeline_enabled=False; shard role filtering; 404 → upstream_missing →
# FAILED.

from __future__ import annotations

import time
from unittest.mock import AsyncMock

import httpx
import pytest
from httpx import ASGITransport, AsyncClient

from fusion_multi_node.config import ClusterConfig
from fusion_multi_node.master import ClusterMaster, ClusterTask, NodeStatus, ParallelMode, TaskStatus
from fusion_multi_node.master.load_metrics import LoadMetrics
from fusion_multi_node.server.master_server import MasterServer

TEST_TOKEN = "test-cluster-token"
AUTH_HEADERS = {"Authorization": f"Bearer {TEST_TOKEN}"}


def _config(pipeline_enabled: bool = False) -> ClusterConfig:
    cfg = ClusterConfig()
    cfg.set("parallel.pipeline_enabled", pipeline_enabled)
    return cfg


@pytest.fixture
def master_server():
    master = ClusterMaster(heartbeat_timeout=60.0)
    master._cluster_config = _config(False)
    server = MasterServer(master=master, config=_config(False), shared_token=TEST_TOKEN)
    server._approval_manager = None
    return server


@pytest.fixture
def app(master_server):
    return master_server.app


@pytest.fixture
async def client(app):
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


@pytest.mark.asyncio
async def test_pipeline_disabled_rejects_submit(client, master_server):
    # pipeline_enabled=False → submit mode=pipeline returns 400 with an explicit error
    resp = await client.post(
        "/api/tasks/submit",
        json={"name": "t", "mode": "pipeline", "model_name": "big-model"},
        headers=AUTH_HEADERS,
    )
    assert resp.status_code == 400
    assert "pipeline 模式未启用" in resp.json()["detail"]


@pytest.mark.asyncio
async def test_pipeline_enabled_passes_gate(client, master_server):
    master_server._cluster_config = _config(True)
    master_server.master._cluster_config = _config(True)
    # pipeline on + valid shard spec → not blocked at submit (falls through to assign_task
    # scheduling; no ONLINE node → queued). #144: shard spec is now mandatory at submit.
    resp = await client.post(
        "/api/tasks/submit",
        json={
            "name": "t",
            "mode": "pipeline",
            "model_name": "big-model",
            "model_shards": [{"shard_index": 0, "layer_range": [0, 8]}],
            "input_ids": [10, 20, 30, 40],
        },
        headers=AUTH_HEADERS,
    )
    assert resp.status_code != 400


@pytest.mark.asyncio
async def test_pipeline_shard_role_filter():
    # #65: pipeline mode + pipeline_shard_roles=["heavy"] → non-heavy role nodes excluded
    master = ClusterMaster(heartbeat_timeout=60.0)
    master._cluster_config = _config(True)
    from fusion_multi_node.master import NodeInfo

    heavy = NodeInfo(
        node_id="heavy-1", hostname="h", ip_address="10.0.0.1", port=11458, role="heavy", status=NodeStatus.ONLINE
    )
    heavy.available_memory_gb = 64.0
    heavy.total_memory_gb = 64.0
    heavy.max_tasks = 4
    heavy.last_heartbeat = time.time()
    general = NodeInfo(
        node_id="general-1", hostname="g", ip_address="10.0.0.2", port=11458, role="general", status=NodeStatus.ONLINE
    )
    general.available_memory_gb = 64.0
    general.total_memory_gb = 64.0
    general.max_tasks = 4
    general.last_heartbeat = time.time()
    master.nodes["heavy-1"] = heavy
    master.nodes["general-1"] = general
    master.load_router.update_metrics("heavy-1", LoadMetrics(uma_used_ratio=0.5, cpu_percent=50.0, metal_util=0.5))
    master.load_router.update_metrics("general-1", LoadMetrics(uma_used_ratio=0.5, cpu_percent=50.0, metal_util=0.5))
    selected = await master.select_nodes(ParallelMode.PIPELINE, required_memory_gb=1.0, count=1, shard_roles=["heavy"])
    ids = [s.node_id for s in selected]
    assert "heavy-1" in ids
    assert "general-1" not in ids


@pytest.mark.asyncio
async def test_execute_pipeline_step_404_upstream_missing():
    # agent side: /distributed/pipeline_step 404 → returns upstream_missing:True
    from fusion_multi_node.agent.node_agent import AgentConfig, FusionMLXBackend, NodeAgent

    config = AgentConfig(node_id="n1", fusion_mlx_port=11434)
    agent = NodeAgent(config)
    backend = FusionMLXBackend(base_url="http://127.0.0.1:11434", api_key="k")
    req = httpx.Request("POST", "http://x/distributed/pipeline_step")
    err_resp = httpx.Response(404, request=req)
    he = httpx.HTTPStatusError("404", request=req, response=err_resp)
    backend.load_shard = AsyncMock(return_value={"shard_id": "s0", "num_layers": 4})
    backend.pipeline_step = AsyncMock(side_effect=he)
    agent._backend = backend
    result = await agent._execute_pipeline_step(
        {"task_id": "t1", "params": {"model_id": "m", "shard_index": 0, "layer_range": [0, 4], "hidden_states": ""}}
    )
    assert result.get("upstream_missing") is True
    assert "未实现" in result.get("error", "")


@pytest.mark.asyncio
async def test_dispatch_pipeline_upstream_missing_finalizes_failed():
    # master side: _dispatch_to_node returns upstream_missing → _dispatch_pipeline maps to FAILED (non-retryable)
    master = ClusterMaster(heartbeat_timeout=60.0)
    master._cluster_config = _config(True)
    from fusion_multi_node.master import NodeInfo

    node = NodeInfo(
        node_id="n1", hostname="n", ip_address="10.0.0.1", port=11458, role="heavy", status=NodeStatus.ONLINE
    )
    node.available_memory_gb = 64.0
    node.total_memory_gb = 64.0
    node.max_tasks = 4
    node.last_heartbeat = time.time()
    master.nodes["n1"] = node
    task = ClusterTask(
        task_id="t1",
        name="p",
        mode=ParallelMode.PIPELINE,
        model_name="m",
        model_shards=[{"shard_index": 0, "layer_range": [0, 4]}],
        assigned_nodes=["n1"],
        status=TaskStatus.RUNNING,
        created_at=0.0,
        started_at=0.0,
    )
    master.tasks["t1"] = task

    async def fake_dispatch(client, t, nid, snap, token, pipeline_step_params=None):
        return {"task_id": "t1", "error": "上游 /distributed/* 未实现 (fusion-mlx#621)", "upstream_missing": True}

    master._dispatch_to_node = fake_dispatch

    await master._dispatch_pipeline(task, ["n1"], dict(master.nodes), TEST_TOKEN)
    assert master.tasks["t1"].status == TaskStatus.FAILED
    assert "未实现" in master.tasks["t1"].error


@pytest.mark.asyncio
async def test_pipeline_submit_without_shards_rejected_400(client, master_server):
    # #144: mode=pipeline without model_shards was accepted then failed at dispatch
    # ("pipeline_step 缺 model_id 或 layer_range") — now rejected at submit.
    master_server._cluster_config = _config(True)
    master_server.master._cluster_config = _config(True)
    resp = await client.post(
        "/api/tasks/submit",
        json={"name": "t", "mode": "pipeline", "model_name": "big-model"},
        headers=AUTH_HEADERS,
    )
    assert resp.status_code == 400
    assert "model_shards" in resp.json()["detail"]


@pytest.mark.asyncio
async def test_pipeline_submit_missing_model_id_rejected_400(client, master_server):
    master_server._cluster_config = _config(True)
    master_server.master._cluster_config = _config(True)
    resp = await client.post(
        "/api/tasks/submit",
        json={"name": "t", "mode": "pipeline", "model_shards": [{"shard_index": 0, "layer_range": [0, 4]}]},
        headers=AUTH_HEADERS,
    )
    assert resp.status_code == 400
    assert "model_id" in resp.json()["detail"]


@pytest.mark.asyncio
async def test_pipeline_submit_invalid_layer_range_rejected_400(client, master_server):
    master_server._cluster_config = _config(True)
    master_server.master._cluster_config = _config(True)
    for bad in ([4, 4], [8, 4], [0], [0, 4, 8], ["0", 4], [-1, 4]):
        resp = await client.post(
            "/api/tasks/submit",
            json={
                "name": "t",
                "mode": "pipeline",
                "model_name": "m",
                "model_shards": [{"shard_index": 0, "layer_range": bad}],
            },
            headers=AUTH_HEADERS,
        )
        assert resp.status_code == 400, bad
        assert "layer_range" in resp.json()["detail"]


@pytest.mark.asyncio
async def test_pipeline_submit_with_valid_shards_passes_gate(client, master_server):
    master_server._cluster_config = _config(True)
    master_server.master._cluster_config = _config(True)
    resp = await client.post(
        "/api/tasks/submit",
        json={
            "name": "t",
            "mode": "pipeline",
            "model_name": "big-model",
            "model_shards": [
                {"shard_index": 0, "layer_range": [0, 8]},
                {"shard_index": 1, "layer_range": [8, 16]},
            ],
            "input_ids": [10, 20, 30, 40],
        },
        headers=AUTH_HEADERS,
    )
    # no online node → queued (202), NOT a 400 — spec is valid, scheduling is separate
    assert resp.status_code == 202, resp.text
    task_id = resp.json()["task_id"]
    detail = await client.get(f"/api/tasks/{task_id}", headers=AUTH_HEADERS)
    assert detail.status_code == 200
    body = detail.json()
    assert len(body["model_shards"]) == 2
    assert body["model_shards"][0]["layer_range"] == [0, 8]
    # #144: zero candidates → diagnostic on task.error, visible via GET /api/tasks/{id}
    assert "无满足过滤条件的节点" in body["error"]


@pytest.mark.asyncio
async def test_pipeline_submit_without_input_ids_rejected_400(client, master_server):
    # #148: segment 0 requires engine-level input_ids — the master never tokenizes prompts,
    # so a pipeline submit without them would fail upstream with a 400 on the first shard.
    master_server._cluster_config = _config(True)
    master_server.master._cluster_config = _config(True)
    resp = await client.post(
        "/api/tasks/submit",
        json={
            "name": "t",
            "mode": "pipeline",
            "model_name": "big-model",
            "model_shards": [{"shard_index": 0, "layer_range": [0, 8]}],
        },
        headers=AUTH_HEADERS,
    )
    assert resp.status_code == 400
    assert "input_ids" in resp.json()["detail"]


@pytest.mark.asyncio
async def test_pipeline_submit_non_integer_input_ids_rejected_400(client, master_server):
    master_server._cluster_config = _config(True)
    master_server.master._cluster_config = _config(True)
    # #148: pydantic lax mode coerces "10" -> 10 (valid), so only non-coercible
    # entries reach the gate: [] -> 400 (explicit check), others -> 422 (pydantic).
    for bad, status in (([], 400), ([10.5], 422), ("102030", 422)):
        resp = await client.post(
            "/api/tasks/submit",
            json={
                "name": "t",
                "mode": "pipeline",
                "model_name": "big-model",
                "model_shards": [{"shard_index": 0, "layer_range": [0, 8]}],
                "input_ids": bad,
            },
            headers=AUTH_HEADERS,
        )
        assert resp.status_code == status, (bad, resp.status_code)
    resp = await client.post(
        "/api/tasks/submit",
        json={
            "name": "t",
            "mode": "pipeline",
            "model_name": "big-model",
            "model_shards": [{"shard_index": 0, "layer_range": [0, 8]}],
            "input_ids": ["10", 20],
        },
        headers=AUTH_HEADERS,
    )
    assert resp.status_code != 400 and resp.status_code != 422
