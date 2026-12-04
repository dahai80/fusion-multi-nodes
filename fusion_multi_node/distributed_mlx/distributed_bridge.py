# Distributed MLX distributed compute bridge — wraps the low-level mlx.distributed API.
#
# Provides a unified parallel interface:
# - Pipeline Parallelism: split a large model's layers across multiple nodes
# - Data Parallelism: full copy of the same model loaded on multiple nodes
# - Communication compression (Caveman token compression)
# - MoE model distributed routing
#
# Capability status (2026-08-24 AR audit H1):
# - Data parallelism (DATA): available. Goes through fusion-mlx `/v1/chat/completions` (exists).
# - Pipeline parallelism (PIPELINE): unimplemented; depends on fusion-mlx `/distributed/*` endpoints,
# which do not exist today (upstream issue: dahai80/fusion-mlx#621). Live calls will 404.
# This module keeps the shard/step code skeleton until upstream lands; callers should verify
# endpoint availability or catch RuntimeError first. Activation tensor transport is also missing
# (currently only forwards plain-text prompt, not real activations).

from __future__ import annotations

import asyncio
import logging
import os
import time
from dataclasses import dataclass
from enum import Enum
from typing import Any

import httpx

from fusion_multi_node.utils.auth import sanitize_node_url_part

logger = logging.getLogger(__name__)


# Distributed modes.
class DistMode(Enum):
    PIPELINE = "pipeline"
    DATA = "data"
    TENSOR = "tensor"


# Model shard definition.
@dataclass
class ModelShard:
    shard_id: int
    total_shards: int
    layers: list[int]
    node_id: str
    memory_mb: float = 0.0
    status: str = "pending"


# Distributed inference config.
@dataclass
class DistConfig:
    mode: DistMode = DistMode.PIPELINE
    model_name: str = ""
    num_nodes: int = 1
    shard_strategy: str = "auto"  # auto | uniform | custom
    communication: str = "thunderbolt"  # thunderbolt | ethernet
    caveman_compress: bool = True
    timeout: float = 300.0


# Distributed MLX compute bridge — wraps mlx.distributed communication primitives.
#
# Current implementation is the scheduling layer; it calls fusion-mlx's distributed API over HTTP.
#
class DistributedMLXBridge:
    def __init__(self):
        self._shards: dict[str, list[ModelShard]] = {}
        self._active_pipelines: dict[str, dict[str, Any]] = {}
        self._http_client: httpx.AsyncClient | None = None
        self._max_pipelines = 100
        self._max_shards = 50

    async def _get_http_client(self, timeout: float = 300.0) -> httpx.AsyncClient:
        if self._http_client is None or self._http_client.is_closed:
            self._http_client = httpx.AsyncClient(trust_env=False, timeout=timeout)
        return self._http_client

    async def close(self) -> None:
        if self._http_client and not self._http_client.is_closed:
            await self._http_client.aclose()
            self._http_client = None

    def _cleanup_completed_pipelines(self) -> None:
        completed = [pid for pid, p in self._active_pipelines.items() if p["status"] in ("completed", "failed")]
        for pid in completed:
            del self._active_pipelines[pid]
        if len(self._active_pipelines) > self._max_pipelines:
            oldest = next(iter(self._active_pipelines))
            del self._active_pipelines[oldest]

    # Split a model into shards.
    async def shard_model(
        self,
        model_name: str,
        num_shards: int,
        strategy: str = "auto",
    ) -> list[ModelShard]:
        logger.info(f"模型分片: {model_name} → {num_shards} 片 (策略: {strategy})")

        # Fetch model config
        config = await self._get_model_config(model_name)
        total_layers = config.get("num_hidden_layers", 32)

        # Compute layers per shard
        layers_per_shard = max(1, total_layers // num_shards)
        shards = []

        for i in range(num_shards):
            start = i * layers_per_shard
            end = start + layers_per_shard if i < num_shards - 1 else total_layers
            shard = ModelShard(
                shard_id=i,
                total_shards=num_shards,
                layers=list(range(start, end)),
                node_id="",
                memory_mb=config.get("memory_mb", 0) / num_shards,
                status="pending",
            )
            shards.append(shard)

        self._shards[model_name] = shards
        if len(self._shards) > self._max_shards:
            oldest = next(iter(self._shards))
            del self._shards[oldest]
        logger.info(f"分片完成: {total_layers} 层 → {num_shards} 片 ({layers_per_shard} 层/片)")
        return shards

    # Load a model shard on the given node.
    async def load_shard(
        self,
        model_name: str,
        shard_id: int,
        node_id: str,
        #130: fusion-mlx actually defaults to 11434 (11432 is fusion-gateway)
        fusion_mlx_port: int = 11434,
    ) -> bool:
        shards = self._shards.get(model_name, [])
        if shard_id >= len(shards):
            logger.error(f"分片索引越界: {shard_id}/{len(shards)}")
            return False

        shard = shards[shard_id]
        shard.node_id = node_id

        try:
            payload = {
                "model": model_name,
                "shard_id": shard_id,
                "total_shards": shard.total_shards,
                "layers": shard.layers,
                "mode": "pipeline",
            }

            safe_node = sanitize_node_url_part(node_id)
            client = await self._get_http_client(300.0)
            resp = await client.post(
                f"http://{safe_node}:{fusion_mlx_port}/distributed/load_shard",
                json=payload,
            )
            if resp.status_code == 200:
                shard.status = "loaded"
                logger.info(f"分片加载成功: {model_name}[{shard_id}] @ {node_id}")
                return True
            else:
                logger.error(f"分片加载失败: {resp.text}")
                return False
        except Exception as e:
            logger.error(f"分片加载异常: {e}")
            shard.status = "failed"
            return False

    # Pipeline parallel inference.
    async def pipeline_inference(
        self,
        model_name: str,
        prompt: str,
        node_chain: list[str],
        #130: fusion-mlx actually defaults to 11434 (11432 is fusion-gateway)
        fusion_mlx_port: int = 11434,
    ) -> dict[str, Any]:
        pipeline_id = f"pipe_{model_name}_{len(self._active_pipelines)}"
        self._active_pipelines[pipeline_id] = {
            "model": model_name,
            "nodes": node_chain,
            "status": "running",
            "started_at": time.time(),
        }

        logger.info(f"流水线推理: {pipeline_id} ({len(node_chain)} 节点)")

        current_input = prompt
        client = await self._get_http_client(300.0)

        for i, node_id in enumerate(node_chain):
            payload = {
                "model": model_name,
                "input": current_input,
                "pipeline_id": pipeline_id,
                "shard_id": i,
                "total_shards": len(node_chain),
                "mode": "pipeline",
            }

            try:
                safe_node = sanitize_node_url_part(node_id)
                resp = await client.post(
                    f"http://{safe_node}:{fusion_mlx_port}/distributed/pipeline_step",
                    json=payload,
                )
                resp.raise_for_status()
                data = resp.json()
                current_input = data.get("output", current_input)
                logger.debug(f"流水线步骤 {i + 1}/{len(node_chain)} 完成 @ {node_id}")
            except Exception as e:
                logger.error(f"流水线步骤 {i + 1} 失败: {e}")
                self._active_pipelines[pipeline_id]["status"] = "failed"
                return {"error": "流水线步骤执行失败", "pipeline_id": pipeline_id}

        # H1 PIPELINE emits tokens — decode the final segment hidden_states via lm_head.
        # Upstream /distributed/decode (#630) not landed → 404; fallback returns hidden states + undecoded flag.
        final_shard_id = len(node_chain) - 1
        decoded_output = current_input
        decoded = False
        try:
            safe_final = sanitize_node_url_part(node_chain[-1])
            dec_resp = await client.post(
                f"http://{safe_final}:{fusion_mlx_port}/distributed/decode",
                json={"shard_id": final_shard_id, "hidden_states": current_input, "max_tokens": 1},
            )
            if dec_resp.status_code == 200:
                decoded_output = dec_resp.json().get("output", current_input)
                decoded = True
            else:
                logger.warning(f"H1 decode 端点未就绪 (HTTP {dec_resp.status_code}), 返隐藏状态 — 上游 #630 待落地")
        except Exception as e:
            logger.warning(f"H1 decode 调用失败: {e}, 返隐藏状态 — 上游 #630 待落地")

        self._active_pipelines[pipeline_id]["status"] = "completed"
        self._cleanup_completed_pipelines()
        return {
            "pipeline_id": pipeline_id,
            "output": decoded_output,
            "decoded": decoded,
            "nodes": len(node_chain),
        }

    # Data parallel inference — load-aware assignment.
    #
    # Prefers the node with the fewest active tasks instead of naive round-robin.
    #
    async def data_parallel_inference(
        self,
        model_name: str,
        prompts: list[str],
        nodes: list[str],
        #130: fusion-mlx actually defaults to 11434 (11432 is fusion-gateway)
        fusion_mlx_port: int = 11434,
    ) -> list[dict[str, Any]]:
        load: dict[str, int] = dict.fromkeys(nodes, 0)
        tasks: list[asyncio.Task] = []
        assigned: list[str] = []

        for prompt in prompts:
            min_node = min(load, key=load.get)
            load[min_node] += 1
            assigned.append(min_node)
            tasks.append(asyncio.create_task(self._single_inference(min_node, model_name, prompt, fusion_mlx_port)))

        results = await asyncio.gather(*tasks, return_exceptions=True)

        processed = []
        for node_id, r in zip(assigned, results):
            if isinstance(r, Exception):
                logger.error(f"数据并行推理失败 @ 节点 {node_id}: {type(r).__name__}: {r}")
                processed.append({"node_id": node_id, "error": f"推理执行失败: {r}"})
            else:
                processed.append(r)

        ok_count = sum(1 for r in processed if "error" not in r)
        logger.info(f"数据并行推理完成: {len(prompts)} 请求 → {len(nodes)} 节点, 成功={ok_count}, 分配: {load}")
        return processed

    # Single-node inference.
    async def _single_inference(
        self,
        node_id: str,
        model_name: str,
        prompt: str,
        port: int,
    ) -> dict[str, Any]:
        payload = {
            "model": model_name,
            "messages": [{"role": "user", "content": prompt}],
            "max_tokens": 4096,
        }
        safe_node = sanitize_node_url_part(node_id)
        client = await self._get_http_client(300.0)
        resp = await client.post(
            f"http://{safe_node}:{port}/v1/chat/completions",
            json=payload,
        )
        resp.raise_for_status()
        data = resp.json()
        try:
            choices = data["choices"]
            content = choices[0]["message"]["content"]
        except (KeyError, IndexError, TypeError) as e:
            raise RuntimeError(
                f"节点 {node_id} 返回非 OpenAI chat 格式 (缺 choices[0].message.content): {str(data)[:200]}"
            ) from e
        return {
            "node_id": node_id,
            "content": content,
            "usage": data.get("usage", {}),
        }

    # Fetch model config (via fusion-mlx API).
    #
    # Raise on failure, no silent default fallback — a wrong layer count would silently corrupt production.
    #
    async def _get_model_config(self, model_name: str) -> dict[str, Any]:
        client = await self._get_http_client(10.0)
        _mlx_base = os.environ.get("FUSION_MLX_URL") or "http://localhost:11434"  #130
        try:
            resp = await client.get(f"{_mlx_base}/v1/models/{model_name}")
        except Exception as e:
            raise RuntimeError(f"获取模型配置失败({model_name}): fusion-mlx 不可达: {e}") from e
        if resp.status_code != 200:
            raise RuntimeError(f"获取模型配置失败({model_name}): fusion-mlx 返回 {resp.status_code}: {resp.text[:200]}")
        return resp.json()

    # Sync model weights across nodes.
    async def sync_weights(
        self,
        model_name: str,
        source_node: str,
        target_nodes: list[str],
        port: int = 11432,
    ) -> bool:
        success = True
        client = await self._get_http_client(600.0)
        for target in target_nodes:
            try:
                payload = {
                    "model": model_name,
                    "source": source_node,
                    "target": target,
                }
                safe_source = sanitize_node_url_part(source_node)
                resp = await client.post(
                    f"http://{safe_source}:{port}/distributed/sync_weights",
                    json=payload,
                )
                if resp.status_code != 200:
                    success = False
                    logger.error(f"权重同步失败: {source_node} → {target}")
            except Exception as e:
                success = False
                logger.error(f"权重同步异常: {e}")
        return success
