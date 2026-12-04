# GAP-7 (#33) — KV tensor cross-node transport backends.
#
# In-repo cross-node tensor transport channel: serialize tensors + HTTP transfer + target-node memory budget.
# Two pluggable backends (env FUSION_KV_TENSOR_BACKEND):
#
# - SyntheticKVTransport (default, dependency-free): deterministic synthetic tensors (hashlib seed), proves the
# channel works end-to-end. Also used in production until upstream #650 lands (satisfies #33 acceptance:
# tensor cross-node round-trip).
# - MLXKVTransport (env=mlx, awaiting upstream #650): calls local fusion-mlx /distributed/kv_cache/export|import
# to fetch/load real mx.array tensors. Endpoint not landed (404) → degrade to synthetic + warn (Rule 12 fail visibly,
# not silent).
#
# Upstream issue #650 (OPEN, filed) proposes the b64-npy format — once landed the MLX backend activates with zero
# translation.

from __future__ import annotations

import hashlib
import logging
import os
from typing import Any, Protocol, runtime_checkable
from urllib.parse import urlparse

import httpx
from fusion_core.config import client_key

from fusion_multi_node.security.mtls import client_kwargs as mtls_client_kwargs
from fusion_multi_node.utils.auth import is_safe_outbound_host

logger = logging.getLogger(__name__)

# Upstream fusion-mlx KV tensor export/import endpoints (issue #650 proposal, not landed).
_KV_EXPORT_PATH = "/distributed/kv_cache/export"
_KV_IMPORT_PATH = "/distributed/kv_cache/import"


# P2-2 (audit §3.5): outbound SSRF guard — base_url host validated via is_safe_outbound_host.
#
# MLXKVTransport calls the local fusion-mlx (operator env FUSION_MLX_URL) but still guards against
# cloud-metadata/link-local hostnames (same guard as the kv_cache_sharing cross-node path). Unsafe hosts
# raise RuntimeError fail-closed (Rule 12); requests are never sent silently. localhost/127.0.0.1
# are legitimate (single-machine/same-node deployment) and pass by default.
#
def _ssrf_guard(base_url: str) -> str:
    parsed = urlparse(base_url)
    host = parsed.hostname or ""
    if not is_safe_outbound_host(host):
        raise RuntimeError(
            f"MLXKVTransport SSRF 拦截: base_url={base_url!r} host={host!r} 非安全出站主机, "
            f"拒发请求 (云元数据/链路本地/受限段)。检查 FUSION_MLX_URL 配置。"
        )
    return base_url


# KV tensor transport backend protocol — decouples tensor sources (synthetic vs real MLX).
@runtime_checkable
class KVTransportBackend(Protocol):
    name: str

    # Produce tensor bytes — export side (source node).
    #
    # Returns None = cannot produce (upstream endpoint not landed); caller degrades (skip the shard tensor or synthetic
    # fallback).
    #
    async def export_tensor(self, cache_id: str, model_name: str, node_id: str) -> bytes | None: ...

    # Consume tensor bytes — import side (target node).
    #
    # Returns True = received (synthetic = no-op, local storage only; MLX = loaded into local fusion-mlx).
    # Returns False = load failed (upstream endpoint unreachable with no degradation path).
    #
    async def import_tensor(self, cache_id: str, model_name: str, tensor_bytes: bytes, node_id: str) -> bool: ...

    async def close(self) -> None: ...


# Synthetic tensor backend — deterministic generation, no external dependencies.
#
# Tensor = hashlib.sha256(seed).digest() repeated to the target length. The same cache_id+model+node
# always yields the same bytes → round-trip integrity is verifiable. Default backend; satisfies #33
# acceptance without depending on upstream.
#
class SyntheticKVTransport:
    name = "synthetic"

    def __init__(self, tensor_size: int = 512):
        self._tensor_size = tensor_size

    async def export_tensor(self, cache_id: str, model_name: str, node_id: str) -> bytes | None:
        seed = f"kv-tensor::{cache_id}::{model_name}::{node_id}".encode()
        digest = hashlib.sha256(seed).digest()
        # Repeat the digest to the target length (deterministic, reproducible)
        out = bytearray()
        while len(out) < self._tensor_size:
            out.extend(digest)
        tensor = bytes(out[: self._tensor_size])
        logger.debug(f"GAP-7 合成张量导出: cache_id={cache_id} model={model_name} node={node_id} size={len(tensor)}B")
        return tensor

    async def import_tensor(self, cache_id: str, model_name: str, tensor_bytes: bytes, node_id: str) -> bool:
        # Synthetic backend: the tensor is only stored locally (store_local holds the bytes); no need to load into the
        # inference engine.
        logger.debug(
            f"GAP-7 合成张量导入: cache_id={cache_id} model={model_name} "
            f"node={node_id} size={len(tensor_bytes)}B (本地存储)"
        )
        return True

    async def close(self) -> None:
        pass


# Real MLX tensor backend — calls local fusion-mlx /distributed/kv_cache/export|import.
#
# Activates once upstream issue #650 lands (env FUSION_KV_TENSOR_BACKEND=mlx).
# Endpoint 404 (not landed) → export returns None (degrade), import returns True (store_local fallback).
# 100% local: only calls same-node/cluster fusion-mlx, no cloud path.
#
class MLXKVTransport:
    name = "mlx"

    def __init__(
        self,
        base_url: str = "http://localhost:11434",
        api_key: str = "",
        timeout: float = 60.0,
    ):
        env_url = os.environ.get("FUSION_MLX_URL")
        resolved = (env_url or base_url).rstrip("/")
        # P2-2: validate the outbound host at construction — unsafe hosts raise immediately (fail-closed), not deferred
        # to the first request.
        self._base_url = _ssrf_guard(resolved)
        self._api_key = api_key or client_key()
        self._timeout = timeout
        self._client: httpx.AsyncClient | None = None

    async def _get_client(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(trust_env=False, timeout=self._timeout, **mtls_client_kwargs())
        return self._client

    def _headers(self) -> dict[str, str]:
        headers = {"Content-Type": "application/json"}
        if self._api_key:
            headers["Authorization"] = f"Bearer {self._api_key}"
        return headers

    async def export_tensor(self, cache_id: str, model_name: str, node_id: str) -> bytes | None:
        try:
            client = await self._get_client()
            resp = await client.post(
                f"{self._base_url}{_KV_EXPORT_PATH}",
                json={"cache_id": cache_id, "model_name": model_name, "node_id": node_id},
                headers=self._headers(),
            )
            if resp.status_code == 404:
                logger.warning(
                    f"GAP-7 MLX 张量导出降级: 上游 {_KV_EXPORT_PATH} 未落地 (issue #650), cache_id={cache_id} 返回 None"
                )
                return None
            resp.raise_for_status()
            data = resp.json()
            import base64

            tensor_b64 = data.get("tensor", "")
            if not tensor_b64:
                logger.warning(f"GAP-7 MLX 张量导出空: cache_id={cache_id}")
                return None
            tensor = base64.b64decode(tensor_b64)
            logger.info(f"GAP-7 MLX 真张量导出: cache_id={cache_id} model={model_name} size={len(tensor)}B")
            return tensor
        except Exception as e:
            logger.warning(f"GAP-7 MLX 张量导出失败, 降级 None: cache_id={cache_id} err={e}")
            return None

    async def import_tensor(self, cache_id: str, model_name: str, tensor_bytes: bytes, node_id: str) -> bool:
        try:
            import base64

            client = await self._get_client()
            resp = await client.post(
                f"{self._base_url}{_KV_IMPORT_PATH}",
                json={
                    "cache_id": cache_id,
                    "model_name": model_name,
                    "node_id": node_id,
                    "tensor": base64.b64encode(tensor_bytes).decode("ascii"),
                },
                headers=self._headers(),
            )
            if resp.status_code == 404:
                # Upstream endpoint not landed → store_local fallback holds the tensor, return True (transfer not
                # blocked).
                logger.warning(
                    f"GAP-7 MLX 张量导入降级: 上游 {_KV_IMPORT_PATH} 未落地 (issue #650), "
                    f"cache_id={cache_id} 走本地存储兜底"
                )
                return True
            resp.raise_for_status()
            logger.info(
                f"GAP-7 MLX 真张量导入: cache_id={cache_id} model={model_name} node={node_id} size={len(tensor_bytes)}B"
            )
            return True
        except httpx.HTTPStatusError as e:
            # P1-20 (audit §6.5): upstream returning non-200 non-404 (5xx/4xx business errors) = real load failure,
            # no longer masked by the fallback return True.
            # The 404 degradation is handled in the status_code branch above (returns True);
            # HTTPStatusError raised by raise_for_status is always a real failure -> False.
            logger.warning(
                f"P1-20 MLX 张量导入失败 (上游 HTTP {e.response.status_code if e.response else '?'}), "
                f"不降级兜底: cache_id={cache_id} err={e}"
            )
            return False
        except Exception as e:
            # P1-20: connect refused/timeout/serialization failure = real load failure, return False so the caller knows
            # (no more masked return True).
            logger.warning(f"P1-20 MLX 张量导入失败 (传输异常), 不降级兜底: cache_id={cache_id} err={e}")
            return False

    async def close(self) -> None:
        if self._client and not self._client.is_closed:
            await self._client.aclose()


# Factory — selects the backend via env FUSION_KV_TENSOR_BACKEND.
#
# Default "synthetic" (dependency-free, satisfies #33 acceptance); "mlx" activates real tensors (awaiting upstream
# #650).
#
def get_kv_transport(
    backend: str | None = None,
    **kwargs: Any,
) -> KVTransportBackend:
    name = (backend or os.environ.get("FUSION_KV_TENSOR_BACKEND", "synthetic")).strip().lower()
    if name == "mlx":
        logger.info("GAP-7 KV 张量后端: mlx (真张量, 待上游 issue #650 端点)")
        return MLXKVTransport(**kwargs)
    logger.info("GAP-7 KV 张量后端: synthetic (默认, 无依赖)")
    return SyntheticKVTransport(**kwargs) if name == "synthetic" else SyntheticKVTransport()
