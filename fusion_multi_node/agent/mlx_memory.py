# fusion-mlx Metal VRAM collection — scrapes MLX active memory via GET /v1/health.
#
# issue #64: Apple Silicon unified memory has no discrete VRAM; real GPU/Metal usage must be derived from the backend's
# mx.metal.get_active_memory(). multi-nodes does not pull in the mlx dependency (not a declared dependency), instead
# going through local loopback HTTP to scrape the memory block returned by fusion-mlx /v1/health.

from __future__ import annotations

import logging
from typing import Any

import httpx

logger = logging.getLogger(__name__)

_GB = 1024**3


# Scrape the fusion-mlx /v1/health memory block, returns {active_gb, cache_gb, peak_gb, total_gb, oom_risk}.
#
# Offline safe: connection error/timeout/non-200 always returns None (caller falls back to 0.0, heartbeat unaffected).
# Empty api_key → no Authorization header sent (anonymous probe, compatible with backends without auth).
#
async def fetch_mlx_memory(base_url: str, api_key: str = "", timeout: float = 2.0) -> dict[str, Any] | None:
    url = f"{base_url.rstrip('/')}/v1/health"
    headers: dict[str, str] = {}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    try:
        async with httpx.AsyncClient(trust_env=False, timeout=timeout) as client:
            resp = await client.get(url, headers=headers)
            if resp.status_code != 200:
                logger.debug(f"fetch_mlx_memory 非 200: status={resp.status_code} url={url}")
                return None
            data = resp.json()
        mem = data.get("memory") if isinstance(data, dict) else None
        if not isinstance(mem, dict):
            logger.debug(f"fetch_mlx_memory memory 块缺失: url={url}")
            return None
        active_b = float(mem.get("mlx_active_bytes", 0) or 0)
        cache_b = float(mem.get("mlx_cache_bytes", 0) or 0)
        peak_b = float(mem.get("mlx_peak_bytes", 0) or 0)
        total_b = float(mem.get("total_bytes", 0) or 0)
        # oom_risk: fusion-mlx actually puts it at the top level (not inside the memory block); fall back to top.
        oom_risk = mem.get("oom_risk")
        if oom_risk is None and isinstance(data, dict):
            oom_risk = data.get("oom_risk")
        logger.debug(
            f"fetch_mlx_memory ok: active={active_b / _GB:.2f}GB cache={cache_b / _GB:.2f}GB "
            f"total={total_b / _GB:.2f}GB oom_risk={oom_risk}"
        )
        return {
            "active_gb": round(active_b / _GB, 3),
            "cache_gb": round(cache_b / _GB, 3),
            "peak_gb": round(peak_b / _GB, 3),
            "total_gb": round(total_b / _GB, 3),
            "oom_risk": oom_risk,
        }
    except Exception as e:
        logger.debug(f"fetch_mlx_memory 失败 (底座未运行或不可达): url={url} err={e}")
        return None


# Synchronous version — lets collect_load_report (inside to_thread) reuse the same logic.
def fetch_mlx_memory_sync(base_url: str, api_key: str = "", timeout: float = 2.0) -> dict[str, Any] | None:
    url = f"{base_url.rstrip('/')}/v1/health"
    headers: dict[str, str] = {}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    try:
        with httpx.Client(trust_env=False, timeout=timeout) as client:
            resp = client.get(url, headers=headers)
            if resp.status_code != 200:
                logger.debug(f"fetch_mlx_memory_sync 非 200: status={resp.status_code} url={url}")
                return None
            data = resp.json()
        mem = data.get("memory") if isinstance(data, dict) else None
        if not isinstance(mem, dict):
            return None
        active_b = float(mem.get("mlx_active_bytes", 0) or 0)
        cache_b = float(mem.get("mlx_cache_bytes", 0) or 0)
        peak_b = float(mem.get("mlx_peak_bytes", 0) or 0)
        total_b = float(mem.get("total_bytes", 0) or 0)
        oom_risk = mem.get("oom_risk")
        if oom_risk is None and isinstance(data, dict):
            oom_risk = data.get("oom_risk")
        return {
            "active_gb": round(active_b / _GB, 3),
            "cache_gb": round(cache_b / _GB, 3),
            "peak_gb": round(peak_b / _GB, 3),
            "total_gb": round(total_b / _GB, 3),
            "oom_risk": oom_risk,
        }
    except Exception as e:
        logger.debug(f"fetch_mlx_memory_sync 失败: url={url} err={e}")
        return None
