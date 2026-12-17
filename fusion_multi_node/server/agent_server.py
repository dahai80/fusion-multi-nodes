# Agent FastAPI service layer — node task execution and KV cache HTTP API.

from __future__ import annotations

import asyncio
import logging
import os
import time
from collections import defaultdict
from datetime import UTC, datetime
from typing import Any

#129: fastapi/pydantic live only in the optional [web] extra — starting the agent on a bare core
# install gets an actionable error, instead of a bare ModuleNotFoundError (CLAUDE.md: servers lazy-import web deps).
try:
    from fastapi import FastAPI, HTTPException, Request
    from pydantic import BaseModel
    from starlette.responses import StreamingResponse
except ImportError as _e:
    raise RuntimeError(
        "AgentServer requires the [web] extra (fastapi/pydantic/starlette). "
        "Install with: pip install -e '.[web]'"
    ) from _e
from fusion_core.config import client_key

from fusion_multi_node.agent import NodeAgent
from fusion_multi_node.distributed_mlx import KVSharingManager
from fusion_multi_node.security.permission import NodeRole, PermissionManager
from fusion_multi_node.utils.auth import BearerAuthMiddleware, is_safe_path_segment, load_or_create_token

logger = logging.getLogger(__name__)

try:
    from importlib.metadata import version as _pkg_version

    _VERSION = _pkg_version("fusion-multi-node")
except Exception:
    _VERSION = "0.2.0"

ALLOWED_TASK_TYPES = {"inference", "embedding", "plugin", "model_sync", "pipeline_step", "test"}
ALLOWED_EXTRA_KEYS = {
    "temperature",
    "top_p",
    "top_k",
    "repeat_penalty",
    "seed",
    # #179: contract-v1 passthrough fields (master forwards them via extra; fusion-mlx consumes
    # the OpenAI fields natively). Non-None first-class request fields merge into this path too.
    "tools",
    "tool_choice",
    "stop",
    "response_format",
    "grammar",
    "grammar_backend",
    "adapters",
    "stream_options",
}
# P3 pipeline_step fields passed through via extra (model_id/layer_range/hidden_states/input_ids/...).
# hidden_states is a b64.npy string (upstream /distributed/* activation format).
PIPELINE_EXTRA_KEYS = {
    "model_id",
    "shard_index",
    "layer_range",
    "hidden_states",
    "input_ids",
    "position_ids",
}
# #79 test task fields passed through via extra (operator-issued command/cwd/env/timeout).
TEST_EXTRA_KEYS = {"command", "cwd", "env", "timeout"}


# Simple in-memory rate limiter — per-IP request throttling.
class InMemoryRateLimiter:
    _MAX_IP_ENTRIES = 10000
    _CLEANUP_INTERVAL = 100
    _TIME_CLEANUP_INTERVAL = 60.0

    def __init__(self, max_requests: int = 30, window_seconds: float = 60.0):
        self._max = max_requests
        self._window = window_seconds
        self._counts: dict[str, list[float]] = defaultdict(list)
        self._call_count = 0
        self._last_time_cleanup: float = time.time()

    def is_allowed(self, key: str) -> bool:
        # #153: max_requests <= 0 disables the limit entirely (config knob off-switch).
        if self._max <= 0:
            return True
        now = time.time()
        timestamps = self._counts[key]
        cutoff = now - self._window
        self._counts[key] = [t for t in timestamps if t > cutoff]
        if len(self._counts[key]) >= self._max:
            return False
        self._counts[key].append(now)
        self._call_count += 1
        if self._call_count % self._CLEANUP_INTERVAL == 0:
            self._cleanup_stale(now)
        if now - self._last_time_cleanup >= self._TIME_CLEANUP_INTERVAL:
            self._cleanup_stale(now)
            self._last_time_cleanup = now
        return True

    def _cleanup_stale(self, now: float) -> None:
        cutoff = now - self._window
        stale_keys = [k for k, v in self._counts.items() if not v or v[-1] < cutoff]
        for k in stale_keys:
            del self._counts[k]
        if len(self._counts) > self._MAX_IP_ENTRIES:
            sorted_keys = sorted(
                self._counts,
                key=lambda k: self._counts[k][-1] if self._counts[k] else 0,
            )
            for k in sorted_keys[: len(self._counts) - self._MAX_IP_ENTRIES]:
                del self._counts[k]


# Global rate limit middleware — unified throttling for all API endpoints.
class RateLimitMiddleware:
    EXEMPT_PATHS = {
        "/api/health",
        "/docs",
        "/openapi.json",
        "/redoc",
        "/",
        "/favicon.ico",
    }

    def __init__(self, app, limiter: InMemoryRateLimiter | None = None):
        self.app = app
        self._limiter = limiter or InMemoryRateLimiter()

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        path = scope.get("path", "")
        if path in self.EXEMPT_PATHS:
            await self.app(scope, receive, send)
            return

        client_ip = "unknown"
        for name, value in scope.get("headers", []):
            if name == b"x-forwarded-for":
                client_ip = value.decode("utf-8", errors="replace").split(",")[0].strip()
                break
        if client_ip == "unknown":
            client = scope.get("client")
            if client:
                client_ip = client[0]

        if not self._limiter.is_allowed(client_ip):
            from starlette.responses import JSONResponse

            response = JSONResponse(status_code=429, content={"detail": "请求过于频繁"})
            await response(scope, receive, send)
            return

        await self.app(scope, receive, send)


# ── Pydantic request/response models ──


class ExecuteRequest(BaseModel):
    # P1-14 (audit §5.3): task_id lets agent reject duplicate dispatch of same task_id (master passes real task_id).
    task_id: str = ""
    task_type: str = "inference"
    model_name: str = ""
    prompt: str = ""
    messages: list[dict[str, Any]] = []
    max_tokens: int = 2048
    temperature: float = 0.7
    extra: dict[str, Any] = {}
    # #72: fencing token + leader id — agent rejects stale master dispatch via these (partition-heal stale master).
    # single master/active-active = 0 (never reject, backward compatible).
    fencing_token: int = 0
    leader_id: str = ""


# #82 resident-node schedule registration body — fields align with ScheduleSpec, validated in ScheduleHost.register.
class ScheduleRegisterRequest(BaseModel):
    kind: str = "interval"
    every_seconds: int = 0
    at: str = ""
    weekday: int = -1
    task_type: str = "inference"
    model_name: str = ""
    params: dict[str, Any] = {}
    timeout_seconds: float = 300.0
    enabled: bool = True
    schedule_id: str = ""


class ChatCompletionsRequest(BaseModel):
    # F3 (#27): OpenAI-compatible chat passthrough body. Forwarded to fusion-mlx /v1/chat/completions,
    # via FusionMLXBackend.chat (429 backoff + api_key Bearer), not through the task pipeline.
    # #179: contract-v1 field parity with the master proxy — first-class passthrough fields merge
    # into the backend payload; `extra` stays filtered (internal route, master already rejects
    # unknown fields explicitly).
    model: str
    messages: list[dict[str, Any]] = []
    temperature: float = 0.7
    max_tokens: int = 4096
    stream: bool = False
    tools: Any = None
    tool_choice: Any = None
    stop: Any = None
    response_format: Any = None
    grammar: Any = None
    grammar_backend: Any = None
    adapters: Any = None
    stream_options: Any = None
    extra: dict[str, Any] = {}

    def contract_extra(self) -> dict[str, Any]:
        # #179: merge filtered extra + non-None contract-v1 fields into one backend kwargs dict.
        merged = {k: v for k, v in self.extra.items() if k in ALLOWED_EXTRA_KEYS}
        for field_name in (
            "tools",
            "tool_choice",
            "stop",
            "response_format",
            "grammar",
            "grammar_backend",
            "adapters",
            "stream_options",
        ):
            value = getattr(self, field_name)
            if value is not None:
                merged[field_name] = value
        return merged


class KGLookupRequest(BaseModel):
    model_name: str
    prompt_hash: str


class KVTransferRequest(BaseModel):
    cache_id: str
    target_node: str
    target_port: int = 11458


class KVWarmRequest(BaseModel):
    model_name: str
    prompt: str
    prompt_hash: str
    # token_count/size are informational, estimated as 0 when missing.
    total_tokens: int = 0
    total_size_bytes: int = 0


class KVExportRequest(BaseModel):
    # GAP-7 (#33): source node exports KV tensor bundle — shard tensors (base64) for cross-node transfer.
    cache_id: str
    model_name: str = ""


class KVImportRequest(BaseModel):
    # GAP-7 (#33): target node imports KV tensor bundle — store_local budget hard gate (max_local_cache_mb + LRU).
    bundle: dict[str, Any]


class TaskCancelRequest(BaseModel):
    task_id: str


class HealthResponse(BaseModel):
    status: str
    node_id: str
    uptime_seconds: float


# issue #52 cross-node guard contract — shared Pydantic models (master + agent same schema).
# Placed in agent_server for cycle safety: master already imports agent_server (master_server:403),
# agent imports zero master — master importing these two models back introduces no cycle.


# primitive 1 — audit chain segment response (master + agent same shape). Guard verifies the chain after fetch.
class V1AuditChainResponse(BaseModel):
    node_id: str
    records: list[dict[str, Any]]
    fetched_at: str
    truncated: bool = False


# primitive 2 — epoch broadcast receiver (master receives standby broadcast / agent receives master broadcast).
class RuleEpochReceiveRequest(BaseModel):
    epoch: int
    source: str = ""


# ── Agent Server ──


# Node Agent HTTP service.
class AgentServer:
    def __init__(
        self,
        agent: NodeAgent | None = None,
        kv_manager: KVSharingManager | None = None,
        shared_token: str | None = None,
    ):
        self.agent = agent or NodeAgent()
        self._shared_token = shared_token or load_or_create_token()
        # KVSharingManager cross-node HTTP calls must pass peer Bearer auth — forward the shared cluster token.
        # When an injected manager ships without a token, fill it in (missing token = 401).
        if kv_manager is not None:
            self.kv_manager = kv_manager
            if not getattr(kv_manager, "_cluster_token", ""):
                kv_manager._cluster_token = self._shared_token
        else:
            # P1-9: default manager has disk persistence built in — agent restart can restore local KV cache (audit
            # §6.3).
            self.kv_manager = KVSharingManager(cluster_token=self._shared_token)
        self.app = FastAPI(title="Fusion Multi-Node Agent", version=_VERSION)
        # #161: knobs ride in via AgentConfig (config.json security.agent_rate_limit_*) —
        # master-dispatched bursts share one client IP and must not exhaust 30/min. 0 disables.
        # Type-check defensively: test doubles may carry a bare MagicMock config.
        _rl_raw = getattr(self.agent.config, "rate_limit_max_requests", 30)
        _window_raw = getattr(self.agent.config, "rate_limit_window_seconds", 60.0)
        _rl_ok = isinstance(_rl_raw, int) and not isinstance(_rl_raw, bool)
        _window_ok = isinstance(_window_raw, (int, float)) and not isinstance(_window_raw, bool)
        if _rl_ok and _window_ok:
            _rl, _rl_window = _rl_raw, float(_window_raw)
        else:
            _rl, _rl_window = 30, 60.0
        self._rate_limiter = InMemoryRateLimiter(max_requests=_rl, window_seconds=_rl_window)
        # GAP-8: audit log — records auth failures/permission denials and other security actions, append-only JSONL.
        # Must be instantiated before BearerAuthMiddleware — the middleware references it via the audit_logger argument.
        from fusion_multi_node.security.audit_log import get_audit_logger

        self._audit = get_audit_logger()
        self.app.add_middleware(BearerAuthMiddleware, shared_token=self._shared_token, audit_logger=self._audit)
        self.app.add_middleware(RateLimitMiddleware, limiter=self._rate_limiter)
        # P1-G fine-grained permissions — this agent maintains a caller role table. master defaults to the MASTER role
        # (master dispatching/cancelling tasks on this node must pass). worker node roles are injected via
        # register_caller.
        # GAP-8 (re-audit 2026-08-26): enforcement defaults on (FUSION_PERMISSION_ENFORCE defaults to "1"),
        # no longer tied to mTLS only. Enforce mode missing X-Node-Id → 403 (production zero trust: identity is
        # mandatory).
        # test isolation: conftest.py autouse fixture sets FUSION_PERMISSION_ENFORCE=0 to fall back to compat mode
        # (existing http tests/CLI carry no X-Node-Id and must pass). mTLS on → also enforced (transport proves caller
        # = cluster node).
        self._permission_manager = PermissionManager()
        self._permission_manager.assign_role("master", NodeRole.MASTER, "system")
        enforce_env = os.environ.get("FUSION_PERMISSION_ENFORCE", "1").strip().lower()
        self._permission_enforce = enforce_env in ("1", "true", "yes", "on")
        try:
            from fusion_multi_node.security.mtls import is_enabled

            if is_enabled():
                self._permission_enforce = True
        except Exception:
            pass
        self._uvicorn_server: Any | None = None
        self._started_at: float = 0.0
        # Externally addressable address of this node — transfer_from_remote connects back here to pull cache.
        # Defaults to 127.0.0.1, updated to the actual listening host at start() time.
        self._host: str = "127.0.0.1"
        # issue #52 primitive 2 — this node's rule epoch (stores master broadcasts here, guard reads the local
        # baseline).
        self._rule_epoch: int = 0
        self._setup_routes()

    def _setup_routes(self):
        app = self.app

        # Fine-grained permission check — resolves caller identity from X-Node-Id/X-Node-Role headers.
        #
        # enforce mode (default / mTLS on): missing X-Node-Id → 403; role without access → 403.
        # compat mode (FUSION_PERMISSION_ENFORCE=0): missing header → pass (existing http tests/CLI carry no header);
        # with a header, check by role (master dispatch carries X-Node-Id=master).
        #
        async def _check_permission(request: Request, path: str, method: str = "POST") -> None:
            if not self._permission_enforce:
                node_id = request.headers.get("X-Node-Id", "")
                if not node_id:
                    return
            else:
                node_id = request.headers.get("X-Node-Id", "")
                if not node_id:
                    self._audit.log(
                        actor="unknown",
                        action="permission_deny",
                        path=path,
                        method=method,
                        result="denied",
                        detail="缺少 X-Node-Id 身份头",
                    )
                    raise HTTPException(status_code=403, detail="缺少 X-Node-Id 身份头")
            role_hdr = request.headers.get("X-Node-Role", "")
            if role_hdr and self._permission_manager.get_role(node_id) is None:
                role = NodeRole.MASTER if role_hdr == "master" else NodeRole.WORKER
                self._permission_manager.assign_role(node_id, role, "header")
            if not self._permission_manager.check_path_access(node_id, path, method):
                logger.warning(f"权限拒绝: node={node_id} path={path} method={method}")
                self._audit.log(
                    actor=node_id,
                    action="permission_deny",
                    path=path,
                    method=method,
                    node_id=node_id,
                    result="denied",
                    detail=f"无权访问 {path}",
                )
                raise HTTPException(status_code=403, detail=f"无权访问 {path}")

        @app.get("/api/health")
        @app.get("/health")
        async def health():
            # C11 (AR audit #24): liveness checks local only — fusion-mlx port probe + resources, no outbound HTTP.
            checks: dict[str, Any] = {}
            try:
                import psutil

                # disk: free > 512MB (absolute floor; Mac APFS container full-disk ratios can be misleading)
                checks["disk_ok"] = psutil.disk_usage("/").free > 512 * 1024 * 1024
                checks["mem_ok"] = psutil.virtual_memory().available > 256 * 1024 * 1024
            except Exception:
                checks["disk_ok"] = True
                checks["mem_ok"] = True
            # fusion-mlx port probe (local socket, not HTTP — fast, for healthcheck)
            checks["fusion_mlx_port"] = bool(self.agent._check_service(self.agent.config.fusion_mlx_port))
            ok = all(checks.values())
            status = "ok" if ok else "degraded"
            logger.debug(f"agent liveness: {status} checks={checks}")
            return {"status": status, "role": "agent", "checks": checks}

        @app.get("/api/health/deep")
        @app.get("/health/deep")
        async def health_deep():
            # C11: readiness — liveness + real HTTP probe of fusion-mlx /v1/models.
            # orchestrator/LB uses this to decide whether the agent can really serve (port open ≠ model ready).
            checks: dict[str, Any] = {}
            try:
                import psutil

                checks["disk_ok"] = psutil.disk_usage("/").free > 512 * 1024 * 1024
                checks["mem_ok"] = psutil.virtual_memory().available > 256 * 1024 * 1024
            except Exception:
                checks["disk_ok"] = True
                checks["mem_ok"] = True
            # issue #60: resolve backend.base_url (including FUSION_MLX_URL env override).
            # containerized MLX runs on the host (host.docker.internal:11434), not local localhost:
            # old impl getattr(_backend,"base_url") was always None → fell back to localhost:{fusion_mlx_port} →
            # /v1/models probed the wrong address, always false → readiness forever degraded → healthcheck forever
            # unhealthy.
            import httpx

            backend_url = getattr(self.agent._backend, "base_url", None) or (
                f"http://localhost:{self.agent.config.fusion_mlx_port}"
            )
            # /v1/models must carry api_key Bearer — with auth enabled, header-less requests always 401 (issue #60).
            _api_key = getattr(self.agent._backend, "api_key", "") or client_key()
            _probe_headers = {"Authorization": f"Bearer {_api_key}"} if _api_key else {}
            fusion_mlx_ok = False
            try:
                async with httpx.AsyncClient(trust_env=False, timeout=2.0) as c:
                    resp = await c.get(f"{backend_url}/v1/models", headers=_probe_headers)
                    fusion_mlx_ok = resp.status_code == 200
            except Exception as e:
                logger.debug(f"agent readiness fusion-mlx 探测失败: {e}")
            # fusion_mlx_port: MLX reachability signal (not a pure local socket probe).
            # when backend_url points off-host (container/remote host), the local socket probe is always false —
            # substitute the HTTP probe result, otherwise container readiness stays degraded forever (issue #60).
            is_local_mlx = "localhost" in backend_url or "127.0.0.1" in backend_url
            if is_local_mlx:
                checks["fusion_mlx_port"] = bool(self.agent._check_service(self.agent.config.fusion_mlx_port))
            else:
                checks["fusion_mlx_port"] = fusion_mlx_ok
            checks["fusion_mlx_ready"] = fusion_mlx_ok
            ok = all(checks.values())
            status = "ok" if ok else "degraded"
            logger.info(f"agent readiness: {status} checks={checks}")
            #138: heartbeat consecutive-failure count — local observability signal for node flap-offline.
            return {
                "status": status,
                "role": "agent",
                "checks": checks,
                "heartbeat_fail_streak": getattr(self.agent, "_hb_fail_streak", 0),
            }

        # ── Task execution ──

        @app.post("/api/execute")
        async def execute_task(req: ExecuteRequest, request: Request):
            await _check_permission(request, "/api/execute", "POST")
            if req.task_type not in ALLOWED_TASK_TYPES:
                raise HTTPException(status_code=400, detail=f"不合法的任务类型: {req.task_type}")
            filtered_extra = {k: v for k, v in req.extra.items() if k in ALLOWED_EXTRA_KEYS}
            # P3: pipeline_step fields pass through extra into params (hidden states b64.npy/layer ranges).
            pipeline_extra = {k: v for k, v in req.extra.items() if k in PIPELINE_EXTRA_KEYS}
            # #79: test fields pass through extra into params (command/cwd/env/timeout).
            test_extra = {k: v for k, v in req.extra.items() if k in TEST_EXTRA_KEYS}
            # consumer contract (see NodeAgent.execute_task docstring): {task_id, type, model, params}.
            # under the old impl the flat keys (model_name/prompt/...) mismatched the
            # task["task_id"]/task.get("model")/task.get("params",{}) reads → KeyError + empty model/prompt;
            # since existing tests mocked execute_task, the real consumer was never hit and the bug stayed latent.
            # Aligned here.
            params = {
                "prompt": req.prompt,
                "messages": req.messages,
                "max_tokens": req.max_tokens,
                "temperature": req.temperature,
                **filtered_extra,
                **pipeline_extra,
                **test_extra,
            }
            task = {
                # P1-14: pass through the real task_id (from master dispatch), empty = direct call untracked (agent
                # assigns anon id).
                "task_id": req.task_id,
                "type": req.task_type,
                "model": req.model_name,
                "model_name": req.model_name,
                "params": params,
                # #72: pass fencing token through so execute_task can reject a stale master.
                "fencing_token": req.fencing_token,
                "leader_id": req.leader_id,
            }
            try:
                result = await self.agent.execute_task(task)
                return {"status": "ok", "result": result}
            except Exception as e:
                logger.error(f"任务执行失败: {e}")
                raise HTTPException(status_code=500, detail="内部错误")

        # ── #82 resident-node scheduled tasks ──

        def _require_resident() -> None:
            if not self.agent.config.resident:
                raise HTTPException(status_code=403, detail="本节点非常驻节点 (FUSION_NODE_RESIDENT=1 开启)")

        @app.post("/api/schedules")
        async def register_schedule(req: ScheduleRegisterRequest, request: Request):
            await _check_permission(request, "/api/schedules", "POST")
            _require_resident()
            from fusion_multi_node.agent.scheduling import ScheduleSpec

            spec = ScheduleSpec(
                schedule_id=req.schedule_id,
                kind=req.kind,
                every_seconds=req.every_seconds,
                at=req.at,
                weekday=req.weekday,
                task_type=req.task_type,
                model_name=req.model_name,
                params=dict(req.params),
                timeout_seconds=req.timeout_seconds,
                enabled=req.enabled,
            )
            try:
                saved = self.agent._schedule_host.register(spec)
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))
            except PermissionError:
                raise HTTPException(status_code=403, detail="本节点非常驻节点 (FUSION_NODE_RESIDENT=1 开启)")
            return {"status": "ok", "schedule": saved}

        @app.get("/api/schedules")
        async def list_schedules(request: Request):
            await _check_permission(request, "/api/schedules", "GET")
            _require_resident()
            return {"status": "ok", "schedules": self.agent._schedule_host.list_schedules()}

        @app.get("/api/schedules/{schedule_id}")
        async def get_schedule(schedule_id: str, request: Request):
            await _check_permission(request, "/api/schedules", "GET")
            _require_resident()
            if not is_safe_path_segment(schedule_id):
                raise HTTPException(status_code=400, detail=f"非法 schedule_id: {schedule_id!r}")
            detail = self.agent._schedule_host.get(schedule_id)
            if detail is None:
                raise HTTPException(status_code=404, detail=f"定时任务不存在: {schedule_id}")
            return {"status": "ok", "schedule": detail}

        @app.patch("/api/schedules/{schedule_id}")
        async def patch_schedule(schedule_id: str, req: ScheduleRegisterRequest, request: Request):
            # PATCH only toggles enabled — other fields change registration semantics, re-POST to overwrite.
            await _check_permission(request, "/api/schedules", "POST")
            _require_resident()
            if not is_safe_path_segment(schedule_id):
                raise HTTPException(status_code=400, detail=f"非法 schedule_id: {schedule_id!r}")
            saved = self.agent._schedule_host.set_enabled(schedule_id, req.enabled)
            if saved is None:
                raise HTTPException(status_code=404, detail=f"定时任务不存在: {schedule_id}")
            return {"status": "ok", "schedule": saved}

        @app.delete("/api/schedules/{schedule_id}")
        async def remove_schedule(schedule_id: str, request: Request):
            await _check_permission(request, "/api/schedules", "DELETE")
            _require_resident()
            if not is_safe_path_segment(schedule_id):
                raise HTTPException(status_code=400, detail=f"非法 schedule_id: {schedule_id!r}")
            if not self.agent._schedule_host.remove(schedule_id):
                raise HTTPException(status_code=404, detail=f"定时任务不存在: {schedule_id}")
            return {"status": "ok"}

        # F3 (#27): chat passthrough — master /v1/chat/completions forwards here, calls fusion-mlx directly,
        # preserving the native OpenAI format (not the /api/execute flat result), streaming supported.
        # cluster-internal auth: cluster_token (master dispatch) + X-Node-Id=master, node-RBAC TASK_EXECUTE.
        # fmu_ user tokens must not reach the agent (internal traffic carries no user credentials), checked by
        # BearerAuthMiddleware.
        @app.post("/api/v1/chat/completions")
        async def chat_completions(req: ChatCompletionsRequest, request: Request):
            await _check_permission(request, "/api/v1/chat/completions", "POST")
            from fusion_multi_node.agent.node_agent import FusionMLXBackend
            from fusion_multi_node.agent.rate_pacer import RateLimitExhausted

            backend = self.agent._backend
            if not isinstance(backend, FusionMLXBackend):
                raise HTTPException(status_code=503, detail="chat 透传需 FusionMLXBackend")
            if not req.model or not is_safe_path_segment(req.model):
                raise HTTPException(status_code=400, detail=f"非法 model: {req.model!r}")
            payload = {
                "model": req.model,
                "messages": req.messages,
                "temperature": req.temperature,
                "max_tokens": req.max_tokens,
                **req.contract_extra(),
            }
            if req.stream:
                payload["stream"] = True
                client = await backend._get_client()
                url = f"{backend._base_url}/v1/chat/completions"

                # streaming: forward the fusion-mlx SSE byte stream upstream (master StreamingResponse relays to the
                # client).
                async def _stream():
                    try:
                        req_ctx = client.stream("POST", url, json=payload, headers=backend._dist_headers())
                        async with req_ctx as upstream:
                            async for chunk in upstream.aiter_raw():
                                yield chunk
                    except Exception as e:
                        logger.error(f"chat 流式透传失败: {e}")
                        yield b'data: {"error":"internal"}\n\n'

                return StreamingResponse(_stream(), media_type="text/event-stream")
            try:
                data = await backend.chat(
                    model=req.model,
                    messages=req.messages,
                    temperature=req.temperature,
                    max_tokens=req.max_tokens,
                    **req.contract_extra(),
                )
            except RateLimitExhausted as e:
                logger.warning(f"chat 透传限流未恢复: {e}")
                raise HTTPException(status_code=429, detail="推理后端限流, 稍后重试")
            return data

        @app.post("/api/tasks/cancel")
        async def cancel_task(req: TaskCancelRequest, request: Request):
            # master cancel notification → this node; worker nodes must not cancel other nodes' tasks directly
            await _check_permission(request, "/api/tasks/cancel", "POST")
            # real cancel: abort the running inference coroutine, not a no-op
            ok = await self.agent.cancel_task(req.task_id)
            if not ok:
                raise HTTPException(status_code=404, detail=f"无可取消任务: {req.task_id}")
            return {"status": "cancelled", "task_id": req.task_id}

        # ── KV cache ──

        @app.post("/api/kv/lookup")
        async def kv_lookup(req: KGLookupRequest):
            # contract aligned with lookup_remote: return {"found": True, "entry": serialized KVCacheEntry}.
            # old flat dict lacked "found"/"entry" keys → lookup_remote always returned None (cross-node reuse silently
            # broken).
            entry = self.kv_manager.lookup_local(req.model_name, req.prompt_hash)
            if not entry:
                raise HTTPException(status_code=404, detail="KV 缓存未找到")
            return {"found": True, "entry": self.kv_manager._serialize_entry(entry)}

        @app.post("/api/kv/transfer")
        async def kv_transfer(req: KVTransferRequest):
            # push model: source node receives the transfer request → looks up local cache → returns the serialized
            # entry.
            # no longer calls back transfer_from_remote (avoids recursion). target_node is informational only.
            entry = self.kv_manager.lookup_local_by_id(req.cache_id)
            if entry is None:
                raise HTTPException(status_code=404, detail=f"KV 缓存未找到: {req.cache_id}")
            return {"status": "ok", "entry": self.kv_manager._serialize_entry(entry)}

        @app.post("/api/kv/warm")
        async def kv_warm(req: KVWarmRequest):
            # worker-side local prestore — Master/scheduler distributes cross-node via KVSharingManager.warm_cache,
            # each worker receiving this request only store_local locally (no second-hop remote push, else recursion).
            # contract aligned with the manager.warm_cache payload: {model_name, prompt, prompt_hash}.
            import time

            from fusion_multi_node.distributed_mlx.kv_cache_sharing import (
                KVCacheEntry,
                KVShard,
            )

            entry = KVCacheEntry(
                cache_id=f"warm-{req.prompt_hash}",
                model_name=req.model_name,
                prompt_hash=req.prompt_hash,
                prompt_prefix=req.prompt[:100],
                total_tokens=req.total_tokens,
                total_size_bytes=req.total_size_bytes,
                created_at=time.time(),
                ttl_seconds=3600.0,
                shards=[
                    KVShard(
                        shard_id=f"ws-{req.prompt_hash}",
                        model_name=req.model_name,
                        layer_index=0,
                        node_id=self.agent.config.node_id,
                        token_count=req.total_tokens,
                        size_bytes=req.total_size_bytes,
                        created_at=time.time(),
                    )
                ],
            )
            stored = self.kv_manager.store_local(entry)
            return {"status": "ok" if stored else "skip", "warmed": 1 if stored else 0}

        @app.get("/api/kv/stats")
        async def kv_stats():
            return self.kv_manager.get_stats()

        @app.post("/api/kv/export")
        async def kv_export(req: KVExportRequest):
            # GAP-7 (#33): source node exports a bundle with tensors — transport backend produces shard tensors merged
            # into metadata.
            # cache missing → 404; tensor backend unreachable → bundle still has metadata (tensors missing, target
            # degrades on store).
            bundle = await self.kv_manager.export_bundle(req.cache_id, req.model_name)
            if bundle is None:
                raise HTTPException(status_code=404, detail=f"KV 缓存未找到: {req.cache_id}")
            logger.info(f"GAP-7 KV 张量导出: cache_id={req.cache_id} shards={len(bundle.get('shards', []))}")
            return {"status": "ok", "bundle": bundle}

        @app.post("/api/kv/import")
        async def kv_import(req: KVImportRequest):
            # GAP-7 (#33): target node imports bundle — import_bundle deserializes + backend attaches tensors +
            # store_local budget gate.
            # over budget/parse failure → stored=False (not silently swallowed; caller decides on False).
            try:
                stored = await self.kv_manager.import_bundle(req.bundle)
            except Exception as e:
                logger.warning(f"GAP-7 KV 张量导入异常: {e}")
                stored = False
            return {"status": "ok" if stored else "skip", "stored": 1 if stored else 0}

        @app.post("/api/kv/export-stream")
        async def kv_export_stream(req: KVExportRequest):
            # P0-3 (audit §4.3): streaming binary export — replaces base64+JSON full materialization (peak 1.5GB).
            # metadata header JSON + raw shard tensor bytes, StreamingResponse emits chunk by chunk, no full
            # materialization.
            # older peers use /api/kv/export JSON (backward compat); master sync_kv_cache prefers streaming, falls back
            # to JSON on 404.
            gen = self.kv_manager.export_stream(req.cache_id, req.model_name)
            first = None
            try:
                first = await gen.__anext__()
            except StopAsyncIteration:
                raise HTTPException(status_code=404, detail=f"KV 缓存未找到: {req.cache_id}")

            async def stream_body():
                if first is not None:
                    yield first
                async for chunk in gen:
                    yield chunk

            return StreamingResponse(stream_body(), media_type="application/octet-stream")

        @app.post("/api/kv/import-stream")
        async def kv_import_stream(request: Request):
            # P0-3: streaming import — reads header magic+length+metadata, streams remaining tensor bytes, no full
            # materialization.
            # pairs with export_stream. stored=1 saved / stored=0 budget-rejected or parse failure.
            body = await request.body()
            if not body.startswith(self.kv_manager.KV_STREAM_MAGIC):
                logger.warning("P0-3 KV 流式导入: 请求体 magic 头不匹配")
                return {"status": "skip", "stored": 0}
            meta_len = int.from_bytes(body[8:12], "big")
            header_and_meta = body[: 12 + meta_len]

            async def tensor_aiter():
                # yield remaining tensor bytes in chunks (body fully read — logical chunking; true streaming needs
                # upstream #650)
                rest = body[12 + meta_len :]
                chunk_size = 65536
                for i in range(0, len(rest), chunk_size):
                    yield rest[i : i + chunk_size]

            try:
                stored = await self.kv_manager.import_stream(header_and_meta, tensor_aiter())
            except Exception as e:
                logger.warning(f"P0-3 KV 流式导入异常: {e}")
                stored = False
            return {"status": "ok" if stored else "skip", "stored": 1 if stored else 0}

        # ── Hardware info ──

        @app.get("/api/hardware")
        async def hardware_info():
            # P1-2 (audit §4.5): inside collect_hardware_info, system_profiler/ipconfig (up to 5s)
            # are already moved off-loop via to_thread by collect_hardware_info itself (async); just await here.
            info = await self.agent.collect_hardware_info()
            return info

        # ── #73 supervisor coordination — local shell-out to fusion-sv CLI ──
        # cross-node path: master /api/nodes/{id}/supervisor/{op} → peer agent this route → local fusion-sv.
        _SUPERVISOR_OPS = {"status", "drain", "rollout", "shutdown", "backup"}

        @app.get("/api/supervisor/status")
        async def supervisor_status(request: Request):
            await _check_permission(request, "/api/supervisor/status", "GET")
            sv = self.agent._get_supervisor()
            result = await asyncio.to_thread(sv.call, "status", "", 3.0)
            logger.info(f"#73 GET /api/supervisor/status available={result.get('available')}")
            return result

        @app.post("/api/supervisor/{op}")
        async def supervisor_op(op: str, request: Request, svc: str = ""):
            await _check_permission(request, "/api/supervisor/op", "POST")
            if op not in _SUPERVISOR_OPS:
                logger.warning(f"#73 supervisor 拒未知 op: {op!r}")
                raise HTTPException(status_code=400, detail=f"未知 supervisor op: {op}")
            sv = self.agent._get_supervisor()
            result = await asyncio.to_thread(sv.call, op, svc)
            logger.info(f"#73 POST /api/supervisor/{op} ok={result.get('ok')}")
            return result

        # ── issue #52 cross-node guard contract primitives ──

        @app.get("/api/v1/audit/chain")
        async def audit_chain(request: Request, since_seq: int = 0):
            # primitive 1: guard fetches this node's audit chain segment. since_seq filter (records missing seq are
            # always returned).
            # node-RBAC: guard holds cluster_token + X-Node-Id: master (MASTER role) → allowed.
            await _check_permission(request, "/api/v1/audit/chain", "GET")
            records = self._audit.read()
            filtered = [r for r in records if r.get("seq", 0) >= since_seq or "seq" not in r]
            return V1AuditChainResponse(
                node_id=self.agent.config.node_id,
                records=filtered,
                fetched_at=datetime.now(UTC).isoformat(),
            )

        @app.post("/api/rules/epoch")
        async def receive_rule_epoch(request: Request, req: RuleEpochReceiveRequest):
            # primitive 2: receive the master rule epoch broadcast, store locally for guard baseline reads.
            await _check_permission(request, "/api/rules/epoch", "POST")
            self._rule_epoch = req.epoch
            logger.info(f"接收规则纪元广播 → {req.epoch} (source={req.source})")
            return {"status": "ok", "epoch": self._rule_epoch}

    async def start(self, host: str = "127.0.0.1", port: int = 11458, ssl_context=None) -> None:
        try:
            import uvicorn
        except ImportError as e:
            #129: uvicorn is in the optional [web] extra — bare core installs get an actionable error.
            raise RuntimeError(
                "AgentServer.start requires uvicorn ([web] extra). Install with: pip install -e '.[web]'"
            ) from e

        self._host = host
        # P1-9: restore local KV cache at startup (audit §6.3) — read back and warm if the persisted file exists.
        try:
            restored = self.kv_manager.load()
            if restored:
                logger.info(f"P1-9 Agent 启动恢复 KV 缓存: {restored} 条")
        except Exception as e:
            logger.warning(f"P1-9 Agent 启动恢复 KV 缓存失败 (不影响启动): {e}")
        ssl_kwargs = {}
        if ssl_context is None:
            from fusion_multi_node.security.mtls import server_ssl_kwargs

            ssl_kwargs = server_ssl_kwargs()
        elif isinstance(ssl_context, dict):
            ssl_kwargs = ssl_context
        config = uvicorn.Config(self.app, host=host, port=port, log_level="warning", **ssl_kwargs)
        self._uvicorn_server = uvicorn.Server(config)
        self._started_at = time.time()
        scheme = "https" if ssl_kwargs else "http"
        logger.info(f"Agent 服务启动: {scheme}://{host}:{port}")
        try:
            await self._uvicorn_server.serve()
        except OSError as e:
            # port already in use (Address already in use) — report the conflicting port explicitly instead of a
            # generic bind error.
            # issue #25: when fusion-comfyui (11445) / fusion-mlx (11432) / master (11452)
            # / mcp (11446) collide on the same host, users only see a generic OSError — hard to locate.
            _CONFLICT = {
                11445: "fusion-comfyui",
                11432: "fusion-mlx / fusion-gateway",
                11434: "fusion-mlx (monorepo 默认)",
                11452: "fusion-multi-node Master",
                11450: "fusion-multi-node mDNS",
                11446: "fusion-multi-node MCP/FMP",
            }
            who = _CONFLICT.get(port, "")
            hint = f" (与 {who} 默认端口冲突)" if who else ""
            logger.error(f"Agent 端口 {port} bind 失败{hint}: {e}")
            raise OSError(f"端口 {port} 被占用{hint}, 原 OSError: {e}") from e

    async def stop(self) -> None:
        if self._uvicorn_server:
            self._uvicorn_server.should_exit = True
        # P1-9: persist local KV cache on shutdown (audit §6.3) — restorable on next startup.
        # P3-2 (audit §6.11): persist failure escalates to critical alert (old warning-only drowned in shutdown logs) +
        # fault report to master (best-effort, does not block shutdown; report_fault window counting is dead after
        # shutdown,
        # so healthy nodes are not banned by mistake). save() returning False or raising both count as failure.
        kv_save_ok = False
        try:
            kv_save_ok = self.kv_manager.save()
        except Exception as e:
            logger.critical(f"P3-2 Agent 停服落盘 KV 缓存异常 (critical 告警): {e}")
        if not kv_save_ok:
            logger.critical("P3-2 Agent 停服落盘 KV 缓存失败 (critical 告警) — 重启将丢失本地 KV, 须运维介入")
            # best-effort report to master (tolerates network/timeout during shutdown, no retry, no blocking)
            try:
                await self.agent.report_fault(
                    fault_type="kv_persist_failed",
                    message="Agent 停服 KV 缓存落盘失败, 重启将丢失本地 KV",
                )
            except Exception as e:
                logger.warning(f"P3-2 KV 落盘故障上报 master 失败 (best-effort): {e}")
        # P2-3 (audit §6.3): after persisting, call kv_manager.close() to close the httpx client + tensor transport
        # backend,
        # fixing a resource leak (old stop only saved without closing → KVSharingManager._http_client + MLXKVTransport
        # leaked httpx.AsyncClient handles). close() already has try/except tolerance.
        try:
            await self.kv_manager.close()
        except Exception as e:
            logger.warning(f"P2-3 Agent 停服关 KV 资源失败: {e}")
        logger.info("Agent 服务已停止")
