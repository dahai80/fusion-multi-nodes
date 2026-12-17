# Master FastAPI service layer — cluster management HTTP API.

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
import uuid
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field
from starlette.responses import JSONResponse, StreamingResponse

from fusion_multi_node.master import (
    ClusterMaster,
    ClusterSyncManager,
    ClusterTask,
    KVCacheEntry,
    NodeInfo,
    NodeStatus,
    ParallelMode,
    TaskStatus,
)
from fusion_multi_node.master.load_metrics import LoadMetrics, RoutingStrategy
from fusion_multi_node.master.test_batch import TestBatch, TestJob
from fusion_multi_node.security.mtls import client_kwargs as mtls_client_kwargs
from fusion_multi_node.security.mtls import scheme as mtls_scheme
from fusion_multi_node.security.permission import NodeRole, PermissionManager, UserRole, check_user_path_access

# issue #52: shared Pydantic models imported back from agent_server (cycle-safe — agent imports zero master).
from fusion_multi_node.server.agent_server import RuleEpochReceiveRequest, V1AuditChainResponse
from fusion_multi_node.storage import ClusterSessionStore
from fusion_multi_node.utils.auth import (
    BearerAuthMiddleware,
    build_safe_url,
    is_safe_path_segment,
    is_safe_peer_host,
    load_or_create_token,
    set_allow_loopback_peers,
)

if TYPE_CHECKING:
    # P2-20 (audit §6.8): /api/v1/config/reload hot reload — injected ClusterConfig type hint.
    from fusion_multi_node.config import ClusterConfig

logger = logging.getLogger(__name__)

# P1-17 (audit §6.7): multi-node protocol version compatibility check.
# master compares protocol_version on agent registration — rejects below MIN (mismatched schema behavior undefined),
# with upgrade guidance (must reach >= MIN). Empty string (old clients/direct tests) passes with warn (gray-rollout
# backward compat).
MIN_COMPAT_PROTOCOL_VERSION = "0.8.0"


# parses '0.8.7' → (0, 8, 7); invalid segments count as 0. Empty string → ().
def _parse_version(v: str) -> tuple[int, ...]:
    parts = []
    for seg in v.split("."):
        seg = seg.strip()
        if seg.isdigit():
            parts.append(int(seg))
        else:
            break
    return tuple(parts)


# returns (compatible, detail). When compatible=False, detail holds the reject reason + upgrade guidance.
def _check_protocol_compat(agent_version: str) -> tuple[bool, str]:
    if not agent_version:
        return True, "agent 未上报 protocol_version (旧客户端), 放行 (灰度兼容)"
    av = _parse_version(agent_version)
    mn = _parse_version(MIN_COMPAT_PROTOCOL_VERSION)
    if not av:
        return True, f"agent protocol_version 非标准格式 ({agent_version!r}), 放行 (灰度兼容)"
    if av < mn:
        return False, (
            f"协议版本不兼容: agent {agent_version} < master 最低 {MIN_COMPAT_PROTOCOL_VERSION}。"
            f"请升级该节点 fusion-multi-node 至 >= {MIN_COMPAT_PROTOCOL_VERSION} 后重新加入集群"
        )
    return True, f"协议版本兼容: agent {agent_version} >= {MIN_COMPAT_PROTOCOL_VERSION}"


try:
    from importlib.metadata import version as _pkg_version

    _VERSION = _pkg_version("fusion-multi-node")
except Exception:
    _VERSION = "0.2.0"


# ── Pydantic request/response models ──


class NodeRegisterRequest(BaseModel):
    node_id: str
    hostname: str
    ip_address: str
    port: int
    arch: str = "arm64"
    total_memory_gb: float = 0.0
    available_memory_gb: float = 0.0
    cpu_cores: int = 0
    gpu_cores: int = 0
    device_model: str = ""
    uma_size_gb: float = 0.0
    mlx_version: str = ""
    # P1-17 (audit §6.7): multi-node protocol version (fusion-multi-node __version__), master checks compatibility.
    protocol_version: str = ""
    role: str = "worker"
    tags: list[str] = []
    active_tasks: int = 0
    max_tasks: int = 4
    network_rtt_ms: float = 0.0
    # #73: local fusion-sv supervisor available (reported at registration).
    supervisor_available: bool = False
    # #79 node driver/capability list (agent-reported; select_nodes matches tags ∪ drivers on required_capability).
    drivers: list[str] = []
    # #82: resident node declaration (agents with FUSION_NODE_RESIDENT=1 report true).
    resident: bool = False
    # #179: models this node can serve (agent-reported fusion-mlx /v1/models ids).
    models: list[str] = []


class HeartbeatRequest(BaseModel):
    node_id: str
    total_memory_gb: float | None = None
    available_memory_gb: float | None = None
    active_tasks: int | None = None
    # #73: local fusion-sv supervisor available (reported via heartbeat).
    supervisor_available: bool | None = None
    # #179: served-model list refresh (agent-side 60s cache).
    models: list[str] | None = None


class FaultReportRequest(BaseModel):
    node_id: str
    fault_type: str
    message: str


class TaskSubmitRequest(BaseModel):
    name: str
    mode: str = "data"
    model_name: str = ""
    model_id: str | None = None
    timeout_seconds: float = 300.0
    user: str = ""
    required_capability: str = ""
    preferred_node_id: str = ""
    # #31 retry node avoidance: hard blacklist (never dispatch to listed nodes); prefer healthy preferred nodes
    # #70: OpenAPI documentation — hard-excluded node ID list, select_nodes filters candidates.
    exclude_nodes: list[str] = Field(
        default_factory=list,
        description="Hard-blacklist node IDs — scheduler never dispatches this task to any listed node "
        "(takes precedence over preferred_node_id and load routing). Use for retry fault-node avoidance.",
    )
    priority: int = 0
    # P1 dispatch payload — forwarded to agent /api/execute (task_type + params)
    task_type: str = "inference"
    prompt: str = ""
    messages: list[dict[str, Any]] = []
    max_tokens: int = 2048
    temperature: float = 0.7
    # #63: task tier — heavy/general. heavy prefers heavy-role nodes; pipeline shards require heavy.
    tier: str = "general"
    # #79 test batch owning id (tasks of one batch share it; /api/test/batches aggregates status/report).
    batch_id: str = ""
    # #144: pipeline shard spec — mode=pipeline requires one entry per shard with a valid
    # layer_range [start, end]; validated at submit (400) instead of failing at dispatch.
    model_shards: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Pipeline shard spec (mode=pipeline only): one entry per shard with "
        "'layer_range': [start, end] (ints, 0 <= start < end) and optional 'shard_index'.",
    )
    # #148: engine-level token contract for pipeline segment 0 — the upstream
    # /distributed/pipeline_step requires input_ids when no hidden_states exist, and the
    # master does not tokenize prompts, so HTTP pipeline submits must carry them.
    input_ids: list[int] | None = Field(
        default=None,
        description="Token ids for the first pipeline shard (mode=pipeline required; "
        "engine-level contract, no chat template applied).",
    )


class TaskCancelRequest(BaseModel):
    reason: str = ""


# #82 resident-node session registration body — origin device registers the session; handoff has its own route.
class SessionRegisterRequest(BaseModel):
    session_id: str
    origin_node: str = ""
    host_node: str = ""
    owner: str = ""
    meta: dict[str, Any] = {}


# #82 session handoff body — origin laptop offline, session host moves to the resident node.
class SessionHandoffRequest(BaseModel):
    target_node_id: str


# GAP-8 (Phase F2): user management CRUD request models — ADMIN only (user:manage permission).
class UserCreateRequest(BaseModel):
    user_id: str
    role: str = "user"
    password: str = ""


class UserTokenIssueRequest(BaseModel):
    label: str = ""


class UserRoleUpdateRequest(BaseModel):
    role: str


class ChatCompletionsProxyRequest(BaseModel):
    # F3 (#27): master /v1/chat/completions proxy body — forwarded to agent /api/v1/chat/completions.
    # fields align with the OpenAI chat format; extra passes sampling params (top_p/top_k/...) through.
    # #179 contract v1: the supported OpenAI field set is explicit below and unknown fields are
    # rejected (extra="forbid" → 422) — never silently dropped. New fields extend this model and
    # bump the X-Fusion-Chat-Contract response header version.
    model_config = ConfigDict(extra="forbid")

    model: str
    messages: list[dict[str, Any]] = []
    temperature: float = 0.7
    max_tokens: int = 4096
    stream: bool = False
    # #179: supported OpenAI/gateway passthrough fields (forwarded to the agent, then fusion-mlx).
    tools: Any = None
    tool_choice: Any = None
    stop: Any = None
    response_format: Any = None
    grammar: Any = None
    grammar_backend: Any = None
    adapters: Any = None
    stream_options: Any = None
    extra: dict[str, Any] = {}


class KVRegisterRequest(BaseModel):
    cache_id: str
    model_name: str
    node_id: str
    size_mb: float
    ttl_seconds: float = 3600.0


class KVSyncRequest(BaseModel):
    # GAP-7 (#33): cross-node KV tensor sync request — master orchestrates source→target transfer.
    cache_id: str
    model_name: str
    source_node_id: str
    size_mb: float
    target_node_id: str = ""


class LoadUpdateRequest(BaseModel):
    node_id: str
    uma_used_ratio: float = 0.0
    cpu_percent: float = 0.0
    metal_util: float = 0.0
    task_queue_len: int = 0
    net_rtt_ms: float = 0.0
    # #64: GPU/Metal memory (MLX active bytes under unified memory), shown by GET /api/nodes/{id}/load.
    gpu_memory_used_gb: float = 0.0
    gpu_memory_total_gb: float = 0.0
    # #73: local fusion-sv supervisor available (reported via agent heartbeat).
    supervisor_available: bool = False


# P1-10 (audit §6.7): 9 raw dict routes → pydantic validation (types+defaults), manual req.get checks removed.
class IncrementalSyncRequest(BaseModel):
    model_name: str
    source_host: str
    source_port: int = 11452
    remote_manifest: dict[str, Any] = {}


class ManualJoinRequest(BaseModel):
    node_id: str
    hostname: str = ""
    ip_address: str = ""
    port: int = 11458
    cluster_secret: str = ""
    capabilities: list[str] = []


class NodeApproveRequest(BaseModel):
    node_id: str
    approved_by: str = "admin"


class NodeRejectRequest(BaseModel):
    node_id: str
    reason: str = ""


# HA routes — VoteRequest lives in election.py (dataclass, not pydantic); the vote route uses pydantic HAVoteRequest.
class HAVoteRequest(BaseModel):
    term: int = 0
    candidate_id: str = ""
    candidate_priority: int = 0
    last_log_index: int = 0
    last_log_term: int = 0


class HASyncTasksRequest(BaseModel):
    tasks: list[dict[str, Any]] = []


class HASyncStateRequest(BaseModel):
    nodes: list[dict[str, Any]] = []
    kv_cache: list[dict[str, Any]] = []
    banned_nodes: dict[str, Any] = {}


class HAHeartbeatRequest(BaseModel):
    leader_id: str
    term: int = 0


# F4 (#32): /api/v1 contract response models — aligned with actual _node_to_resp / _task_to_resp output.
# old TaskResponse/NodeResponse (v0.1 era, stale fields, no response_model) removed; use V1* uniformly.
class V1NodeResponse(BaseModel):
    node_id: str
    hostname: str
    ip_address: str
    port: int
    status: str
    role: str
    total_memory_gb: float
    available_memory_gb: float
    cpu_cores: int
    gpu_cores: int
    device_model: str
    uma_size_gb: float
    active_tasks: int
    max_tasks: int
    score: float
    last_heartbeat: float
    # #76: leader epoch + leader_id (same value per node; clients compare per node without extra stats calls).
    epoch: int = 0
    leader_id: str = ""
    # #79: node driver/capability list.
    drivers: list[str] = []


class V1NodeListResponse(BaseModel):
    total: int
    online: int
    nodes: list[V1NodeResponse]
    # #76: cluster-level epoch/leader_id/is_leader (exposed in the v1 list response too, client gets monotonicity
    # directly).
    epoch: int = 0
    leader_id: str = ""
    is_leader: bool = True


class V1NodeRegisterResponse(BaseModel):
    status: str
    node_id: str
    role: str = "worker"


class V1StatusResponse(BaseModel):
    status: str
    task_id: str = ""
    node_id: str = ""
    action: str = ""


class V1TaskResponse(BaseModel):
    task_id: str
    name: str
    mode: str
    model_name: str
    status: str
    assigned_nodes: list[str]
    created_at: float
    started_at: float
    completed_at: float
    error: str
    required_capability: str
    priority: int
    degraded_from_model: str
    degradation_count: int
    cancel_reason: str
    sub_tasks: list[str]
    result: dict[str, Any] = {}


class V1TaskSubmitResponse(BaseModel):
    task_id: str
    name: str
    mode: str
    model_name: str
    status: str
    assigned_nodes: list[str]
    created_at: float
    started_at: float
    completed_at: float
    error: str
    required_capability: str
    priority: int
    degraded_from_model: str
    degradation_count: int
    cancel_reason: str
    sub_tasks: list[str]
    result: dict[str, Any] = {}
    queued: bool = False


class V1TaskProgressResponse(BaseModel):
    task_id: str
    name: str
    status: str
    progress: float
    total_shards: int
    completed_shards: int
    assigned_nodes: list[str]
    elapsed_seconds: float
    remaining_seconds: float
    model_name: str


class V1ClusterStatsResponse(BaseModel):
    cluster: dict[str, Any]
    tasks: dict[str, int]
    load_summary: dict[str, Any]


class V1ObservabilitySuggestionsResponse(BaseModel):
    suggestions: list[dict[str, Any]] = []
    error: str = ""


# issue #52 cross-node guard contract — master-only models (shared models imported from agent_server).
class RuleEpochAdvanceRequest(BaseModel):
    reason: str = ""


class V1RuleEpochResponse(BaseModel):
    epoch: int
    advanced_at: str = ""


class ConfirmRelayRequest(BaseModel):
    confirm_id: str
    node_id: str
    action: str
    epoch: int
    ts: str
    mac: str


class V1ConfirmListResponse(BaseModel):
    confirms: list[dict[str, Any]]
    count: int


# #79 test batch orchestration protocol — /api/test/batches/* request/response models.
class TestJobRequest(BaseModel):
    job_id: str = ""
    command: list[str]
    cwd: str = ""
    env: dict[str, str] = {}
    timeout: int = 300
    required_driver: str = ""
    preferred_node_id: str = ""
    exclude_nodes: list[str] = []


class TestBatchSubmitRequest(BaseModel):
    jobs: list[TestJobRequest]
    user: str = ""
    priority: int = 0
    tier: str = "general"


class TestBatchResponse(BaseModel):
    batch_id: str
    status: str
    assignments: list[dict[str, Any]]


class TestBatchReportResponse(BaseModel):
    batch_id: str
    status: str
    summary: dict[str, int]
    jobs: list[dict[str, Any]]


# ── Master Server ──


# Cluster Master HTTP service.
class MasterServer:
    def __init__(
        self,
        master: ClusterMaster | None = None,
        shared_token: str | None = None,
        config: ClusterConfig | None = None,
    ):
        self.master = master or ClusterMaster()
        self.app = FastAPI(title="Fusion Multi-Node Master", version=_VERSION)
        self._shared_token = shared_token or load_or_create_token()
        # P2-20 (audit §6.8): holds ClusterConfig for /api/v1/config/reload hot reload.
        self._cluster_config = config
        # #84 cluster-side shared session store — master is sole authority; nodes hydrate/write back via
        # /api/v1/session-store/*.
        # directory priority: config session_store.dir > env FUSION_MULTINODE_SESSION_STORE_DIR > default.
        _session_dir = ""
        if config is not None:
            _session_dir = str(config.get("session_store.dir", "") or "")
        self.session_store = ClusterSessionStore(_session_dir)
        # GAP-8 (Phase F1): user token store — multi-tenant per-user auth. load_user_store() with no file/env
        # returns None → middleware falls back to plain cluster_token (single-tenant zero-config backward compat).
        # FUSION_BOOTSTRAP_ADMIN
        # env names the bootstrap ADMIN user (auto-created with first token issued when no user store exists, logged).
        from fusion_multi_node.security.user_store import load_user_store

        self._user_store = load_user_store()
        bootstrap_admin = os.environ.get("FUSION_BOOTSTRAP_ADMIN", "").strip()
        if self._user_store is not None and bootstrap_admin and self._user_store.is_empty():
            token = self._user_store.bootstrap_admin(bootstrap_admin)
            if token:
                logger.warning(
                    f"首启引导 ADMIN 用户已创建: {bootstrap_admin} — 首个令牌已签发 (仅此一次显示, "
                    f"请妥善保存)。后续用户管理经 /api/v1/users API。"
                )
        # GAP-8: audit log — records node registration/approval/auth failure/permission deny/task submit/cancel
        # actions, append-only JSONL.
        # Must be instantiated before BearerAuthMiddleware — the middleware references it via the audit_logger argument.
        from fusion_multi_node.security.audit_log import get_audit_logger

        self._audit = get_audit_logger()
        # #74: OPTIONAL fusion-identity — env FUSION_IDENTITY_URL unset → None (offline default unchanged).
        # when enabled, injects jwt_verifier → BearerAuthMiddleware JWT path + per-tenant quotas + usage reporting.
        from fusion_multi_node.security.identity_provider import get_identity_provider

        self._identity = get_identity_provider()
        jwt_verifier = self._identity.verify_jwt if (self._identity and self._identity.enabled) else None
        if jwt_verifier is not None:
            logger.info("#74 fusion-identity 已启用 (opt-in) — JWT 校验 + per-tenant 配额 + 用量上报")
        self.app.add_middleware(
            BearerAuthMiddleware,
            shared_token=self._shared_token,
            audit_logger=self._audit,
            user_store=self._user_store,
            jwt_verifier=jwt_verifier,
        )
        # P2-22 (audit §3.8): Master had no rate limit → /api/nodes/register /api/join /api/ha/vote
        # /api/tasks/submit unthrottled → DoS + approval queue (max_pending=100) exhaustion. Add a global rate limit.
        # threshold higher than agent (cluster-internal traffic: heartbeat 10s×N nodes + dispatch), 120 req/60s/IP.
        # health/metrics/Prometheus scraping/SSE are high-frequency or long-lived; exempt to avoid false kills.
        from fusion_multi_node.server.agent_server import InMemoryRateLimiter, RateLimitMiddleware

        # #153: knobs from config.json (security.rate_limit_max_requests / rate_limit_window_seconds);
        # injected ClusterConfig wins, no injection keeps the 120/60s defaults. max_requests=0 disables.
        _rl_max = 120
        _rl_window = 60.0
        if self._cluster_config is not None:
            _rl_max = int(self._cluster_config.get("security.rate_limit_max_requests", 120))
            _rl_window = float(self._cluster_config.get("security.rate_limit_window_seconds", 60.0))
            # #164: same-machine multi-node clusters — relax the SSRF loopback rejection per config
            # (default off = fail-closed unchanged).
            set_allow_loopback_peers(bool(self._cluster_config.get("security.allow_loopback_peers", False)))
        # #180: trusted identity headers — cluster-token chat calls must carry X-Fusion-Tenant for
        # quota attribution (default off = cluster tokens keep unlimited quota, backward compat).
        self._trusted_identity_headers = (
            bool(self._cluster_config.get("security.trusted_identity_headers", False))
            if self._cluster_config is not None
            else False
        )
        self._rate_limiter = InMemoryRateLimiter(max_requests=_rl_max, window_seconds=_rl_window)
        self.app.add_middleware(RateLimitMiddleware, limiter=self._rate_limiter)
        self._permission_manager = PermissionManager()
        self._permission_manager.assign_role("master", NodeRole.MASTER, "system")
        self._uvicorn_server: Any | None = None
        try:
            from fusion_multi_node.security.node_approval import NodeApprovalManager

            # FUSION_AUTO_APPROVE_PATTERNS: comma-separated auto-approval patterns.
            # CIDR first (e.g. "172.16.0.0/12" matches the private range exactly, avoiding "172." substring
            # over-matching public IPs);
            # non-CIDR falls back to substring/wildcard (compat with old "192.168." / "192.168.*" configs).
            # used for approval-free auto-join on trusted LAN / container clusters (production: only for trusted
            # subnets).
            raw_patterns = os.environ.get("FUSION_AUTO_APPROVE_PATTERNS", "").strip()
            auto_patterns = [p.strip() for p in raw_patterns.split(",") if p.strip()]
            self._approval_manager = NodeApprovalManager(auto_approve_patterns=auto_patterns)
            if auto_patterns:
                logger.info(f"节点自动审批模式已启用: {auto_patterns}")
        except Exception:
            self._approval_manager = None
        # #158: visibility for VPN/proxy tools — master dispatch clients are direct-connect regardless.
        try:
            from fusion_multi_node.utils.utils import warn_if_system_proxy

            warn_if_system_proxy(logger)
        except Exception:
            pass
        # E1: ClusterSyncManager constructed once in __init__, wired into the start()/stop() lifecycle.
        # no longer lazy-initialized in routes (no write side effects on GET + no first-request race + no dead
        # un-started instance).
        self._sync_manager = ClusterSyncManager(node_id="master")
        self._setup_routes()

    # #74: with fusion-identity opt-in, fetch per-tenant quotas into master._tenant_quotas.
    #
    # identity disabled / no user → no-op (falls back to global _tenant_max_concurrent, offline default).
    # best-effort: quota fetch failure only logs, does not block submit (falls back to the global quota).
    #
    async def _resolve_tenant_quota(self, user: str) -> None:
        identity = getattr(self, "_identity", None)
        if identity is None or not identity.enabled or not user:
            return
        try:
            q = identity.get_tenant_quota(user)
        except Exception as e:
            logger.warning(f"#74 取 per-tenant 配额失败 (退回全局): user={user} {e}")
            return
        if q is not None:
            await self.master.set_tenant_quota(user, q)

    # #77: per-leader token stale-write rejection (opt-in, HA standby mode).
    #
    # active only when master.leader_token_enforce() (HA + env FUSION_LEADER_TOKEN_ENFORCE=1).
    # client sends X-Leader-Token: <token>; mismatch with current master.leader_token() → 409 LeaderChanged.
    # missing header → pass (gray-rollout compat, unaware clients unbroken; only an explicitly stale token is rejected).
    # single Master / active-active: enforce always off, this method is a no-op.
    #
    def _check_leader_token(self, request) -> None:
        if not self.master.leader_token_enforce():
            return
        presented = request.headers.get("x-leader-token", "").strip()
        if not presented:
            # missing header — gray-rollout pass (client not yet wired for token refresh)
            return
        expected = self.master.leader_token()
        if presented != expected:
            logger.warning(
                f"#77 per-leader token 过期拒写: presented_epoch_token={presented[:8]}.. "
                f"expected={expected[:8]}.. epoch={self.master.leader_epoch()} "
                f"leader_id={self.master.current_leader_id()}"
            )
            scope = request.scope
            actor = scope.get("user_id") or ""
            if not actor:
                for name, value in scope.get("headers", []):
                    if name == b"x-node-id":
                        actor = value.decode("utf-8", errors="replace")
                        break
            self._audit.log(
                actor=actor or "unknown",
                action="leader_token_reject",
                path=request.url.path,
                method=request.method,
                result="denied",
                detail=f"epoch={self.master.leader_epoch()} leader_id={self.master.current_leader_id()}",
            )
            raise HTTPException(status_code=409, detail="LeaderChanged: leader 已切换, 刷新 token 后重试")

    def _setup_routes(self):
        app = self.app

        async def _check_permission(node_id: str, path: str, method: str = "GET") -> bool:
            return self._permission_manager.check_path_access(node_id, path, method)

        # #84 sandbox delegation header parsing — agent-studio `sandbox: multi-node:<node>` submits with
        # X-Fusion-Target-Node (hard-pinned node) + X-Fusion-Run-Id (run→task index).
        # validation failures reject visibly (4xx), never silently fall back to load routing (sandbox semantics = run
        # on the specified node).
        async def _resolve_sandbox_headers(request, exclude_nodes, mode) -> tuple[str, str]:
            target = request.headers.get("x-fusion-target-node", "").strip()
            run_id = request.headers.get("x-fusion-run-id", "").strip()
            if not target and not run_id:
                return "", ""
            if run_id and not is_safe_path_segment(run_id):
                raise HTTPException(status_code=400, detail=f"非法 X-Fusion-Run-Id: {run_id!r}")
            if not target:
                return "", run_id
            if not is_safe_path_segment(target):
                raise HTTPException(status_code=400, detail=f"非法 X-Fusion-Target-Node: {target!r}")
            if mode == ParallelMode.PIPELINE:
                raise HTTPException(status_code=400, detail="pipeline 模式不支持节点硬绑定 (shard 跨节点)")
            if target in set(exclude_nodes or []):
                raise HTTPException(status_code=400, detail=f"target 节点在 exclude_nodes 内: {target!r}")
            async with self.master._nodes_lock:
                node = self.master.nodes.get(target)
                _online = bool(node and node.status == NodeStatus.ONLINE)
                _draining = bool(node and node.draining)
            if node is None:
                raise HTTPException(status_code=404, detail=f"目标节点未注册: {target!r}")
            if not _online:
                raise HTTPException(status_code=409, detail=f"目标节点不在线: {target!r}")
            if _draining:
                raise HTTPException(status_code=409, detail=f"目标节点 draining 中: {target!r}")
            if self.master.is_node_banned(target):
                raise HTTPException(status_code=409, detail=f"目标节点熔断 ban 中: {target!r}")
            return target, run_id

        # GAP-8 (Phase F2): user token identity resolution + per-user RBAC.
        # middleware injects scope["user_id"]/["user_role"] for fmu_ tokens (auth.py).
        # _resolve_actor takes the authenticated user_id (user token) or falls back to X-Node-Id (cluster token,
        # internally trusted).
        # _enforce_user_rbac only checks user tokens (check_user_path_access); cluster tokens go through node-RBAC,
        # user-level auth does not apply (internal traffic carries no user identity). Returns actor: user
        # token=user_id, cluster token="".
        def _resolve_actor(request) -> str:
            scope = request.scope
            uid = scope.get("user_id")
            if uid:
                return uid
            # cluster token — no user identity, fall back to X-Node-Id (internal caller identifier)
            for name, value in scope.get("headers", []):
                if name == b"x-node-id":
                    return value.decode("utf-8", errors="replace")
            return ""

        def _user_token_role(request) -> UserRole | None:
            scope = request.scope
            role_v = scope.get("user_role")
            if not role_v:
                return None
            try:
                return UserRole(role_v)
            except ValueError:
                return None

        # user token auth gate — returns the authenticated actor (user_id).
        #
        # cluster token (no user_id) → returns "" to skip user-level auth (handed to node-RBAC).
        # user token without sufficient permission → raises 403 + audits permission_deny.
        #
        def _enforce_user_rbac(request, path: str, method: str) -> str:
            role = _user_token_role(request)
            if role is None:
                return ""  # cluster token, not a user-plane call
            actor = _resolve_actor(request)
            if not check_user_path_access(role, path, method):
                logger.warning(f"用户权限不足: user={actor} role={role.value} {method} {path}")
                self._audit.log(
                    actor=actor,
                    action="permission_deny",
                    path=path,
                    method=method,
                    result="denied",
                    detail=f"用户权限不足: role={role.value} {method} {path}",
                )
                raise HTTPException(status_code=403, detail=f"用户权限不足: {method} {path}")
            return actor

        @app.get("/api/health")
        @app.get("/health")
        async def health():
            # C11 (AR audit #24): liveness no longer always ok — checks local dependencies (disk/memory/task-store
            # writable).
            # still fast (no outbound HTTP, no locks), used by start.sh/docker healthcheck to start master.
            checks = self._liveness_checks()
            ok = all(checks.values())
            status = "ok" if ok else "degraded"
            logger.debug(f"master liveness: {status} checks={checks}")
            return {"status": status, "role": "master", "checks": checks}

        @app.get("/api/health/deep")
        @app.get("/health/deep")
        async def health_deep():
            # C11: readiness — liveness + node quorum (≥1 ONLINE node).
            # orchestrator/LB uses this to drain a half-broken master: local health fine but no usable nodes → not
            # ready.
            checks = self._liveness_checks()
            online_nodes = [n for n in self.master.nodes.values() if n.status == NodeStatus.ONLINE]
            checks["node_quorum"] = len(online_nodes) > 0
            checks["online_nodes"] = len(online_nodes)
            ok = all(v for k, v in checks.items() if k != "online_nodes")
            status = "ok" if ok else "degraded"
            logger.info(f"master readiness: {status} checks={checks}")
            return {"status": status, "role": "master", "checks": checks}

        # ── Cluster sync API (Issue #5) ──

        @app.get("/api/models/{model_name}/manifest")
        async def get_model_manifest(model_name: str):
            manifest = self._sync_manager.get_manifest(model_name)
            return manifest.to_dict()

        @app.post("/api/sync/incremental")
        async def incremental_sync(req: IncrementalSyncRequest, request: Request):
            _enforce_user_rbac(request, "/api/sync/incremental", "POST")
            model_name = req.model_name
            source_host = req.source_host
            source_port = req.source_port
            remote_manifest_data = req.remote_manifest
            if not model_name or not source_host:
                raise HTTPException(status_code=400, detail="model_name and source_host required")
            from fusion_multi_node.master.cluster_sync import ModelManifest

            remote_manifest = ModelManifest.from_dict(remote_manifest_data) if remote_manifest_data else None
            if not remote_manifest:
                try:
                    import httpx

                    if not is_safe_peer_host(source_host):
                        raise HTTPException(status_code=400, detail=f"不安全对端主机: {source_host!r}")
                    if not is_safe_path_segment(model_name):
                        raise HTTPException(status_code=400, detail=f"非法 model_name: {model_name!r}")
                    client = httpx.AsyncClient(trust_env=False, timeout=30.0, **mtls_client_kwargs())
                    url = build_safe_url(mtls_scheme(), source_host, source_port, f"/api/models/{model_name}/manifest")
                    resp = await client.get(url)
                    remote_manifest = ModelManifest.from_dict(resp.json())
                    await client.aclose()
                except HTTPException:
                    raise
                except Exception as e:
                    raise HTTPException(status_code=502, detail=f"获取远端 manifest 失败: {e}")
            result = await self._sync_manager.incremental_sync(model_name, remote_manifest, source_host, source_port)
            return result

        @app.get("/api/cluster/status")
        async def cluster_sync_status():
            return {"partition": self._sync_manager.get_cluster_status(), "sync_available": True}

        @app.get("/api/nodes/{node_id}/load")
        async def get_node_load(node_id: str):
            node = await self.master.get_node(node_id)
            if not node:
                raise HTTPException(status_code=404, detail=f"节点 {node_id} 不存在")
            # P1-10: collect_load_report blocks synchronously (psutil.cpu_percent 100ms +
            # system_profiler up to 10s) — async handlers must move it off the event loop via to_thread (audit §4.1).
            report = await asyncio.to_thread(self._sync_manager.collect_load_report)
            return report.to_dict()

        # M1-05 manual IP join — goes through the approval gate, no auto-registration by default
        @app.post("/api/join")
        async def manual_join(req: ManualJoinRequest, request: Request):
            _enforce_user_rbac(request, "/api/join", "POST")
            from fusion_multi_node.discovery.manual_join import ManualJoinManager

            if not hasattr(self, "_join_manager"):
                cluster_secret = getattr(self.master, "_cluster_secret", "")
                self._join_manager = ManualJoinManager(cluster_secret=cluster_secret, auto_approve=False)
            # P1-10: handle_join_request takes a dict — convert back via pydantic model_dump (incl. capabilities
            # defaults).
            result = self._join_manager.handle_join_request(req.model_dump())
            if result.get("status") != "ok":
                raise HTTPException(status_code=400, detail=result.get("detail", "加入失败"))
            node_id = req.node_id
            if not node_id or not is_safe_path_segment(node_id):
                raise HTTPException(status_code=400, detail="缺少或非法 node_id")
            # register only on explicit auto-approval; otherwise enter pending approval, wait for /api/nodes/approve
            if result.get("auto_approved", False) and self._approval_manager is None:
                node = NodeInfo(
                    node_id=node_id,
                    hostname=req.hostname,
                    ip_address=req.ip_address,
                    port=req.port,
                    status=NodeStatus.ONLINE,
                    last_heartbeat=time.time(),
                )
                allowed = await self.master.register_node(node)
                if not allowed:
                    raise HTTPException(status_code=403, detail=f"节点 {node_id} 处于 ban 期, 拒绝加入")
            elif self._approval_manager is not None:
                self._approval_manager.request_join(
                    node_id=node_id,
                    hostname=req.hostname,
                    ip_address=req.ip_address,
                    port=req.port,
                )
                result["status"] = "ok"
                result["auto_approved"] = False
                result["message"] = "等待管理员审批"
            return result

        # ── Node management ──

        @app.post("/api/nodes/register")
        async def register_node(req: NodeRegisterRequest, request: Request):
            _enforce_user_rbac(request, "/api/nodes/register", "POST")
            if not is_safe_path_segment(req.node_id):
                raise HTTPException(status_code=400, detail="非法 node_id")
            # P1-17 (audit §6.7): protocol version compatibility check — rejects registration below the minimum and
            # gives upgrade guidance.
            ok, detail = _check_protocol_compat(req.protocol_version)
            if not ok:
                logger.warning(f"节点注册拒 (协议不兼容): {req.node_id} — {detail}")
                raise HTTPException(status_code=400, detail=detail)
            if req.protocol_version == "":
                logger.info(f"节点 {req.node_id} {detail}")
            role = self._permission_manager.get_role(req.node_id)
            if role is not None and not await _check_permission(req.node_id, "/api/nodes/register", "POST"):
                self._audit.log(
                    actor=req.node_id,
                    action="permission_deny",
                    path="/api/nodes/register",
                    method="POST",
                    node_id=req.node_id,
                    result="denied",
                    detail="权限不足: node register",
                )
                raise HTTPException(status_code=403, detail="权限不足: node register")
            if self._approval_manager:
                approval = self._approval_manager.request_join(
                    node_id=req.node_id,
                    hostname=req.hostname,
                    ip_address=req.ip_address,
                    port=req.port,
                    metadata={
                        "total_memory_gb": req.total_memory_gb,
                        "available_memory_gb": req.available_memory_gb,
                        "max_tasks": req.max_tasks,
                        "cpu_cores": req.cpu_cores,
                        "gpu_cores": req.gpu_cores,
                        "arch": req.arch,
                        "device_model": req.device_model,
                        "uma_size_gb": req.uma_size_gb,
                        "mlx_version": req.mlx_version,
                        "tags": req.tags,
                    },
                )
                if approval.status.value != "approved":
                    logger.warning(f"节点注册被拒绝: {req.node_id} (未审批)")
                    self._audit.log(
                        actor=req.node_id,
                        action="register",
                        path="/api/nodes/register",
                        method="POST",
                        node_id=req.node_id,
                        result="denied",
                        detail=f"未通过审批, 当前状态: {approval.status.value}",
                    )
                    raise HTTPException(
                        status_code=403,
                        detail=f"节点 {req.node_id} 未通过审批，当前状态: {approval.status.value}",
                    )
            # role is decided by the Master, req.role self-declaration untrusted — remotely registered nodes are always
            # WORKER
            assigned_role = NodeRole.WORKER
            node = NodeInfo(
                node_id=req.node_id,
                hostname=req.hostname,
                ip_address=req.ip_address,
                port=req.port,
                arch=req.arch,
                total_memory_gb=req.total_memory_gb,
                available_memory_gb=req.available_memory_gb,
                cpu_cores=req.cpu_cores,
                gpu_cores=req.gpu_cores,
                device_model=req.device_model,
                uma_size_gb=req.uma_size_gb,
                mlx_version=req.mlx_version,
                role=assigned_role.value,
                status=NodeStatus.ONLINE,
                tags=req.tags,
                active_tasks=req.active_tasks,
                max_tasks=req.max_tasks,
                network_rtt_ms=req.network_rtt_ms,
                supervisor_available=req.supervisor_available,
                drivers=req.drivers,
                resident=req.resident,
                models=list(dict.fromkeys(req.models)),
                last_heartbeat=time.time(),
            )
            allowed = await self.master.register_node(node)
            if not allowed:
                self._audit.log(
                    actor=req.node_id,
                    action="register",
                    path="/api/nodes/register",
                    method="POST",
                    node_id=req.node_id,
                    result="denied",
                    detail="处于 ban 期, 拒绝注册",
                )
                raise HTTPException(status_code=403, detail=f"节点 {req.node_id} 处于 ban 期, 拒绝注册")
            self._permission_manager.assign_role(req.node_id, assigned_role, "register")
            logger.info(f"节点注册: {req.node_id} ({req.ip_address}:{req.port}) role={assigned_role.value}")
            self._audit.log(
                actor=req.node_id,
                action="register",
                path="/api/nodes/register",
                method="POST",
                node_id=req.node_id,
                result="ok",
                detail=f"role={assigned_role.value} from {req.ip_address}:{req.port}",
            )
            return {"status": "ok", "node_id": req.node_id}

        @app.post("/api/nodes/approve")
        async def approve_node(req: NodeApproveRequest, request: Request):
            _enforce_user_rbac(request, "/api/nodes/approve", "POST")
            if not self._approval_manager:
                raise HTTPException(status_code=400, detail="审批管理器未启用")
            node_id = req.node_id
            approved_by = req.approved_by
            if not node_id:
                raise HTTPException(status_code=400, detail="缺少 node_id")
            ok = self._approval_manager.approve(node_id, approved_by)
            if not ok:
                raise HTTPException(status_code=404, detail=f"无待审批请求: {node_id}")
            logger.info(f"节点审批通过: {node_id} (by {approved_by})")
            self._audit.log(
                actor=approved_by,
                action="approve",
                path="/api/nodes/approve",
                method="POST",
                node_id=node_id,
                result="ok",
                detail=f"审批通过 by {approved_by}",
            )
            # approval registers the node into the cluster — otherwise the agent only sends heartbeats and never comes
            # online.
            # approval_manager._approved caches the hostname/ip/port + metadata reported at join time
            # (memory/max_tasks/cpu/...); the registered NodeInfo is restored from metadata, else 0 memory → dispatch
            # fails.
            approved_req = self._approval_manager._approved.get(node_id)
            if approved_req is not None and node_id not in self.master.nodes:
                md = approved_req.metadata or {}
                node = NodeInfo(
                    node_id=node_id,
                    hostname=approved_req.hostname,
                    ip_address=approved_req.ip_address,
                    port=approved_req.port,
                    arch=md.get("arch", ""),
                    total_memory_gb=md.get("total_memory_gb", 0.0),
                    available_memory_gb=md.get("available_memory_gb", 0.0),
                    cpu_cores=md.get("cpu_cores", 0),
                    gpu_cores=md.get("gpu_cores", 0),
                    device_model=md.get("device_model", ""),
                    uma_size_gb=md.get("uma_size_gb", 0.0),
                    mlx_version=md.get("mlx_version", ""),
                    role=NodeRole.WORKER.value,
                    status=NodeStatus.ONLINE,
                    tags=md.get("tags", []),
                    active_tasks=0,
                    max_tasks=md.get("max_tasks", 4),
                    drivers=md.get("drivers", []),
                    last_heartbeat=time.time(),
                )
                allowed = await self.master.register_node(node)
                if not allowed:
                    raise HTTPException(status_code=403, detail=f"节点 {node_id} 处于 ban 期, 拒绝加入")
                logger.info(f"审批节点已注册入集群: {node_id} @ {approved_req.ip_address}:{approved_req.port}")
            return {"status": "ok", "node_id": node_id, "approved_by": approved_by}

        @app.post("/api/nodes/reject")
        async def reject_node(req: NodeRejectRequest, request: Request):
            _enforce_user_rbac(request, "/api/nodes/reject", "POST")
            if not self._approval_manager:
                raise HTTPException(status_code=400, detail="审批管理器未启用")
            node_id = req.node_id
            reason = req.reason
            if not node_id:
                raise HTTPException(status_code=400, detail="缺少 node_id")
            ok = self._approval_manager.reject(node_id, reason)
            if not ok:
                raise HTTPException(status_code=404, detail=f"无待审批请求: {node_id}")
            logger.info(f"节点审批拒绝: {node_id} (reason={reason})")
            self._audit.log(
                actor="master",
                action="reject",
                path="/api/nodes/reject",
                method="POST",
                node_id=node_id,
                result="ok",
                detail=f"审批拒绝 reason={reason}",
            )
            return {"status": "ok", "node_id": node_id, "rejected": True}

        @app.get("/api/nodes/pending")
        async def list_pending():
            if not self._approval_manager:
                return {"pending": []}
            pending = [
                {
                    "node_id": r.node_id,
                    "hostname": r.hostname,
                    "ip_address": r.ip_address,
                    "port": r.port,
                    "requested_at": r.requested_at,
                }
                for r in self._approval_manager._pending.values()
            ]
            return {"pending": pending}

        @app.post("/api/nodes/heartbeat")
        async def heartbeat(req: HeartbeatRequest, request: Request):
            _enforce_user_rbac(request, "/api/nodes/heartbeat", "POST")
            ok = await self.master.update_heartbeat(
                req.node_id,
                total_memory_gb=req.total_memory_gb,
                available_memory_gb=req.available_memory_gb,
                active_tasks=req.active_tasks,
                supervisor_available=req.supervisor_available,
                models=req.models,
            )
            if not ok:
                raise HTTPException(status_code=404, detail=f"节点 {req.node_id} 未注册")
            return {"status": "ok"}

        @app.post("/api/nodes/fault")
        async def report_fault(req: FaultReportRequest):
            ok = await self.master.report_fault(req.node_id, req.fault_type, req.message)
            if not ok:
                raise HTTPException(status_code=404, detail=f"节点 {req.node_id} 未注册")
            return {"status": "ok"}

        @app.post("/api/nodes/load")
        async def update_load(req: LoadUpdateRequest):
            metrics = LoadMetrics(
                uma_used_ratio=req.uma_used_ratio,
                cpu_percent=req.cpu_percent,
                metal_util=req.metal_util,
                task_queue_len=req.task_queue_len,
                net_rtt_ms=req.net_rtt_ms,
                node_id=req.node_id,
            )
            await self.master.update_node_load(
                req.node_id,
                metrics,
                gpu_memory_used_gb=req.gpu_memory_used_gb,
                gpu_memory_total_gb=req.gpu_memory_total_gb,
                supervisor_available=req.supervisor_available,
            )
            return {"status": "ok"}

        # #63: node drain — stop dispatching new tasks to it (in-flight continue), for maintenance/decommission.
        @app.post("/api/nodes/{node_id}/drain")
        async def drain_node(node_id: str, request: Request):
            _enforce_user_rbac(request, "/api/nodes/drain", "POST")
            if not await _check_permission("master", "/api/nodes/drain", "POST"):
                self._audit.log(
                    actor="master",
                    action="permission_deny",
                    path="/api/nodes/drain",
                    method="POST",
                    result="denied",
                    detail="权限不足: node drain",
                )
                raise HTTPException(status_code=403, detail="权限不足: node drain")
            ok = await self.master.set_node_draining(node_id, True)
            if not ok:
                raise HTTPException(status_code=404, detail=f"节点 {node_id} 不存在")
            self._audit.log(
                actor="master",
                action="node_drain",
                path=f"/api/nodes/{node_id}/drain",
                method="POST",
                node_id=node_id,
                result="ok",
                detail="节点进入 drain",
            )
            return {"status": "ok", "node_id": node_id, "draining": True}

        @app.post("/api/nodes/{node_id}/undrain")
        async def undrain_node(node_id: str, request: Request):
            _enforce_user_rbac(request, "/api/nodes/drain", "POST")
            ok = await self.master.set_node_draining(node_id, False)
            if not ok:
                raise HTTPException(status_code=404, detail=f"节点 {node_id} 不存在")
            self._audit.log(
                actor="master",
                action="node_undrain",
                path=f"/api/nodes/{node_id}/undrain",
                method="POST",
                node_id=node_id,
                result="ok",
                detail="节点退出 drain",
            )
            return {"status": "ok", "node_id": node_id, "draining": False}

        @app.get("/api/nodes/{node_id}/drain-status")
        async def drain_status(node_id: str):
            # #69: drain status contract — orchestrator/supervisor/CLI --wait use this to decide whether the service
            # can stop.
            # ready=true = draining with 0 in-flight tasks. long_task_active=true = a long task is blocking.
            st = await self.master.drain_status(node_id)
            if st is None:
                raise HTTPException(status_code=404, detail=f"节点 {node_id} 不存在")
            return st

        # #73: supervisor coordination forwarding — master → peer agent → local fusion-sv CLI.
        # cross-node path: CLI/orchestrator hits this master route, master forwards over HTTP to node agent
        # /api/supervisor/{op}.
        _SUPERVISOR_OPS = {"status", "drain", "rollout", "shutdown", "backup"}

        @app.post("/api/nodes/{node_id}/supervisor/{op}")
        async def node_supervisor_op(node_id: str, op: str, request: Request, svc: str = ""):
            _enforce_user_rbac(request, "/api/nodes/supervisor", "POST")
            if op not in _SUPERVISOR_OPS:
                raise HTTPException(status_code=400, detail=f"未知 supervisor op: {op}")
            node = self.master.nodes.get(node_id)
            if node is None:
                raise HTTPException(status_code=404, detail=f"节点 {node_id} 不存在")
            if not is_safe_peer_host(node.ip_address):
                logger.warning(f"#73 supervisor 转发跳过非安全对端: {node_id} ({node.ip_address!r})")
                raise HTTPException(status_code=503, detail=f"节点 {node_id} 非安全对端")
            url = build_safe_url(mtls_scheme(), node.ip_address, node.port, f"/api/supervisor/{op}")
            client = await self.master._get_dispatch_http()
            token = self.master._get_dispatch_token()
            headers = {"Authorization": f"Bearer {token}", "X-Node-Id": "master"}
            params = {"svc": svc} if svc else {}
            self._audit.log(
                actor="master",
                action="supervisor_op",
                path=f"/api/nodes/{node_id}/supervisor/{op}",
                method="POST",
                node_id=node_id,
                result="ok",
                detail=f"转发 supervisor op={op} svc={svc}",
            )
            try:
                resp = await client.post(url, headers=headers, params=params, timeout=15.0)
            except Exception as e:
                logger.warning(f"#73 supervisor 转发失败 node={node_id} op={op}: {e}")
                return {"ok": False, "available": False, "error": f"转发失败: {e}", "op": op, "node_id": node_id}
            try:
                body = resp.json()
            except Exception:
                body = {"ok": False, "available": resp.status_code == 200, "raw": resp.text}
            body["node_id"] = node_id
            return body

        @app.get("/api/nodes/{node_id}/supervisor/status")
        async def node_supervisor_status(node_id: str, request: Request):
            _enforce_user_rbac(request, "/api/nodes/supervisor", "GET")
            node = self.master.nodes.get(node_id)
            if node is None:
                raise HTTPException(status_code=404, detail=f"节点 {node_id} 不存在")
            if not is_safe_peer_host(node.ip_address):
                raise HTTPException(status_code=503, detail=f"节点 {node_id} 非安全对端")
            url = build_safe_url(mtls_scheme(), node.ip_address, node.port, "/api/supervisor/status")
            client = await self.master._get_dispatch_http()
            token = self.master._get_dispatch_token()
            headers = {"Authorization": f"Bearer {token}", "X-Node-Id": "master"}
            try:
                resp = await client.get(url, headers=headers, timeout=10.0)
            except Exception as e:
                logger.warning(f"#73 supervisor status 转发失败 node={node_id}: {e}")
                return {"ok": False, "available": False, "error": f"转发失败: {e}", "node_id": node_id}
            try:
                body = resp.json()
            except Exception:
                body = {"ok": False, "available": resp.status_code == 200, "raw": resp.text}
            body["node_id"] = node_id
            return body

        async def set_routing_strategy(strategy: str):
            try:
                rs = RoutingStrategy(strategy)
                self.master.load_router.set_strategy(rs)
                return {"status": "ok", "strategy": rs.value}
            except ValueError:
                raise HTTPException(status_code=400, detail=f"无效策略: {strategy}")

        @app.get("/api/routing/summary")
        async def routing_summary():
            return self.master.load_router.get_cluster_load_summary()

        @app.get("/api/nodes")
        async def list_nodes():
            online = await self.master.get_online_nodes()
            all_nodes = await self.master.snapshot_nodes()
            view = self.master.membership_view()
            # #76: cluster-level epoch/leader_id (clients deterministically reject stale leaders); node entries share
            # the value (one master view).
            epoch = self.master.leader_epoch()
            leader_id = self.master.current_leader_id()
            nodes_out = []
            for n in all_nodes:
                entry = _node_to_resp(n)
                entry["epoch"] = epoch
                entry["leader_id"] = leader_id
                nodes_out.append(entry)
            return {
                "total": len(all_nodes),
                "online": len(online),
                "nodes": nodes_out,
                # #72: membership view authority — cluster_view=this master's view is authoritative (leader or recently
                # synced from leader);
                # partitioned=minority split-brain (not leader and leader unknown, no quorum; clients should disable
                # writes globally).
                "cluster_view": view["cluster_view"],
                "partitioned": view["partitioned"],
                # #76: leader epoch + leader_id (monotonic, incremented on failover; clients reject epoch < known max).
                "epoch": epoch,
                "leader_id": leader_id,
                "is_leader": self.master._is_leader,
            }

        @app.get("/api/nodes/{node_id}")
        async def get_node(node_id: str):
            node = await self.master.get_node(node_id)
            if not node:
                raise HTTPException(status_code=404, detail=f"节点 {node_id} 不存在")
            entry = _node_to_resp(node)
            # #76: single-node detail also carries epoch/leader_id (per-node client comparison, no extra stats call).
            entry["epoch"] = self.master.leader_epoch()
            entry["leader_id"] = self.master.current_leader_id()
            return entry

        @app.delete("/api/nodes/{node_id}")
        async def unregister_node(node_id: str):
            if not await _check_permission("master", "/api/nodes/", "DELETE"):
                raise HTTPException(status_code=403, detail="权限不足: node delete")
            await self.master.unregister_node(node_id)
            return {"status": "ok"}

        # ── Task management ──

        @app.post("/api/tasks/submit")
        async def submit_task(req: TaskSubmitRequest, request: Request):
            # GAP-8 (Phase F2): user token → per-user RBAC + task.user=authenticated user_id (anti-forgery).
            # cluster token → node-RBAC (internally trusted), task.user=req.user (internal caller self-declared).
            user_actor = _enforce_user_rbac(request, "/api/tasks/submit", "POST")
            if not await _check_permission("master", "/api/tasks/submit", "POST"):
                self._audit.log(
                    actor="master",
                    action="permission_deny",
                    path="/api/tasks/submit",
                    method="POST",
                    result="denied",
                    detail="权限不足: task submit",
                )
                raise HTTPException(status_code=403, detail="权限不足: task submit")
            # HA standby/election-window guard: when an election is configured, non-leader → reject submit;
            # non-leader with no decided leader (election window) → reject submit (P1-17, avoids mis-dispatch during
            # split-brain windows).
            if self.master._election is not None and not self.master._is_leader:
                raise HTTPException(status_code=503, detail="standby 模式, 非 leader 拒绝任务提交")
            if (
                self.master._election is not None
                and not self.master._is_leader
                and not self.master._election.leader_known
            ):
                raise HTTPException(status_code=503, detail="选举过渡中, leader 未定, 拒绝任务提交")
            # #77: per-leader token stale-write rejection (opt-in, HA + env FUSION_LEADER_TOKEN_ENFORCE=1).
            self._check_leader_token(request)
            mode = ParallelMode.PIPELINE if req.mode == "pipeline" else ParallelMode.DATA
            # #65: pipeline not enabled → early-reject 400 (upstream /distributed/* unimplemented, fusion-mlx#621).
            # skips the downstream 404 path → task goes straight to FAILED; fail visibly here (Rule 12).
            if mode == ParallelMode.PIPELINE:
                _pipeline_enabled = (
                    bool(self._cluster_config.get("parallel.pipeline_enabled", False))
                    if self._cluster_config
                    else False
                )
                if not _pipeline_enabled:
                    raise HTTPException(
                        status_code=400,
                        detail="pipeline 模式未启用: 上游 /distributed/* 未实现 (fusion-mlx#621); "
                        "设 parallel.pipeline_enabled=true 且上游落地后启用",
                    )
                # #144: shard spec validation — fail at submit, not at dispatch.
                _validate_pipeline_request(req)
            # F2: user token → task.user takes the authenticated identity (client req.user ignored, anti-forgery audit
            # actor).
            # cluster token → req.user (internally trusted self-declaration, HA/CLI/agent paths).
            effective_user = user_actor if user_actor else req.user
            await self._resolve_tenant_quota(effective_user)
            # #84 sandbox delegation: X-Fusion-Target-Node hard pin + X-Fusion-Run-Id registration
            _pinned, _run_id = await _resolve_sandbox_headers(request, req.exclude_nodes, mode)
            _aa_prefix = self.master.aa_task_prefix()
            _aa_owner = self.master.aa_owner()
            _tid = f"{_aa_prefix}-task_{uuid.uuid4().hex[:12]}" if _aa_prefix else f"task_{uuid.uuid4().hex[:12]}"
            task = ClusterTask(
                task_id=_tid,
                name=req.name,
                mode=mode,
                model_name=req.model_name,
                model_id=req.model_id,
                timeout_seconds=req.timeout_seconds,
                user=effective_user,
                created_at=time.time(),
                required_capability=req.required_capability,
                preferred_node_id=req.preferred_node_id,
                # #31 retry node avoidance: pass the hard blacklist through
                exclude_nodes=list(req.exclude_nodes),
                priority=req.priority,
                tier=req.tier,
                task_type=req.task_type,
                owner_master=_aa_owner,
                params={
                    "prompt": req.prompt,
                    "messages": req.messages,
                    "max_tokens": req.max_tokens,
                    "temperature": req.temperature,
                    # #148: first-segment token ids — _dispatch_pipeline forwards it to
                    # pipeline_step on shard 0 (None for non-pipeline tasks).
                    "input_ids": req.input_ids,
                },
                batch_id=req.batch_id,
                # #144: shard spec reaches the scheduler — pipeline dispatch builds
                # layer_range/shard_index per segment from it.
                model_shards=list(req.model_shards),
                # #84: sandbox hard-pinned node (scheduler dispatches only to it, no rerouting)
                pinned_node_id=_pinned,
            )
            if _pinned:
                task.preferred_node_id = _pinned
            self._audit.log(
                actor=effective_user or "unknown",
                action="task_submit",
                path="/api/tasks/submit",
                method="POST",
                node_id="",
                result="ok",
                detail=(
                    f"task_id={task.task_id} model={req.model_name} mode={req.mode}"
                    f"{' pinned=' + _pinned if _pinned else ''}{' run_id=' + _run_id if _run_id else ''}"
                ),
            )
            # #71 idempotency: X-Idempotency-Key hit → reuse the existing task, no new one (client retries create no
            # duplicates).
            _idem_key = request.headers.get("x-idempotency-key", "").strip()
            if _idem_key:
                existing_id = await self.master.try_idempotency(_idem_key)
                if existing_id is not None:
                    existing = self.master.tasks.get(existing_id)
                    if existing is not None:
                        logger.info(f"#71 幂等命中, 复用任务: key={_idem_key!r} task_id={existing_id}")
                        return _task_to_resp(existing)
            ok = await self.master.assign_task(task)
            if not ok:
                raise HTTPException(status_code=503, detail="可用节点不足，任务分配失败")
            # #71 idempotency: register key → task_id after successful dispatch (later same-key retries reuse it).
            if _idem_key:
                await self.master.register_idempotency(_idem_key, task.task_id)
            # #84: run-id registration (attach/resume look up the task by run_id)
            if _run_id:
                await self.master.register_run_id(_run_id, task.task_id)
            # P1-H: task may enter the priority queue (no nodes/quota full) → return 202 with PENDING status.
            if task.status == TaskStatus.PENDING and task.task_id in {t.task_id for t in self.master._pending_queue}:
                resp = _task_to_resp(task)
                resp["queued"] = True
                return JSONResponse(status_code=202, content=resp)
            return _task_to_resp(task)

        # #79 test batch orchestration protocol — /api/test/batches/* (external platforms like fusion-autotest schedule
        # distributed tests).
        # reuses the existing scheduling core: each job in a batch = ClusterTask(task_type="test", batch_id=...),
        # dispatched via assign_task; retry/timeout/node-offline redispatch/fencing/circuit-breaking all inherited
        # (zero new failure logic).
        async def _build_test_batch(req: TestBatchSubmitRequest, request: Request) -> dict[str, Any]:
            user_actor = _enforce_user_rbac(request, "/api/test/batches", "POST")
            if not await _check_permission("master", "/api/tasks/submit", "POST"):
                self._audit.log(
                    actor="master",
                    action="permission_deny",
                    path="/api/test/batches",
                    method="POST",
                    result="denied",
                    detail="权限不足: test batch submit",
                )
                raise HTTPException(status_code=403, detail="权限不足: test batch submit")
            if self.master._election is not None and not self.master._is_leader:
                raise HTTPException(status_code=503, detail="standby 模式, 非 leader 拒绝测试批次提交")
            effective_user = user_actor if user_actor else req.user
            await self._resolve_tenant_quota(effective_user)
            _aa_prefix = self.master.aa_task_prefix()
            _aa_owner = self.master.aa_owner()
            _batch_id = (
                f"{_aa_prefix}-batch_{uuid.uuid4().hex[:12]}" if _aa_prefix else f"batch_{uuid.uuid4().hex[:12]}"
            )
            now = time.time()
            jobs_meta: list[TestJob] = []
            assignments: list[dict[str, Any]] = []
            queued_any = False
            assigned_any = False
            for idx, job in enumerate(req.jobs):
                if not job.command or not isinstance(job.command, list):
                    raise HTTPException(status_code=400, detail=f"job[{idx}].command 必须为非空 list[str]")
                _jid = job.job_id or f"job_{idx}_{uuid.uuid4().hex[:8]}"
                _tid = f"{_aa_prefix}-tjob_{uuid.uuid4().hex[:12]}" if _aa_prefix else f"tjob_{uuid.uuid4().hex[:12]}"
                task = ClusterTask(
                    task_id=_tid,
                    name=f"test-batch:{_jid}",
                    mode=ParallelMode.DATA,
                    timeout_seconds=float(job.timeout),
                    user=effective_user,
                    created_at=now,
                    required_capability=job.required_driver,
                    preferred_node_id=job.preferred_node_id,
                    exclude_nodes=list(job.exclude_nodes),
                    priority=req.priority,
                    tier=req.tier,
                    task_type="test",
                    owner_master=_aa_owner,
                    batch_id=_batch_id,
                    params={
                        "command": job.command,
                        "cwd": job.cwd,
                        "env": dict(job.env),
                        "timeout": job.timeout,
                    },
                )
                ok = await self.master.assign_task(task)
                jobs_meta.append(
                    TestJob(
                        job_id=_jid,
                        task_id=_tid,
                        required_driver=job.required_driver,
                        created_at=now,
                    )
                )
                node_id = task.assigned_nodes[0] if task.assigned_nodes else ""
                state = task.status.value if hasattr(task.status, "value") else str(task.status)
                if task.status == TaskStatus.PENDING and task.task_id in {
                    t.task_id for t in self.master._pending_queue
                }:
                    queued_any = True
                    state = "pending"
                if ok:
                    assigned_any = True
                assignments.append({"job_id": _jid, "task_id": _tid, "node_id": node_id, "state": state})
            batch = TestBatch(
                batch_id=_batch_id,
                created_at=now,
                owner_master=_aa_owner,
                jobs=jobs_meta,
            )
            self.master.register_test_batch(batch)
            self._audit.log(
                actor=effective_user or "unknown",
                action="test_batch_submit",
                path="/api/test/batches",
                method="POST",
                node_id="",
                result="ok",
                detail=f"batch_id={_batch_id} jobs={len(jobs_meta)}",
            )
            status = "pending"
            if not assigned_any and not queued_any:
                raise HTTPException(status_code=503, detail="可用节点不足, 批次内所有 job 派发失败")
            return {
                "batch_id": _batch_id,
                "status": status,
                "assignments": assignments,
            }

        @app.post("/api/test/batches", response_model=TestBatchResponse)
        async def submit_test_batch(req: TestBatchSubmitRequest, request: Request):
            _idem_key = request.headers.get("x-idempotency-key", "").strip()
            if _idem_key:
                existing_id = await self.master.try_idempotency(_idem_key)
                if existing_id is not None:
                    existing_batch = self.master.get_test_batch(existing_id)
                    if existing_batch is not None:
                        logger.info(f"#79 幂等命中, 复用批次: key={_idem_key!r} batch_id={existing_id}")
                        assignments = [
                            {
                                "job_id": j.job_id,
                                "task_id": j.task_id,
                                "node_id": j.node_id,
                                "state": "pending",
                            }
                            for j in existing_batch.jobs
                        ]
                        return {"batch_id": existing_id, "status": existing_batch.status, "assignments": assignments}
            result = await _build_test_batch(req, request)
            if _idem_key:
                await self.master.register_idempotency(_idem_key, result["batch_id"])
            code = 202 if any(a["state"] == "pending" for a in result["assignments"]) else 200
            return JSONResponse(status_code=code, content=result)

        @app.get("/api/test/batches/{batch_id}")
        async def get_test_batch(batch_id: str, request: Request):
            if not await _check_permission("master", "/api/tasks", "GET"):
                self._audit.log(
                    actor="master",
                    action="permission_deny",
                    path="/api/test/batches",
                    method="GET",
                    result="denied",
                    detail="权限不足: test batch status",
                )
                raise HTTPException(status_code=403, detail="权限不足: test batch status")
            batch = self.master.get_test_batch(batch_id)
            if batch is None:
                raise HTTPException(status_code=404, detail=f"测试批次 {batch_id} 不存在")
            status = batch.derive_status(self.master.tasks)
            assignments = []
            for j in batch.jobs:
                task = self.master.tasks.get(j.task_id)
                state = task.status.value if task and hasattr(task.status, "value") else "pending"
                node_id = task.assigned_nodes[0] if task and task.assigned_nodes else j.node_id
                assignments.append({"job_id": j.job_id, "task_id": j.task_id, "node_id": node_id, "state": state})
            return {"batch_id": batch_id, "status": status, "assignments": assignments}

        @app.get("/api/test/batches/{batch_id}/report")
        async def get_test_batch_report(batch_id: str, request: Request):
            if not await _check_permission("master", "/api/tasks", "GET"):
                self._audit.log(
                    actor="master",
                    action="permission_deny",
                    path="/api/test/batches/report",
                    method="GET",
                    result="denied",
                    detail="权限不足: test batch report",
                )
                raise HTTPException(status_code=403, detail="权限不足: test batch report")
            batch = self.master.get_test_batch(batch_id)
            if batch is None:
                raise HTTPException(status_code=404, detail=f"测试批次 {batch_id} 不存在")
            status = batch.derive_status(self.master.tasks)
            summary = {"total": len(batch.jobs), "passed": 0, "failed": 0, "running": 0, "pending": 0}
            job_reports = []
            for j in batch.jobs:
                task = self.master.tasks.get(j.task_id)
                state = task.status.value if task and hasattr(task.status, "value") else "pending"
                result_obj = None
                error = ""
                exit_code = None
                if task:
                    result_obj = task.result if isinstance(task.result, dict) else None
                    error = task.error or ""
                    if isinstance(result_obj, dict):
                        # _dispatch_data wraps result={"outputs":[{exit_code,...}], ...};
                        # take the exit_code of the first output (DATA single-node dispatch).
                        outputs = result_obj.get("outputs") or []
                        if outputs and isinstance(outputs[0], dict):
                            exit_code = outputs[0].get("exit_code")
                        else:
                            exit_code = result_obj.get("exit_code")
                    node_id = task.assigned_nodes[0] if task.assigned_nodes else j.node_id
                else:
                    node_id = j.node_id
                if state == "completed" and exit_code == 0:
                    summary["passed"] += 1
                elif state in ("failed", "timeout", "cancelled"):
                    summary["failed"] += 1
                elif state == "running":
                    summary["running"] += 1
                else:
                    summary["pending"] += 1
                job_reports.append(
                    {
                        "job_id": j.job_id,
                        "task_id": j.task_id,
                        "node": node_id,
                        "state": state,
                        "result": result_obj,
                        "error": error,
                        "exit_code": exit_code,
                    }
                )
            return {"batch_id": batch_id, "status": status, "summary": summary, "jobs": job_reports}

        @app.get("/api/tasks")
        async def list_tasks():
            all_tasks = await self.master.snapshot_tasks()
            return {
                "total": len(all_tasks),
                "tasks": [_task_to_resp(t) for t in all_tasks],
            }

        # P1-18 (audit §5.5): task status SSE push — clients learn FAILED/COMPLETED without polling.
        # must register before /api/tasks/{task_id}, else "events" is captured by the path param.
        # BearerAuthMiddleware already covers /api/* (only health/docs exempt); SSE auth matches other endpoints.
        # ── #82 resident-node session register/handoff — cowork registers origin sessions here; laptop offline → hand
        # off to resident node ──

        @app.post("/api/sessions")
        async def register_session(req: SessionRegisterRequest, request: Request):
            actor = _enforce_user_rbac(request, "/api/sessions", "POST")
            if not req.session_id:
                raise HTTPException(status_code=400, detail="session_id 不可为空")
            if req.origin_node and not is_safe_path_segment(req.origin_node):
                raise HTTPException(status_code=400, detail=f"非法 origin_node: {req.origin_node!r}")
            if req.host_node and not is_safe_path_segment(req.host_node):
                raise HTTPException(status_code=400, detail=f"非法 host_node: {req.host_node!r}")
            session = await self.master.register_session(
                session_id=req.session_id,
                origin_node=req.origin_node,
                host_node=req.host_node,
                owner=actor or req.owner,
                meta=req.meta,
            )
            self._audit.log(
                actor=actor or req.session_id,
                action="session_register",
                path="/api/sessions",
                method="POST",
                result="ok",
                detail=f"session={req.session_id} origin={req.origin_node} host={req.host_node}",
            )
            return {"status": "ok", "session": session}

        @app.get("/api/sessions")
        async def list_sessions(request: Request):
            _enforce_user_rbac(request, "/api/sessions", "GET")
            sessions = await self.master.list_sessions()
            return {"status": "ok", "sessions": sessions}

        @app.get("/api/sessions/{session_id}")
        async def get_session(session_id: str, request: Request):
            _enforce_user_rbac(request, "/api/sessions", "GET")
            if not is_safe_path_segment(session_id):
                raise HTTPException(status_code=400, detail=f"非法 session_id: {session_id!r}")
            session = await self.master.get_session(session_id)
            if session is None:
                raise HTTPException(status_code=404, detail=f"会话不存在: {session_id}")
            return {"status": "ok", "session": session}

        @app.post("/api/sessions/{session_id}/handoff")
        async def handoff_session(session_id: str, req: SessionHandoffRequest, request: Request):
            actor = _enforce_user_rbac(request, "/api/sessions", "POST")
            if not is_safe_path_segment(session_id):
                raise HTTPException(status_code=400, detail=f"非法 session_id: {session_id!r}")
            if not is_safe_path_segment(req.target_node_id):
                raise HTTPException(status_code=400, detail=f"非法 target_node_id: {req.target_node_id!r}")
            try:
                session = await self.master.handoff_session(session_id, req.target_node_id)
            except KeyError:
                raise HTTPException(status_code=404, detail=f"会话不存在: {session_id}")
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))
            self._audit.log(
                actor=actor or session_id,
                action="session_handoff",
                path="/api/sessions/handoff",
                method="POST",
                result="ok",
                detail=f"session={session_id} target={req.target_node_id}",
            )
            return {"status": "ok", "session": session}

        @app.delete("/api/sessions/{session_id}")
        async def close_session(session_id: str, request: Request):
            actor = _enforce_user_rbac(request, "/api/sessions", "DELETE")
            if not is_safe_path_segment(session_id):
                raise HTTPException(status_code=400, detail=f"非法 session_id: {session_id!r}")
            try:
                session = await self.master.close_session(session_id)
            except KeyError:
                raise HTTPException(status_code=404, detail=f"会话不存在: {session_id}")
            self._audit.log(
                actor=actor or session_id,
                action="session_close",
                path="/api/sessions",
                method="DELETE",
                result="ok",
                detail=f"session={session_id}",
            )
            return {"status": "ok", "session": session}

        # ── #84 cluster-side shared session store — transcript/checkpoint carrier for agent-studio cross-node resume ──
        # Master is the sole authoritative store; consumers on any node hydrate/write back over Bearer directly to
        # master.
        # semantics align with the fusion-agent-studio SessionStore adapter (list/get/put/delete/fork).
        # RBAC: read = task:list (VIEWER ok), write/delete/fork = task:submit (USER up).

        @app.get("/api/v1/session-store")
        async def session_store_list(request: Request, limit: int = 50):
            _enforce_user_rbac(request, "/api/v1/session-store", "GET")
            sessions = self.session_store.list_sessions(limit=limit)
            return {"status": "ok", "sessions": sessions, "total": len(sessions)}

        @app.get("/api/v1/session-store/{session_id}")
        async def session_store_get(session_id: str, request: Request):
            _enforce_user_rbac(request, "/api/v1/session-store", "GET")
            if not is_safe_path_segment(session_id):
                raise HTTPException(status_code=400, detail=f"非法 session_id: {session_id!r}")
            session = self.session_store.get_session(session_id)
            if session is None:
                raise HTTPException(status_code=404, detail=f"会话不存在: {session_id}")
            return {"status": "ok", "session": session}

        @app.put("/api/v1/session-store/{session_id}")
        async def session_store_put(session_id: str, session: dict[str, Any], request: Request):
            actor = _enforce_user_rbac(request, "/api/v1/session-store", "PUT")
            if not is_safe_path_segment(session_id):
                raise HTTPException(status_code=400, detail=f"非法 session_id: {session_id!r}")
            if str(session.get("id", "") or "") != session_id:
                raise HTTPException(
                    status_code=400,
                    detail=f"会话 id 不匹配: body={session.get('id')!r} path={session_id!r}",
                )
            stored = self.session_store.put_session(session)
            self._audit.log(
                actor=actor or session_id,
                action="session_store_put",
                path="/api/v1/session-store",
                method="PUT",
                node_id="",
                result="ok",
                detail=f"session={session_id} messages={len(stored.get('messages') or [])}",
            )
            return {"status": "ok", "session": stored}

        @app.delete("/api/v1/session-store/{session_id}")
        async def session_store_delete(session_id: str, request: Request):
            actor = _enforce_user_rbac(request, "/api/v1/session-store", "DELETE")
            if not is_safe_path_segment(session_id):
                raise HTTPException(status_code=400, detail=f"非法 session_id: {session_id!r}")
            if not self.session_store.delete_session(session_id):
                raise HTTPException(status_code=404, detail=f"会话不存在: {session_id}")
            self._audit.log(
                actor=actor or session_id,
                action="session_store_delete",
                path="/api/v1/session-store",
                method="DELETE",
                node_id="",
                result="ok",
                detail=f"session={session_id}",
            )
            return {"status": "ok", "deleted": session_id}

        @app.post("/api/v1/session-store/{session_id}/fork")
        async def session_store_fork(session_id: str, request: Request):
            actor = _enforce_user_rbac(request, "/api/v1/session-store", "POST")
            if not is_safe_path_segment(session_id):
                raise HTTPException(status_code=400, detail=f"非法 session_id: {session_id!r}")
            forked = self.session_store.fork_session(session_id)
            if forked is None:
                raise HTTPException(status_code=404, detail=f"会话不存在: {session_id}")
            self._audit.log(
                actor=actor or session_id,
                action="session_store_fork",
                path="/api/v1/session-store",
                method="POST",
                node_id="",
                result="ok",
                detail=f"from={session_id} to={forked.get('id')}",
            )
            return {"status": "ok", "session": forked}

        # #84 sandbox delegation run query — X-Fusion-Run-Id → task status (for attach/resume).
        @app.get("/api/v1/runs/{run_id}")
        async def run_lookup(run_id: str, request: Request):
            _enforce_user_rbac(request, "/api/v1/runs", "GET")
            if not is_safe_path_segment(run_id):
                raise HTTPException(status_code=400, detail=f"非法 run_id: {run_id!r}")
            task = self.master.get_task_by_run_id(run_id)
            if task is None:
                raise HTTPException(status_code=404, detail=f"run 不存在: {run_id}")
            return {"status": "ok", "run_id": run_id, "task": _task_to_resp(task)}

        @app.get("/api/tasks/events")
        async def task_events():
            async def event_stream():
                q = self.master.subscribe_task_events()
                logger.info("SSE /api/tasks/events 客户端连接")
                try:
                    yield 'event: ready\ndata: {"event":"ready"}\n\n'
                    while True:
                        try:
                            payload = await asyncio.wait_for(q.get(), timeout=15.0)
                        except TimeoutError:
                            yield ": keepalive\n\n"
                            continue
                        yield f"event: {payload['event']}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n"
                except asyncio.CancelledError:
                    logger.info("SSE /api/tasks/events 客户端断开")
                    raise
                finally:
                    self.master.unsubscribe_task_events(q)

            return StreamingResponse(
                event_stream(),
                media_type="text/event-stream",
                headers={
                    "Cache-Control": "no-cache",
                    "X-Accel-Buffering": "no",
                    "Connection": "keep-alive",
                },
            )

        @app.get("/api/tasks/{task_id}")
        async def get_task(task_id: str, request: Request):
            # P2-8 (audit §3.4): plain {task_id} detail read → task:list (VIEWER readable).
            _enforce_user_rbac(request, "/api/tasks/" + task_id, "GET")
            task = await self.master.get_task(task_id)
            if not task:
                raise HTTPException(status_code=404, detail=f"任务 {task_id} 不存在")
            return _task_to_resp(task)

        # F3 (#27): /v1/chat/completions lightweight proxy — unified inference entry, uses the select_nodes routing
        # strategy.
        # not the task pipeline (synchronous return, no self.tasks/persistence/priority queue).
        # flow: user token auth (chat:complete; VIEWER→403) → tenant in-flight quota (429 over limit)
        # → select_nodes(DATA, count=1) → forward to the selected node agent /api/v1/chat/completions
        # → agent FusionMLXBackend.chat → native OpenAI format returned directly / streamed through.
        # cluster tokens also pass (internal calls, no user quota gate) — via node-RBAC (master full access).
        @app.post("/v1/chat/completions")
        async def chat_completions_proxy(req: ChatCompletionsProxyRequest, request: Request):
            user_actor = _enforce_user_rbac(request, "/v1/chat/completions", "POST")
            # #180: quota attribution. User tokens attribute to themselves; cluster tokens (gateway
            # delegation, fusion-gateway#119) attribute to the X-Fusion-Tenant identity header — but
            # only when security.trusted_identity_headers is on. The header is trusted BECAUSE the
            # call already holds the cluster shared token (internal-service auth); arbitrary client
            # identity never reaches this path. Gate on + missing/invalid header → 403 (no accidental
            # quota bypass). Gate off → cluster tokens keep unlimited quota (backward compat).
            quota_user = user_actor
            if not quota_user and self._trusted_identity_headers:
                tenant = request.headers.get("x-fusion-tenant", "").strip()
                if not tenant or not is_safe_path_segment(tenant):
                    raise HTTPException(
                        status_code=403,
                        detail="受信任身份头已启用: 内部推理调用须携带合法 X-Fusion-Tenant 头",
                    )
                quota_user = f"tenant:{tenant}"
            # tenant in-flight quota: gates attributed callers (user tokens / gateway tenants). 0=unlimited,
            # pass through.
            if quota_user:
                if not await self.master.acquire_chat_slot(quota_user):
                    self._audit.log(
                        actor=quota_user,
                        action="chat_quota_exceeded",
                        path="/v1/chat/completions",
                        method="POST",
                        result="denied",
                        detail=f"租户在途推理配额满: user={quota_user}",
                    )
                    raise HTTPException(status_code=429, detail="租户推理并发配额已满, 稍后重试")

            # slot held (user token). Uniform try/finally release: streaming releases inside _relay (generator
            # lifetime),
            # non-streaming/errors release in this finally. stream_released flag prevents double release.
            stream_released = False
            try:
                # node selection: DATA single node, reuses existing routing strategy (load/locality-first/ban
                # filtering). #179: model-aware — only nodes reporting the requested model stay candidates;
                # zero candidates = explicit model-unavailable response before any generation.
                nodes = await self.master.select_nodes(ParallelMode.DATA, count=1, model_name=req.model)
                if not nodes:
                    raise HTTPException(status_code=503, detail=f"模型 {req.model} 无可用节点 (模型感知选择)")
                node = nodes[0]
                # outbound SSRF guard — build_safe_url + is_safe_peer_host (same as dispatch).
                if not is_safe_peer_host(node.ip_address):
                    raise HTTPException(status_code=503, detail=f"节点 {node.node_id} 非安全对端")
                url = build_safe_url(mtls_scheme(), node.ip_address, node.port, "/api/v1/chat/completions")
                # reuses the dispatch connection pool + token (tests monkeypatch _get_dispatch_http to intercept
                # outbound).
                client = await self.master._get_dispatch_http()
                token = self.master._get_dispatch_token()
                headers = {
                    "Authorization": f"Bearer {token}",
                    "X-Node-Id": "master",
                    "X-Node-Role": "master",
                }
                payload = {
                    "model": req.model,
                    "messages": req.messages,
                    "temperature": req.temperature,
                    "max_tokens": req.max_tokens,
                    "stream": req.stream,
                    "extra": req.extra,
                }
                # #179: contract-v1 passthrough fields — non-None values forwarded via extra (agent
                # ALLOWED_EXTRA_KEYS admits them; fusion-mlx consumes the OpenAI fields natively).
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
                    value = getattr(req, field_name)
                    if value is not None:
                        payload["extra"][field_name] = value
                # P1-3 (audit §3.7): chat proxy path optional PII scrubbing (config security.http_pii_scrub, default
                # off).
                if self.master._is_http_pii_scrub_enabled():
                    scrubber = self.master._get_pii_scrubber()
                    scrubbed_msgs, hits = scrubber.scrub_value(payload["messages"])
                    if hits:
                        payload["messages"] = scrubbed_msgs
                        logger.info(f"P1-3 chat 代理 messages 脱敏命中: {hits}")
                self._audit.log(
                    actor=user_actor or "master",
                    action="chat",
                    path="/v1/chat/completions",
                    method="POST",
                    node_id=node.node_id,
                    result="ok",
                    detail=f"model={req.model} stream={req.stream} quota_user={quota_user or 'unlimited'}",
                )
                logger.info(
                    f"chat 代理转发: user={user_actor!r} → node={node.node_id} model={req.model} stream={req.stream}"
                )
                if req.stream:
                    # streaming: forward agent SSE bytes to the client. stream lifetime bound to the generator (taken
                    # only while aiter_raw consumes),
                    # slot released in _relay finally (fires on generator end/disconnect).
                    async def _relay():
                        try:
                            async with client.stream(
                                "POST", url, json=payload, headers=headers, timeout=None
                            ) as upstream:
                                async for chunk in upstream.aiter_raw():
                                    yield chunk
                        except Exception as e:
                            logger.error(f"chat 流式代理失败: {e}")
                            yield b'data: {"error":"internal"}\n\n'
                        finally:
                            if quota_user:
                                await self.master.release_chat_slot(quota_user)

                    stream_released = True  # streaming slot released by _relay, outer finally skips
                    return StreamingResponse(
                        _relay(),
                        media_type="text/event-stream",
                        headers={"X-Fusion-Chat-Contract": "v1"},
                    )
                # non-streaming: fetch the agent response synchronously, return native OpenAI format directly.
                resp = await client.post(url, json=payload, headers=headers, timeout=120.0)
                if resp.status_code == 429:
                    raise HTTPException(status_code=429, detail="推理后端限流, 稍后重试")
                if resp.status_code != 200:
                    raise HTTPException(status_code=502, detail=f"agent 推理失败: {resp.status_code} {resp.text[:200]}")
                # #179: contract version header on every proxied response.
                return JSONResponse(content=resp.json(), headers={"X-Fusion-Chat-Contract": "v1"})
            except HTTPException:
                raise
            except Exception as e:
                logger.error(f"chat 代理失败: {e}")
                raise HTTPException(status_code=502, detail=f"推理代理失败: {str(e)[:200]}")
            finally:
                # non-streaming/errors (incl. 503/502) release the slot; streaming slot already released in _relay
                # finally (skip to avoid double).
                if quota_user and not stream_released:
                    await self.master.release_chat_slot(quota_user)

        # #179: cluster model inventory — OpenAI-format aggregation over nodes' reported model lists.
        # Gateway uses this for /v1/models aggregation and model-aware routing decisions.
        @app.get("/v1/models")
        async def cluster_models_inventory(request: Request):
            _enforce_user_rbac(request, "/v1/models", "GET")
            models = self.master.cluster_models()
            now = int(time.time())
            return {
                "object": "list",
                "data": [{"id": m, "object": "model", "created": now, "owned_by": "fusion-multi-node"} for m in models],
            }

        @app.post("/api/tasks/{task_id}/cancel")
        async def cancel_task(task_id: str, req: TaskCancelRequest, request: Request):
            # F2: user token per-user RBAC; VIEWER lacks task:cancel → 403.
            user_actor = _enforce_user_rbac(request, "/api/tasks/cancel", "POST")
            if not await _check_permission("master", "/api/tasks/cancel", "POST"):
                self._audit.log(
                    actor="master",
                    action="permission_deny",
                    path="/api/tasks/cancel",
                    method="POST",
                    result="denied",
                    detail="权限不足: task cancel",
                )
                raise HTTPException(status_code=403, detail="权限不足: task cancel")
            # #77: per-leader token stale-write rejection (opt-in, HA + env FUSION_LEADER_TOKEN_ENFORCE=1).
            self._check_leader_token(request)
            task = await self.master.get_task(task_id)
            if not task:
                raise HTTPException(status_code=404, detail=f"任务 {task_id} 不存在")
            # snapshot affected nodes before cancel (cancel_task clears assigned_nodes), notify nodes to abort running
            # inference after
            affected_nodes = []
            if task:
                affected_nodes = list(task.assigned_nodes)
                for sid in getattr(task, "sub_tasks", []) or []:
                    sub = await self.master.get_task(sid)
                    if sub:
                        affected_nodes.extend(sub.assigned_nodes)
            ok = await self.master.cancel_task(task_id, reason=req.reason, cancel_sub_tasks=True)
            if not ok:
                raise HTTPException(status_code=400, detail=f"任务 {task_id} 取消失败")
            self._audit.log(
                actor=user_actor or "master",
                action="task_cancel",
                path="/api/tasks/cancel",
                method="POST",
                node_id="",
                result="ok",
                detail=f"task_id={task_id} reason={req.reason}",
            )
            # R4: propagate cancel to running nodes (real abort, not a no-op).
            # dedupe (subtask assigned_nodes may overlap), one shared AsyncClient + asyncio.gather concurrent
            # notification.
            unique_nodes = list(dict.fromkeys(affected_nodes))
            node_snapshots = {nid: await self.master.get_node(nid) for nid in unique_nodes}
            targets = [(nid, node) for nid, node in node_snapshots.items() if node]

            async def _notify(client, nid, node):
                try:
                    # H2 (AR #24): outbound SSRF guard — no bare f-strings, go through build_safe_url+is_safe_peer_host
                    if not is_safe_peer_host(node.ip_address):
                        logger.warning(f"取消通知跳过非安全对端: {nid} ({node.ip_address!r})")
                        return None
                    url = build_safe_url(mtls_scheme(), node.ip_address, node.port, "/api/tasks/cancel")
                    resp = await client.post(
                        url,
                        json={"task_id": task_id},
                        headers={
                            "Authorization": f"Bearer {self._shared_token}",
                            "X-Node-Id": "master",
                            "X-Node-Role": "master",
                        },
                    )
                    if resp.status_code == 200:
                        return nid
                    logger.warning(f"节点 {nid} 取消通知失败: {resp.status_code}")
                except Exception as e:
                    logger.warning(f"节点 {nid} 取消通知异常: {e}")
                return None

            import asyncio

            import httpx

            notified = []
            if targets:
                async with httpx.AsyncClient(trust_env=False, timeout=5.0, **mtls_client_kwargs()) as client:
                    results = await asyncio.gather(*[_notify(client, nid, node) for nid, node in targets])
                    notified = [r for r in results if r]
            return {"status": "cancelled", "task_id": task_id, "notified_nodes": notified}

        # M4-04 task degradation
        @app.post("/api/tasks/{task_id}/degrade")
        async def degrade_task(task_id: str, request: Request):
            # F2: user token per-user RBAC; USER lacks task:degrade → 403, ADMIN has it.
            _enforce_user_rbac(request, "/api/tasks/degrade", "POST")
            ok = await self.master.degrade_task(task_id)
            if not ok:
                raise HTTPException(status_code=400, detail=f"任务 {task_id} 降级失败")
            return {"status": "ok", "task_id": task_id}

        @app.post("/api/tasks/{task_id}/migrate")
        async def migrate_task(task_id: str, request: Request):
            # F2: user token per-user RBAC; USER lacks task:migrate → 403, ADMIN has it.
            user_actor = _enforce_user_rbac(request, "/api/tasks/migrate", "POST")
            if not await _check_permission("master", "/api/tasks/migrate", "POST"):
                raise HTTPException(status_code=403, detail="权限不足: task migrate")
            ok = await self.master.migrate_task(task_id)
            if not ok:
                raise HTTPException(status_code=500, detail="任务迁移失败")
            self._audit.log(
                actor=user_actor or "master",
                action="task_migrate",
                path="/api/tasks/migrate",
                method="POST",
                node_id="",
                result="ok",
                detail=f"task_id={task_id}",
            )
            return {"status": "ok", "task_id": task_id}

        # ── KV cache ──

        @app.post("/api/kv/register")
        async def register_kv(req: KVRegisterRequest, request: Request):
            _enforce_user_rbac(request, "/api/kv/register", "POST")
            entry = KVCacheEntry(
                cache_id=req.cache_id,
                model_name=req.model_name,
                node_id=req.node_id,
                created_at=time.time(),
                size_mb=req.size_mb,
                ttl_seconds=req.ttl_seconds,
            )
            await self.master.register_kv_cache(entry)
            return {"status": "ok", "cache_id": req.cache_id}

        @app.get("/api/kv/find/{model_name}")
        async def find_kv(model_name: str, request: Request):
            _enforce_user_rbac(request, "/api/kv/find", "GET")
            entry = await self.master.find_kv_cache(model_name)
            if not entry:
                raise HTTPException(status_code=404, detail=f"模型 {model_name} 无可用 KV 缓存")
            return {
                "cache_id": entry.cache_id,
                "model_name": entry.model_name,
                "node_id": entry.node_id,
                "size_mb": entry.size_mb,
                "access_count": entry.access_count,
            }

        @app.post("/api/kv/sync")
        async def sync_kv(req: KVSyncRequest, request: Request):
            _enforce_user_rbac(request, "/api/kv/sync", "POST")
            # GAP-7 (#33): cross-node KV tensor sync — master orchestrates source agent /api/kv/export → target
            # /api/kv/import.
            # standby guard (non-leader rejects dispatch-type operations).
            if self.master._election is not None and not self.master._is_leader:
                raise HTTPException(status_code=503, detail="standby master 不执行 KV 同步")
            ok = await self.master.sync_kv_cache(
                req.cache_id,
                req.model_name,
                req.source_node_id,
                req.size_mb,
                req.target_node_id,
            )
            self._audit.log(
                actor="master",
                action="kv_sync",
                path="/api/kv/sync",
                method="POST",
                node_id=req.source_node_id,
                result="ok" if ok else "failed",
                detail=f"cache_id={req.cache_id} source={req.source_node_id} target={req.target_node_id or 'auto'}",
            )
            return {"status": "ok" if ok else "skip", "synced": 1 if ok else 0}

        # ── Cluster stats ──

        @app.get("/api/cluster/stats")
        async def cluster_stats():
            return await self.master.get_stats()

        # ── #76/#77 leader credentials endpoint ──
        # clients (Fusion Studio) fetch current epoch/leader_id/leader_token after failover, then send writes with
        # X-Leader-Token.
        @app.get("/api/leader/credentials")
        async def leader_credentials(request: Request):
            _enforce_user_rbac(request, "/api/leader/credentials", "GET")
            return {
                "epoch": self.master.leader_epoch(),
                "leader_id": self.master.current_leader_id(),
                "leader_token": self.master.leader_token(),
                "is_leader": self.master._is_leader,
                "enforce": self.master.leader_token_enforce(),
            }

        # ── M7-06 monitoring API ──

        @app.get("/api/v1/cluster/stats", response_model=V1ClusterStatsResponse)
        async def v1_cluster_stats():
            stats = await self.master.get_stats()
            online = stats.get("online_nodes", 0)
            total = stats.get("total_nodes", 0)
            active = stats.get("active_tasks", 0)
            total_mem = stats.get("total_memory_gb", 0.0)
            avail_mem = stats.get("available_memory_gb", 0.0)
            return {
                "cluster": {
                    "online_nodes": online,
                    "total_nodes": total,
                    "active_tasks": active,
                    "total_memory_gb": round(total_mem, 2),
                    "available_memory_gb": round(avail_mem, 2),
                    "utilization": round(1.0 - avail_mem / max(total_mem, 0.01), 4) if total_mem > 0 else 0.0,
                    # #76: leader epoch + leader_id + is_leader (clients deterministically reject stale leader
                    # responses).
                    "epoch": stats.get("epoch", 0),
                    "leader_id": stats.get("leader_id", ""),
                    "is_leader": stats.get("is_leader", True),
                    # #77: per-leader token (refresh after failover; old token submit → 409, opt-in enforce).
                    "leader_token": stats.get("leader_token", ""),
                },
                "tasks": {
                    "total": stats.get("total_tasks", 0),
                    "completed": stats.get("completed_tasks", 0),
                    "failed": stats.get("failed_tasks", 0),
                },
                "load_summary": stats.get("load_summary", {}),
            }

        # ── S2 Prometheus metrics endpoint ──
        # cluster-level aggregates: node count/task states/KV pool/memory/dispatch latency quantiles/retry count.
        # plain-text 0.0.4 exposition, no external deps. Bearer auth not exempted (internal scrapers carry the token).

        @app.get("/api/v1/metrics")
        async def prometheus_metrics(request: Request):
            _enforce_user_rbac(request, "/api/v1/metrics", "GET")
            from fastapi.responses import PlainTextResponse

            body = await self.master.get_prometheus_metrics()
            return PlainTextResponse(content=body, media_type="text/plain; version=0.0.4; charset=utf-8")

        @app.get("/api/v1/nodes/{node_id}/metrics")
        async def node_metrics(node_id: str, request: Request):
            _enforce_user_rbac(request, "/api/v1/nodes/metrics", "GET")
            node = await self.master.get_node(node_id)
            if not node:
                raise HTTPException(status_code=404, detail=f"节点 {node_id} 不存在")
            load = self.master.load_router._metrics.get(node_id)
            result = {
                "node_id": node_id,
                "status": node.status.value,
                "role": node.role,
                "score": node.score,
                "available_memory_gb": node.available_memory_gb,
                "total_memory_gb": node.total_memory_gb,
                "active_tasks": node.active_tasks,
                "max_tasks": node.max_tasks,
                "network_rtt_ms": node.network_rtt_ms,
                # #64: real MLX Metal memory (derived from unified memory)
                "gpu_memory_used_gb": node.gpu_memory_used_gb,
                "gpu_memory_total_gb": node.gpu_memory_total_gb,
                "draining": node.draining,
            }
            if load:
                result["load_metrics"] = {
                    "uma_used_ratio": load.uma_used_ratio,
                    "cpu_percent": load.cpu_percent,
                    "metal_util": load.metal_util,
                    "task_queue_len": load.task_queue_len,
                    "net_rtt_ms": load.net_rtt_ms,
                }
            return result

        @app.get("/api/v1/tasks/{task_id}/progress", response_model=V1TaskProgressResponse)
        async def task_progress(task_id: str, request: Request):
            # P2-8 (audit §3.4): progress read subpath → task:list (VIEWER readable).
            _enforce_user_rbac(request, "/api/v1/tasks/" + task_id + "/progress", "GET")
            task = await self.master.get_task(task_id)
            if not task:
                raise HTTPException(status_code=404, detail=f"任务 {task_id} 不存在")
            total_shards = len(task.sub_tasks) if task.sub_tasks else 1
            completed_shards = 0
            for stid in task.sub_tasks:
                st = await self.master.get_task(stid)
                if st and st.status == TaskStatus.COMPLETED:
                    completed_shards += 1
            progress = completed_shards / max(total_shards, 1)
            elapsed = time.time() - task.started_at if task.started_at > 0 else 0.0
            remaining = max(task.timeout_seconds - elapsed, 0.0) if task.started_at > 0 else task.timeout_seconds
            return {
                "task_id": task_id,
                "name": task.name,
                "status": task.status.value,
                "progress": round(progress, 3),
                "total_shards": total_shards,
                "completed_shards": completed_shards,
                "assigned_nodes": task.assigned_nodes,
                "elapsed_seconds": round(elapsed, 1),
                "remaining_seconds": round(remaining, 1),
                "model_name": task.model_name,
            }

        @app.get("/api/v1/tasks/{task_id}/timeline")
        async def task_timeline(task_id: str, request: Request):
            # P2-8 (audit §3.4): timeline read subpath → task:list (VIEWER readable).
            _enforce_user_rbac(request, "/api/v1/tasks/" + task_id + "/timeline", "GET")
            task = await self.master.get_task(task_id)
            if not task:
                raise HTTPException(status_code=404, detail=f"任务 {task_id} 不存在")
            events = []
            if task.created_at > 0:
                events.append(
                    {
                        "timestamp": task.created_at,
                        "event": "created",
                        "detail": f"mode={task.mode.value}",
                    }
                )
            if task.started_at > 0:
                events.append(
                    {
                        "timestamp": task.started_at,
                        "event": "started",
                        "detail": f"nodes={task.assigned_nodes}",
                    }
                )
            if task.degraded_from_model:
                events.append(
                    {
                        "timestamp": task.started_at or task.created_at,
                        "event": "degraded",
                        "detail": f"{task.degraded_from_model} → {task.model_name}",
                    }
                )
            for sub_id in task.sub_tasks:
                sub = await self.master.get_task(sub_id)
                if sub:
                    if sub.started_at > 0:
                        events.append(
                            {
                                "timestamp": sub.started_at,
                                "event": "subtask_started",
                                "detail": f"sub_task={sub_id}",
                            }
                        )
                    if sub.completed_at > 0:
                        events.append(
                            {
                                "timestamp": sub.completed_at,
                                "event": "subtask_completed",
                                "detail": f"sub_task={sub_id}",
                            }
                        )
            if task.completed_at > 0:
                # P3-29: PARTIAL gets its own event type (not failed — has partial results)
                if task.status == TaskStatus.COMPLETED:
                    event_type = "completed"
                elif task.status == TaskStatus.PARTIAL:
                    event_type = "partial"
                else:
                    event_type = "failed"
                events.append(
                    {
                        "timestamp": task.completed_at,
                        "event": event_type,
                        "detail": task.error or "",
                    }
                )
            events.sort(key=lambda e: e["timestamp"])
            return {
                "task_id": task_id,
                "name": task.name,
                "status": task.status.value,
                "events": events,
            }

        # M8-02 log export
        @app.get("/api/v1/observability/logs/export")
        async def export_logs(request: Request, fmt: str = "json", since: float = 0.0, node_id: str = ""):
            _enforce_user_rbac(request, "/api/v1/observability/logs/export", "GET")
            obs = getattr(self.master, "_observability", None)
            if not obs:
                raise HTTPException(status_code=503, detail="observability not initialized")
            try:
                result = obs.export_logs(fmt=fmt, since=since, node_id=node_id)
                if fmt == "csv":
                    from fastapi.responses import PlainTextResponse

                    return PlainTextResponse(content=result, media_type="text/csv")
                return {"logs": result, "count": len(result)}
            except Exception as e:
                raise HTTPException(status_code=500, detail=str(e))

        # M8-03 optimization suggestions
        @app.get("/api/v1/observability/suggestions", response_model=V1ObservabilitySuggestionsResponse)
        async def get_optimization_suggestions():
            obs = getattr(self.master, "_observability", None)
            if not obs:
                return {"suggestions": [], "error": "observability not initialized"}
            try:
                suggestions = obs.generate_optimization_suggestions()
                return {"suggestions": suggestions}
            except Exception as e:
                return {"suggestions": [], "error": str(e)}

        # M8 active alerts query
        @app.get("/api/v1/observability/alerts")
        async def get_active_alerts(severity: str = ""):
            obs = getattr(self.master, "_observability", None)
            if not obs:
                return {"alerts": [], "error": "observability not initialized"}
            try:
                raw_alerts = obs.get_active_alerts(severity=severity)
                alerts = []
                for a in raw_alerts:
                    alerts.append(
                        {
                            "alert_id": a.alert_id,
                            "severity": a.severity,
                            "title": a.title,
                            "message": a.message,
                            "node_id": a.node_id,
                            "created_at": a.created_at,
                            "resolved": a.resolved,
                        }
                    )
                return {"alerts": alerts, "count": len(alerts)}
            except Exception as e:
                return {"alerts": [], "error": str(e)}

        # ── F4 (#32): /api/v1 cluster control contract — typed response_model, covering 9 operations ──
        # agent-studio cluster_server can bridge a real multi-node cluster on this (replacing the in-memory dev
        # cluster).
        # reuses underlying master methods + existing auth helpers (_enforce_user_rbac / _check_permission),
        # only adding response_model typing. Old /api/* routes kept for backward compat (raw dict).
        @app.get("/api/v1/nodes", response_model=V1NodeListResponse)
        async def v1_list_nodes():
            online = await self.master.get_online_nodes()
            all_nodes = await self.master.snapshot_nodes()
            # #76: each node entry carries epoch/leader_id (same value within one cluster view).
            epoch = self.master.leader_epoch()
            leader_id = self.master.current_leader_id()
            nodes_out = []
            for n in all_nodes:
                entry = _node_to_resp(n)
                entry["epoch"] = epoch
                entry["leader_id"] = leader_id
                nodes_out.append(entry)
            return {
                "total": len(all_nodes),
                "online": len(online),
                "nodes": nodes_out,
                "epoch": epoch,
                "leader_id": leader_id,
                "is_leader": self.master._is_leader,
            }

        @app.get("/api/v1/nodes/{node_id}", response_model=V1NodeResponse)
        async def v1_get_node(node_id: str):
            node = await self.master.get_node(node_id)
            if not node:
                raise HTTPException(status_code=404, detail=f"节点 {node_id} 不存在")
            entry = _node_to_resp(node)
            entry["epoch"] = self.master.leader_epoch()
            entry["leader_id"] = self.master.current_leader_id()
            return entry

        @app.post("/api/v1/nodes/register", response_model=V1NodeRegisterResponse)
        async def v1_register_node(req: NodeRegisterRequest, request: Request):
            # reuses the same approval + protocol compat check + ban interception logic as /api/nodes/register.
            _enforce_user_rbac(request, "/api/v1/nodes/register", "POST")
            if not is_safe_path_segment(req.node_id):
                raise HTTPException(status_code=400, detail="非法 node_id")
            ok, detail = _check_protocol_compat(req.protocol_version)
            if not ok:
                logger.warning(f"v1 节点注册拒 (协议不兼容): {req.node_id} — {detail}")
                raise HTTPException(status_code=400, detail=detail)
            if self._approval_manager:
                approval = self._approval_manager.request_join(
                    node_id=req.node_id,
                    hostname=req.hostname,
                    ip_address=req.ip_address,
                    port=req.port,
                    metadata={
                        "total_memory_gb": req.total_memory_gb,
                        "available_memory_gb": req.available_memory_gb,
                        "max_tasks": req.max_tasks,
                        "cpu_cores": req.cpu_cores,
                        "gpu_cores": req.gpu_cores,
                        "arch": req.arch,
                        "device_model": req.device_model,
                        "uma_size_gb": req.uma_size_gb,
                        "mlx_version": req.mlx_version,
                        "tags": req.tags,
                    },
                )
                if approval.status.value != "approved":
                    self._audit.log(
                        actor=req.node_id,
                        action="register",
                        path="/api/v1/nodes/register",
                        method="POST",
                        node_id=req.node_id,
                        result="denied",
                        detail=f"未通过审批, 当前状态: {approval.status.value}",
                    )
                    raise HTTPException(
                        status_code=403,
                        detail=f"节点 {req.node_id} 未通过审批，当前状态: {approval.status.value}",
                    )
            assigned_role = NodeRole.WORKER
            node = NodeInfo(
                node_id=req.node_id,
                hostname=req.hostname,
                ip_address=req.ip_address,
                port=req.port,
                arch=req.arch,
                total_memory_gb=req.total_memory_gb,
                available_memory_gb=req.available_memory_gb,
                cpu_cores=req.cpu_cores,
                gpu_cores=req.gpu_cores,
                device_model=req.device_model,
                uma_size_gb=req.uma_size_gb,
                mlx_version=req.mlx_version,
                role=assigned_role.value,
                status=NodeStatus.ONLINE,
                tags=req.tags,
                active_tasks=req.active_tasks,
                max_tasks=req.max_tasks,
                network_rtt_ms=req.network_rtt_ms,
                supervisor_available=req.supervisor_available,
                drivers=req.drivers,
                resident=req.resident,
                models=list(dict.fromkeys(req.models)),
                last_heartbeat=time.time(),
            )
            allowed = await self.master.register_node(node)
            if not allowed:
                self._audit.log(
                    actor=req.node_id,
                    action="register",
                    path="/api/v1/nodes/register",
                    method="POST",
                    node_id=req.node_id,
                    result="denied",
                    detail="处于 ban 期, 拒绝注册",
                )
                raise HTTPException(status_code=403, detail=f"节点 {req.node_id} 处于 ban 期, 拒绝注册")
            self._permission_manager.assign_role(req.node_id, assigned_role, "register")
            logger.info(f"v1 节点注册: {req.node_id} ({req.ip_address}:{req.port}) role={assigned_role.value}")
            self._audit.log(
                actor=req.node_id,
                action="register",
                path="/api/v1/nodes/register",
                method="POST",
                node_id=req.node_id,
                result="ok",
                detail=f"role={assigned_role.value} from {req.ip_address}:{req.port}",
            )
            return {"status": "ok", "node_id": req.node_id, "role": assigned_role.value}

        @app.delete("/api/v1/nodes/{node_id}", response_model=V1StatusResponse)
        async def v1_unregister_node(node_id: str):
            if not await _check_permission("master", "/api/nodes/", "DELETE"):
                raise HTTPException(status_code=403, detail="权限不足: node delete")
            await self.master.unregister_node(node_id)
            return {"status": "ok", "node_id": node_id}

        @app.post("/api/v1/tasks/submit", response_model=V1TaskSubmitResponse)
        async def v1_submit_task(req: TaskSubmitRequest, request: Request):
            user_actor = _enforce_user_rbac(request, "/api/tasks/submit", "POST")
            if not await _check_permission("master", "/api/tasks/submit", "POST"):
                self._audit.log(
                    actor="master",
                    action="permission_deny",
                    path="/api/v1/tasks/submit",
                    method="POST",
                    result="denied",
                    detail="权限不足: task submit",
                )
                raise HTTPException(status_code=403, detail="权限不足: task submit")
            if self.master._election is not None and not self.master._is_leader:
                raise HTTPException(status_code=503, detail="standby 模式, 非 leader 拒绝任务提交")
            # #77: per-leader token stale-write rejection (opt-in, HA + env FUSION_LEADER_TOKEN_ENFORCE=1).
            self._check_leader_token(request)
            mode = ParallelMode.PIPELINE if req.mode == "pipeline" else ParallelMode.DATA
            if mode == ParallelMode.PIPELINE:
                _pipeline_enabled = (
                    bool(self._cluster_config.get("parallel.pipeline_enabled", False))
                    if self._cluster_config
                    else False
                )
                if not _pipeline_enabled:
                    raise HTTPException(
                        status_code=400,
                        detail="pipeline 模式未启用: 上游 /distributed/* 未实现 (fusion-mlx#621); "
                        "设 parallel.pipeline_enabled=true 且上游落地后启用",
                    )
                # #144: shard spec validation — fail at submit, not at dispatch.
                _validate_pipeline_request(req)
            effective_user = user_actor if user_actor else req.user
            await self._resolve_tenant_quota(effective_user)
            # #84 sandbox delegation: X-Fusion-Target-Node hard pin + X-Fusion-Run-Id registration
            _pinned, _run_id = await _resolve_sandbox_headers(request, req.exclude_nodes, mode)
            _aa_prefix = self.master.aa_task_prefix()
            _aa_owner = self.master.aa_owner()
            _tid = f"{_aa_prefix}-task_{uuid.uuid4().hex[:12]}" if _aa_prefix else f"task_{uuid.uuid4().hex[:12]}"
            task = ClusterTask(
                task_id=_tid,
                name=req.name,
                mode=mode,
                model_name=req.model_name,
                model_id=req.model_id,
                timeout_seconds=req.timeout_seconds,
                user=effective_user,
                created_at=time.time(),
                required_capability=req.required_capability,
                preferred_node_id=req.preferred_node_id,
                exclude_nodes=list(req.exclude_nodes),
                priority=req.priority,
                tier=req.tier,
                task_type=req.task_type,
                owner_master=_aa_owner,
                params={
                    "prompt": req.prompt,
                    "messages": req.messages,
                    "max_tokens": req.max_tokens,
                    "temperature": req.temperature,
                    # #148: first-segment token ids — _dispatch_pipeline forwards it to
                    # pipeline_step on shard 0 (None for non-pipeline tasks).
                    "input_ids": req.input_ids,
                },
                batch_id=req.batch_id,
                # #144: shard spec reaches the scheduler — pipeline dispatch builds
                # layer_range/shard_index per segment from it.
                model_shards=list(req.model_shards),
                # #84: sandbox hard-pinned node (scheduler dispatches only to it, no rerouting)
                pinned_node_id=_pinned,
            )
            if _pinned:
                task.preferred_node_id = _pinned
            self._audit.log(
                actor=effective_user or "unknown",
                action="task_submit",
                path="/api/v1/tasks/submit",
                method="POST",
                node_id="",
                result="ok",
                detail=(
                    f"task_id={task.task_id} model={req.model_name} mode={req.mode}"
                    f"{' pinned=' + _pinned if _pinned else ''}{' run_id=' + _run_id if _run_id else ''}"
                ),
            )
            # #71 idempotency: X-Idempotency-Key hit → reuse the existing task, no new one.
            _idem_key = request.headers.get("x-idempotency-key", "").strip()
            if _idem_key:
                existing_id = await self.master.try_idempotency(_idem_key)
                if existing_id is not None:
                    existing = self.master.tasks.get(existing_id)
                    if existing is not None:
                        logger.info(f"#71 幂等命中 (v1), 复用任务: key={_idem_key!r} task_id={existing_id}")
                        return _task_to_resp(existing)
            ok = await self.master.assign_task(task)
            if not ok:
                raise HTTPException(status_code=503, detail="可用节点不足，任务分配失败")
            if _idem_key:
                await self.master.register_idempotency(_idem_key, task.task_id)
            # #84: run-id registration (attach/resume look up the task by run_id)
            if _run_id:
                await self.master.register_run_id(_run_id, task.task_id)
            resp = _task_to_resp(task)
            if task.status == TaskStatus.PENDING and task.task_id in {t.task_id for t in self.master._pending_queue}:
                resp["queued"] = True
                return JSONResponse(status_code=202, content=resp)
            return resp

        @app.post("/api/v1/tasks/{task_id}/migrate", response_model=V1StatusResponse)
        async def v1_migrate_task(task_id: str, request: Request):
            user_actor = _enforce_user_rbac(request, "/api/tasks/migrate", "POST")
            if not await _check_permission("master", "/api/tasks/migrate", "POST"):
                raise HTTPException(status_code=403, detail="权限不足: task migrate")
            ok = await self.master.migrate_task(task_id)
            if not ok:
                raise HTTPException(status_code=500, detail="任务迁移失败")
            self._audit.log(
                actor=user_actor or "master",
                action="task_migrate",
                path="/api/v1/tasks/migrate",
                method="POST",
                node_id="",
                result="ok",
                detail=f"task_id={task_id}",
            )
            return {"status": "ok", "task_id": task_id}

        @app.post("/api/v1/tasks/{task_id}/degrade", response_model=V1StatusResponse)
        async def v1_degrade_task(task_id: str, request: Request):
            _enforce_user_rbac(request, "/api/tasks/degrade", "POST")
            ok = await self.master.degrade_task(task_id)
            if not ok:
                raise HTTPException(status_code=400, detail=f"任务 {task_id} 降级失败")
            return {"status": "ok", "task_id": task_id}

        # old /api/v1 routes are already blessed as typed (response_model) — see task_progress /
        # v1_cluster_stats / get_optimization_suggestions above. F4 adds no duplicate routes
        # (first-registered-wins would shadow later registrations).

        # ── GAP-8 (Phase F2): user management CRUD ──
        # ADMIN only (user:manage permission, gated by check_user_path_access).
        # cluster tokens carry no user identity → _enforce_user_rbac returns "" and does not block; but user management
        # is user-plane,
        # cluster tokens (internal HA/CLI) must not create users → extra guard: no user_store or no user identity →
        # 403/503.
        # token plaintext returned once at issue/rotate only (matches UserStore semantics).

        # user management route guard — requires user_store + a user token (ADMIN) identity.
        #
        # returns the authenticated actor (ADMIN user_id). No user_store → 503; non-user token → 403.
        #
        def _require_user_store(request: Request):
            if self._user_store is None:
                raise HTTPException(
                    status_code=503,
                    detail="用户管理未启用: 未配置 FUSION_USERS_FILE / users.json (单租户零配置模式)",
                )
            actor = _enforce_user_rbac(request, "/api/v1/users", "POST")
            if not actor:
                # cluster token calling user management — internal traffic has no user identity, reject (needs an ADMIN
                # user token)
                self._audit.log(
                    actor="",
                    action="permission_deny",
                    path="/api/v1/users",
                    method="POST",
                    result="denied",
                    detail="用户管理须 ADMIN 用户令牌, 集群令牌无权",
                )
                raise HTTPException(status_code=403, detail="用户管理须 ADMIN 用户令牌")
            return actor

        @app.post("/api/v1/users")
        async def create_user_route(req: UserCreateRequest, request: Request):
            admin = _require_user_store(request)
            try:
                role = UserRole(req.role)
            except ValueError:
                raise HTTPException(status_code=400, detail=f"非法角色: {req.role!r} (admin/user/viewer)")
            try:
                self._user_store.create_user(req.user_id, role, req.password)
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))
            logger.info(f"用户创建: {req.user_id} role={role.value} (by {admin})")
            self._audit.log(
                actor=admin,
                action="user_create",
                path="/api/v1/users",
                method="POST",
                result="ok",
                detail=f"user={req.user_id} role={role.value}",
            )
            return JSONResponse(
                status_code=201,
                content={"status": "ok", "user_id": req.user_id, "role": role.value},
            )

        @app.get("/api/v1/users")
        async def list_users_route(request: Request):
            if self._user_store is None:
                raise HTTPException(status_code=503, detail="用户管理未启用")
            _enforce_user_rbac(request, "/api/v1/users", "GET")
            return {"users": self._user_store.list_users(), "total": len(self._user_store.list_users())}

        @app.get("/api/v1/users/{user_id}")
        async def get_user_route(user_id: str, request: Request):
            if self._user_store is None:
                raise HTTPException(status_code=503, detail="用户管理未启用")
            _enforce_user_rbac(request, "/api/v1/users", "GET")
            if not is_safe_path_segment(user_id):
                raise HTTPException(status_code=400, detail="非法 user_id")
            rec = self._user_store.get_user(user_id)
            if rec is None:
                raise HTTPException(status_code=404, detail=f"用户 {user_id} 不存在")
            # do not return token_hash/salt (sensitive), only metadata + token list (tid/label/created_at)
            return {
                "user_id": rec.user_id,
                "role": rec.role.value,
                "created_at": rec.created_at,
                "tokens": [{"tid": t.tid, "label": t.label, "created_at": t.created_at} for t in rec.tokens],
            }

        @app.delete("/api/v1/users/{user_id}")
        async def delete_user_route(user_id: str, request: Request):
            admin = _require_user_store(request)
            if not is_safe_path_segment(user_id):
                raise HTTPException(status_code=400, detail="非法 user_id")
            if user_id == admin:
                raise HTTPException(status_code=400, detail="不可删除自身账户")
            ok = self._user_store.delete_user(user_id)
            if not ok:
                raise HTTPException(status_code=404, detail=f"用户 {user_id} 不存在")
            logger.info(f"用户删除: {user_id} (by {admin})")
            self._audit.log(
                actor=admin,
                action="user_delete",
                path="/api/v1/users",
                method="DELETE",
                result="ok",
                detail=f"user={user_id}",
            )
            return {"status": "ok", "user_id": user_id}

        @app.put("/api/v1/users/{user_id}/role")
        async def update_user_role_route(user_id: str, req: UserRoleUpdateRequest, request: Request):
            admin = _require_user_store(request)
            try:
                role = UserRole(req.role)
            except ValueError:
                raise HTTPException(status_code=400, detail=f"非法角色: {req.role!r}")
            ok = self._user_store.set_role(user_id, role)
            if not ok:
                raise HTTPException(status_code=404, detail=f"用户 {user_id} 不存在")
            logger.info(f"用户角色变更: {user_id} → {role.value} (by {admin})")
            self._audit.log(
                actor=admin,
                action="user_role_update",
                path="/api/v1/users",
                method="PUT",
                result="ok",
                detail=f"user={user_id} role={role.value}",
            )
            return {"status": "ok", "user_id": user_id, "role": role.value}

        @app.post("/api/v1/users/{user_id}/tokens")
        async def issue_user_token_route(user_id: str, req: UserTokenIssueRequest, request: Request):
            admin = _require_user_store(request)
            if not is_safe_path_segment(user_id):
                raise HTTPException(status_code=400, detail="非法 user_id")
            try:
                token = self._user_store.issue_token(user_id, label=req.label)
            except KeyError:
                raise HTTPException(status_code=404, detail=f"用户 {user_id} 不存在")
            logger.info(f"令牌签发: user={user_id} label={req.label!r} (by {admin})")
            self._audit.log(
                actor=admin,
                action="token_issue",
                path="/api/v1/users",
                method="POST",
                result="ok",
                detail=f"user={user_id} label={req.label!r}",
            )
            # plaintext returned once only — not audited (prevents token leaking into logs)
            return {"status": "ok", "user_id": user_id, "token": token, "token_shown_once": True}

        @app.delete("/api/v1/users/{user_id}/tokens/{tid}")
        async def revoke_user_token_route(user_id: str, tid: str, request: Request):
            admin = _require_user_store(request)
            ok = self._user_store.revoke_token(user_id, tid)
            if not ok:
                raise HTTPException(status_code=404, detail=f"令牌不存在: user={user_id} tid={tid}")
            logger.info(f"令牌吊销: user={user_id} tid={tid} (by {admin})")
            self._audit.log(
                actor=admin,
                action="token_revoke",
                path="/api/v1/users",
                method="DELETE",
                result="ok",
                detail=f"user={user_id} tid={tid}",
            )
            return {"status": "ok", "user_id": user_id, "tid": tid}

        @app.post("/api/v1/users/{user_id}/tokens/rotate")
        async def rotate_user_token_route(user_id: str, req: UserTokenIssueRequest, request: Request):
            admin = _require_user_store(request)
            if not is_safe_path_segment(user_id):
                raise HTTPException(status_code=400, detail="非法 user_id")
            try:
                token = self._user_store.rotate_user_token(user_id, label=req.label)
            except KeyError:
                raise HTTPException(status_code=404, detail=f"用户 {user_id} 不存在")
            logger.info(f"令牌轮换: user={user_id} (by {admin}) — 旧令牌保留, 需另调吊销")
            self._audit.log(
                actor=admin,
                action="token_rotate",
                path="/api/v1/users",
                method="POST",
                result="ok",
                detail=f"user={user_id} label={req.label!r}",
            )
            return {"status": "ok", "user_id": user_id, "token": token, "token_shown_once": True}

        # ── P2-20 config hot reload (audit §6.8) ──
        # re-reads config.json + re-applies runtime-tunable fields; restart-required fields (ports/ha_config/mdns) only
        # hint, do not apply.
        @app.post("/api/v1/config/reload")
        async def reload_config(request: Request):
            # P1-6 (audit §3.4): config/reload requires user:manage — user tokens must be ADMIN;
            # cluster tokens (internally trusted) → _enforce_user_rbac returns "", not blocked.
            _enforce_user_rbac(request, "/api/v1/config/reload", "POST")
            cfg = self._cluster_config
            if cfg is None:
                raise HTTPException(
                    status_code=503,
                    detail="config 热加载未启用: MasterServer 未注入 ClusterConfig (启动未传 config)",
                )
            try:
                cfg.load()
            except Exception as e:
                logger.error(f"配置热加载失败: {e}")
                raise HTTPException(status_code=500, detail=f"配置重载失败: {e}") from e
            # re-applies runtime-tunable fields: tenant concurrency quota + priority queue cap (configure_scheduling).
            tenant_max = cfg.get("scheduling.tenant_max_concurrent", 4)
            max_pending = cfg.get("scheduling.max_pending_queue", 1000)
            idem_ttl = cfg.get("scheduling.idempotency_ttl_seconds", 86400.0)
            drain_thr = cfg.get("drain.long_task_threshold_seconds", 300.0)
            self.master.configure_scheduling(
                tenant_max,
                max_pending_queue=max_pending,
                idempotency_ttl_seconds=idem_ttl,
                drain_long_task_threshold=drain_thr,
            )
            logger.info(
                f"配置热加载完成: tenant_max_concurrent={tenant_max} "
                f"max_pending_queue={max_pending} idempotency_ttl={idem_ttl} "
                f"drain_threshold={drain_thr}"
            )
            # #164: loopback-peer allowance is runtime-tunable — re-apply on hot reload.
            _allow_lo = bool(cfg.get("security.allow_loopback_peers", False))
            set_allow_loopback_peers(_allow_lo)
            logger.info(f"#164 配置热加载: allow_loopback_peers={_allow_lo}")
            # #180: trusted identity headers is runtime-tunable — re-apply on hot reload.
            self._trusted_identity_headers = bool(cfg.get("security.trusted_identity_headers", False))
            logger.info(f"#180 配置热加载: trusted_identity_headers={self._trusted_identity_headers}")
            return {
                "status": "ok",
                "reloaded": [
                    "scheduling.tenant_max_concurrent",
                    "scheduling.max_pending_queue",
                    "scheduling.idempotency_ttl_seconds",
                    "drain.long_task_threshold_seconds",
                    "security.allow_loopback_peers",
                    "security.trusted_identity_headers",
                ],
                "restart_required": ["cluster.master_host", "cluster.master_port", "ha_config", "mdns"],
                "config_path": cfg.config_path,
            }

        # ── HA dual-Master election + task sync ──
        # POST /api/ha/vote — peer master solicits votes, forwards to ClusterMaster.handle_vote_request.
        # POST /api/ha/sync-tasks — leader pushes the task snapshot, standby merges and persists.
        # single Master mode (no election config) rejects votes, ignores sync.

        @app.post("/api/ha/vote")
        async def ha_vote(req: HAVoteRequest, request: Request):
            # P1-6 (audit §3.4): cluster-internal routes — user tokens rejected (CLUSTER_INTERNAL),
            # only cluster_token (leader/standby mutual trust) can reach them.
            _enforce_user_rbac(request, "/api/ha/vote", "POST")
            from fusion_multi_node.master.election import VoteRequest, VoteResponse

            try:
                vote_req = VoteRequest(
                    term=req.term,
                    candidate_id=req.candidate_id,
                    candidate_priority=req.candidate_priority,
                    last_log_index=req.last_log_index,
                    last_log_term=req.last_log_term,
                )
            except Exception as e:
                raise HTTPException(status_code=400, detail=f"非法 VoteRequest: {e}")
            resp = await self.master.handle_vote_request(vote_req)
            if not isinstance(resp, VoteResponse):
                resp = VoteResponse(term=0, vote_granted=False, voter_id="")
            return {
                "term": resp.term,
                "vote_granted": resp.vote_granted,
                "voter_id": resp.voter_id,
            }

        @app.post("/api/ha/sync-tasks")
        async def ha_sync_tasks(req: HASyncTasksRequest, request: Request):
            _enforce_user_rbac(request, "/api/ha/sync-tasks", "POST")
            # P1-10: pydantic list[dict] already validated types, manual isinstance guards removed.
            merged = await self.master.receive_synced_tasks(req.tasks)
            return {"status": "ok", "merged": merged}

        # GAP-1 (Phase C): leader pushes full state (nodes/kv/banned) to standby — always-on failover.
        @app.post("/api/ha/sync-state")
        async def ha_sync_state(req: HASyncStateRequest, request: Request):
            _enforce_user_rbac(request, "/api/ha/sync-state", "POST")
            # P1-10: receive_synced_state reads state.get("nodes"/"kv_cache"/"banned_nodes"),
            # needs a dict → forward via model_dump().
            counts = await self.master.receive_synced_state(req.model_dump())
            return {"status": "ok", "counts": counts}

        # C1: Leader→Follower heartbeat — keeps leader authority, prevents follower timeout misjudging a re-election.
        @app.post("/api/ha/heartbeat")
        async def ha_heartbeat(req: HAHeartbeatRequest, request: Request):
            _enforce_user_rbac(request, "/api/ha/heartbeat", "POST")
            if not req.leader_id:
                raise HTTPException(status_code=400, detail="缺少 leader_id")
            await self.master.handle_heartbeat(req.leader_id, req.term)
            return {"status": "ok"}

        # ── issue #52 cross-node guard contract primitives (3 primitives, 6 routes) ──
        # multi-node only defines TRANSPORT + IDENTITY + KEY SCHEME; fusion-guard implements the consumer
        # (federated chain verification / RuleSet reconcile / confirm aggregation). 100% local/LAN, no cloud.

        # primitive 1 — audit chain segment fetch: guard aggregates per-node audit chains for cross-node federated
        # verification.
        @app.get("/api/v1/audit/chain")
        async def audit_chain(request: Request, since_seq: int = 0):
            _enforce_user_rbac(request, "/api/v1/audit/chain", "GET")
            records = self._audit.read()
            filtered = [r for r in records if r.get("seq", 0) >= since_seq or "seq" not in r]
            return V1AuditChainResponse(
                node_id="master",
                records=filtered,
                fetched_at=datetime.now(UTC).isoformat(),
            )

        # primitive 2 — rule epoch: guard reconcile baseline. advance ADMIN only; get readable by USER/VIEWER.
        @app.get("/api/v1/rules/epoch")
        async def get_rule_epoch(request: Request):
            _enforce_user_rbac(request, "/api/v1/rules/epoch", "GET")
            epoch = await self.master.get_rule_epoch()
            return V1RuleEpochResponse(epoch=epoch)

        @app.post("/api/v1/rules/epoch/advance")
        async def advance_rule_epoch(req: RuleEpochAdvanceRequest, request: Request):
            _enforce_user_rbac(request, "/api/v1/rules/epoch/advance", "POST")
            try:
                epoch = await self.master.advance_rule_epoch(req.reason)
            except RuntimeError as e:
                self._audit.log(
                    action="rule_epoch_advance",
                    actor=_resolve_actor(request),
                    result="error",
                    detail=str(e),
                )
                raise HTTPException(status_code=409, detail=str(e))
            self._audit.log(
                action="rule_epoch_advance",
                actor=_resolve_actor(request),
                detail=f"epoch={epoch} reason={req.reason}",
            )
            return V1RuleEpochResponse(epoch=epoch, advanced_at=datetime.now(UTC).isoformat())

        # primitive 2 receiver — standby/agent broadcast intake (cluster-internal, CLUSTER_INTERNAL).
        @app.post("/api/rules/epoch")
        async def receive_rule_epoch(req: RuleEpochReceiveRequest, request: Request):
            _enforce_user_rbac(request, "/api/rules/epoch", "POST")
            result = await self.master.receive_rule_epoch(req.epoch, req.source)
            if result["status"] == "rejected":
                raise HTTPException(status_code=409, detail=result.get("reason", "纪元回退"))
            return result

        # primitive 3 — confirm relay: agent/guard POST confirmations to master for aggregation (MAC proves cluster
        # membership).
        @app.post("/api/confirm")
        async def confirm_relay(req: ConfirmRelayRequest, request: Request):
            _enforce_user_rbac(request, "/api/confirm", "POST")
            result = await self.master.receive_confirm(
                req.confirm_id, req.node_id, req.action, req.epoch, req.ts, req.mac
            )
            if result["status"] == "rejected":
                self._audit.log(
                    action="confirm_relay_fail",
                    actor=req.node_id,
                    result="denied",
                    detail=f"confirm_id={req.confirm_id} reason={result.get('reason')}",
                )
                raise HTTPException(status_code=401, detail=result.get("reason", "MAC 校验失败"))
            return result

        # primitive 3 — guard queries aggregated confirms (epoch filter optional).
        @app.get("/api/v1/confirms")
        async def list_confirms(request: Request, epoch: int | None = None):
            _enforce_user_rbac(request, "/api/v1/confirms", "GET")
            confirms = await self.master.get_confirms(epoch)
            return V1ConfirmListResponse(confirms=confirms, count=len(confirms))

    # C11: local liveness check — disk writable / enough memory / task-store writable.
    #
    # fully local, no outbound, no locks; shared by /api/health (liveness) and /api/health/deep (readiness).
    # failures go into the returned checks dict (key→bool); callers derive status from it.
    #
    def _liveness_checks(self) -> dict[str, Any]:
        checks: dict[str, Any] = {}
        try:
            import psutil

            # disk: > 512MB free on the task-store partition (absolute floor; Mac APFS container ratios can be
            # misleading)
            store_dir = self.master._task_store_path.parent
            if store_dir.exists():
                usage = psutil.disk_usage(str(store_dir))
                checks["disk_ok"] = usage.free > 512 * 1024 * 1024
            else:
                # missing directory counts as creatable — the write probe creates it
                checks["disk_ok"] = True
            # memory: > 256MB available (master resident footprint + task bookkeeping)
            mem = psutil.virtual_memory()
            checks["mem_ok"] = mem.available > 256 * 1024 * 1024
        except Exception as e:
            logger.warning(f"liveness 资源采集失败: {e}")
            checks["disk_ok"] = True
            checks["mem_ok"] = True
        # task-store writable: atomic write probe (write then delete, no tasks.json pollution)
        try:
            self.master._task_store_path.parent.mkdir(parents=True, exist_ok=True)
            probe = self.master._task_store_path.with_suffix(".health_probe")
            probe.write_text("ok", encoding="utf-8")
            probe.unlink(missing_ok=True)
            checks["task_store_writable"] = True
        except Exception as e:
            logger.warning(f"liveness task-store 写探针失败: {e}")
            checks["task_store_writable"] = False
        return checks

    async def start(self, host: str = "127.0.0.1", port: int = 11452, ssl_context=None) -> None:
        import uvicorn

        await self._sync_manager.start()
        ssl_kwargs = {}
        if ssl_context is None:
            from fusion_multi_node.security.mtls import server_ssl_kwargs

            ssl_kwargs = server_ssl_kwargs()
        elif isinstance(ssl_context, dict):
            ssl_kwargs = ssl_context
        config = uvicorn.Config(self.app, host=host, port=port, log_level="warning", **ssl_kwargs)
        self._uvicorn_server = uvicorn.Server(config)
        scheme = "https" if ssl_kwargs else "http"
        logger.info(f"Master 服务启动: {scheme}://{host}:{port}")
        try:
            await self._uvicorn_server.serve()
        except OSError as e:
            # port in use — report the conflicting port explicitly (issue #25 family: same-host port collisions are
            # hard to locate).
            _CONFLICT = {
                11452: "fusion-multi-node Master (本服务)",
                11458: "fusion-multi-node Agent",
                11445: "fusion-comfyui",
                11432: "fusion-mlx / fusion-gateway",
                11434: "fusion-mlx (monorepo 默认)",
                11450: "fusion-multi-node mDNS",
                11446: "fusion-multi-node MCP/FMP",
            }
            who = _CONFLICT.get(port, "")
            hint = f" (与 {who} 默认端口冲突)" if who else ""
            logger.error(f"Master 端口 {port} bind 失败{hint}: {e}")
            raise OSError(f"端口 {port} 被占用{hint}, 原 OSError: {e}") from e

    async def stop(self) -> None:
        if self._uvicorn_server:
            self._uvicorn_server.should_exit = True
        await self._sync_manager.stop()
        await self.master.stop()
        logger.info("Master 服务已停止")


def _node_to_resp(n: NodeInfo) -> dict[str, Any]:
    return {
        "node_id": n.node_id,
        "hostname": n.hostname,
        "ip_address": n.ip_address,
        "port": n.port,
        "status": n.status.value,
        "role": n.role,
        "total_memory_gb": n.total_memory_gb,
        "available_memory_gb": n.available_memory_gb,
        "cpu_cores": n.cpu_cores,
        "gpu_cores": n.gpu_cores,
        "device_model": n.device_model,
        "uma_size_gb": n.uma_size_gb,
        "active_tasks": n.active_tasks,
        "max_tasks": n.max_tasks,
        "score": n.score,
        "last_heartbeat": n.last_heartbeat,
        "draining": n.draining,
        "supervisor_available": n.supervisor_available,
        "drivers": n.drivers,
        "resident": n.resident,
    }


def _task_to_resp(t: ClusterTask) -> dict[str, Any]:
    return {
        "task_id": t.task_id,
        "name": t.name,
        "mode": t.mode.value,
        "model_name": t.model_name,
        "status": t.status.value,
        "assigned_nodes": t.assigned_nodes,
        "created_at": t.created_at,
        "started_at": t.started_at,
        "completed_at": t.completed_at,
        "error": t.error,
        "required_capability": t.required_capability,
        "priority": t.priority,
        "degraded_from_model": t.degraded_from_model,
        "degradation_count": t.degradation_count,
        "cancel_reason": t.cancel_reason,
        "sub_tasks": t.sub_tasks,
        "result": t.result,
        "batch_id": t.batch_id,
        "model_shards": t.model_shards,
    }


# #144: pipeline shard spec validation — mode=pipeline over HTTP used to accept a task
# with empty model_shards, guaranteed to fail later at dispatch
# ("pipeline_step 缺 model_id 或 layer_range"). Fail visibly at submit instead.
def _validate_pipeline_request(req: TaskSubmitRequest) -> None:
    if req.mode != "pipeline":
        return
    if not (req.model_id or req.model_name):
        raise HTTPException(status_code=400, detail="pipeline 模式需要 model_id 或 model_name")
    if not req.model_shards:
        raise HTTPException(
            status_code=400,
            detail="pipeline 模式需要 model_shards: 每个 shard 一项, 含 layer_range [start, end] (整数, start < end)",
        )
    for i, shard in enumerate(req.model_shards):
        lr = shard.get("layer_range") if isinstance(shard, dict) else None
        if (
            not isinstance(lr, list)
            or len(lr) != 2
            or not all(isinstance(x, int) and not isinstance(x, bool) for x in lr)
            or not (0 <= lr[0] < lr[1])
        ):
            raise HTTPException(
                status_code=400,
                detail=f"model_shards[{i}].layer_range 非法: 须为 [start, end] 且 0 <= start < end",
            )
    # #148: segment 0 needs engine-level token ids — the master never tokenizes prompts,
    # and the upstream pipeline_step 400s on the first shard without input_ids.
    if not req.input_ids or not all(isinstance(x, int) and not isinstance(x, bool) for x in req.input_ids):
        raise HTTPException(
            status_code=400,
            detail="pipeline 模式需要 input_ids: 非空整数 token 列表 (引擎级契约, 不套 chat template)",
        )
