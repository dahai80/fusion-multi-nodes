# Cluster Master - the single global master scheduling node.
#
# Core responsibilities:
# - Automatic cluster node discovery (LAN P2P + Thunderbolt)
# - Global resource-scored scheduler
# - Pipeline/data-parallel task assignment
# - Global KV cache pool management
# - Task lifecycle control (timeout circuit-breaking, failover migration)

from __future__ import annotations

import asyncio
import hmac
import json
import logging
import os
import re
import time
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING, Any

import httpx

from fusion_multi_node.master.election import (
    ElectionCandidate,
    MasterElection,
    VoteRequest,
    VoteResponse,
)
from fusion_multi_node.master.load_metrics import (
    LoadMetrics,
    LoadRouter,
    RoutingStrategy,
)
from fusion_multi_node.master.task_spec import TaskSpec
from fusion_multi_node.master.test_batch import TestBatch
from fusion_multi_node.observability import ClusterObservability
from fusion_multi_node.security.data_scrubber import DataScrubber
from fusion_multi_node.security.mtls import client_kwargs as mtls_client_kwargs
from fusion_multi_node.security.mtls import scheme as mtls_scheme
from fusion_multi_node.utils.auth import (
    build_safe_url,
    is_registerable_host,
    is_safe_peer_host,
    load_or_create_token,
    set_allow_loopback_peers,
)

if TYPE_CHECKING:
    # P2-20 (audit §6.8): start(config=) injects ClusterConfig; type-hint only (avoids circular import).
    from fusion_multi_node.config import ClusterConfig

logger = logging.getLogger(__name__)


# ── Data Models ──


class NodeStatus(Enum):
    ONLINE = "online"
    OFFLINE = "offline"
    BUSY = "busy"
    FAULT = "fault"
    ERROR = "error"


class ParallelMode(Enum):
    PIPELINE = "pipeline"
    DATA = "data"


class TaskStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    MIGRATED = "migrated"
    TIMEOUT = "timeout"
    # P3-29 (audit §5.9): DATA parallelism with some nodes succeeded / some failed - returns partial result, terminal,
    # no retry.
    PARTIAL = "partial"


# Cluster node info.
@dataclass
class NodeInfo:
    node_id: str
    hostname: str
    ip_address: str
    port: int
    arch: str = "arm64"
    total_memory_gb: float = 0.0
    available_memory_gb: float = 0.0
    cpu_cores: int = 0
    mlx_version: str = ""
    gpu_cores: int = 0
    device_model: str = ""
    uma_size_gb: float = 0.0
    role: str = "worker"
    status: NodeStatus = NodeStatus.OFFLINE
    last_heartbeat: float = 0.0
    tags: list[str] = field(default_factory=list)
    active_tasks: int = 0
    max_tasks: int = 4
    network_rtt_ms: float = 0.0
    # Issue #64: real MLX Metal memory (unified-memory derived), reported via agent heartbeat, stored by
    # update_node_load
    gpu_memory_used_gb: float = 0.0
    gpu_memory_total_gb: float = 0.0
    # Issue #63: node role affinity + drain
    draining: bool = False
    # Issue #73: local fusion-sv supervisor availability (agent heartbeat report, SupervisorBridge.call ping).
    # Master aggregates for /api/nodes display; gateway/operators use it to decide supervisor coordination reachability.
    supervisor_available: bool = False
    # Issue #79 node driver/capability list (agent-reported; select_nodes matches required_capability against tags ∪
    # drivers)
    drivers: list[str] = field(default_factory=list)
    # #179: models this node can serve (agent reports fusion-mlx /v1/models ids at register + heartbeat).
    # Empty = unknown (older agent) — model-aware selection treats unknown as not serving (fail-closed).
    models: list[str] = field(default_factory=list)
    # Issue #82: resident node - overnight resident machine (FUSION_NODE_RESIDENT=1), hosts scheduled tasks + session
    # handoff.
    # Driver list includes "resident"; tasks bind to resident nodes via required_capability="resident".
    resident: bool = False

    # Resource score (higher = scheduled first).
    @property
    def score(self) -> float:
        mem_score = self.available_memory_gb / max(self.total_memory_gb, 1)
        task_score = 1.0 - (self.active_tasks / max(self.max_tasks, 1))
        net_penalty = min(self.network_rtt_ms / 100.0, 1.0)
        return (mem_score * 0.4 + task_score * 0.4) * (1.0 - net_penalty * 0.2)


# Cluster task - spec definition + runtime state.
@dataclass
class ClusterTask:
    task_id: str
    name: str
    mode: ParallelMode
    model_name: str = ""
    model_id: str | None = None
    model_shards: list[dict[str, Any]] = field(default_factory=list)
    assigned_nodes: list[str] = field(default_factory=list)
    status: TaskStatus = TaskStatus.PENDING
    created_at: float = 0.0
    started_at: float = 0.0
    completed_at: float = 0.0
    timeout_seconds: float = 300.0
    error: str = ""
    user: str = ""
    required_capability: str = ""
    preferred_node_id: str = ""
    # Issue #31 retry node avoidance: hard blacklist; scheduling never dispatches to listed nodes
    # (failed nodes carried into retries to break loops)
    exclude_nodes: list[str] = field(default_factory=list)
    # #171: bounded retry avoidance — nodes that failed the LAST attempt only. Recomputed at every
    # retry (never cumulative, never persisted), so a transient failure on one node of a multi-node
    # task cannot starve it forever. User/operator excludes stay in exclude_nodes untouched.
    retry_exclude_nodes: list[str] = field(default_factory=list)
    # #171: transient per-attempt signal — the failed-node set attached by the dispatch paths when
    # finalizing; consumed (and cleared) by _enqueue_retry. None = no per-attempt info (dispatch
    # paths always send a list, possibly empty = "nothing failed, exclude nobody").
    _last_failed_nodes: list[str] | None = None
    # Issue #63 active-active: owning master (owner dispatches, peers only mirror); empty in single-master mode
    owner_master: str = ""
    # Issue #84 sandbox delegation hard pin - agent-studio `sandbox: multi-node:<node>` via
    # X-Fusion-Target-Node designates it; dispatch only to that node (no rerouting); node unavailable -> fail/queue.
    pinned_node_id: str = ""
    # Issue #79 test batch id (shared across a batch's tasks; /api/test/batches aggregates status/report)
    batch_id: str = ""
    # Issue #63/#65 task tier: heavy/general; heavy tasks prefer heavy-role nodes; pipeline shards require heavy nodes
    tier: str = "general"
    priority: int = 0
    # M4-04 automatic task degradation
    degraded_from_model: str = ""
    degradation_count: int = 0
    max_degradations: int = 2
    # M5-04 full-lifecycle task cancellation
    sub_tasks: list[str] = field(default_factory=list)
    cancel_reason: str = ""
    # M3-05 TaskSpec reference
    spec: TaskSpec | None = None
    # P1 dispatch payload - task body sent Master->Agent /api/execute
    # task_type aligns with agent execute_task (inference|embedding|plugin|model_sync)
    # params align with what agent _execute_inference reads (prompt/messages/max_tokens/temperature)
    task_type: str = "inference"
    params: dict[str, Any] = field(default_factory=dict)
    # Dispatch result (single-agent inference result / DATA-mode aggregated result)
    result: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_spec(cls, task_id: str, spec: TaskSpec) -> ClusterTask:
        mode = ParallelMode.PIPELINE if spec.mode == "pipeline" else ParallelMode.DATA
        return cls(
            task_id=task_id,
            name=spec.name,
            mode=mode,
            model_name=spec.model_name,
            model_shards=spec.model_shards,
            timeout_seconds=spec.timeout_seconds,
            user=spec.user,
            required_capability=spec.required_capability,
            preferred_node_id=spec.preferred_node_id,
            exclude_nodes=list(spec.exclude_nodes),
            priority=spec.priority.value,
            spec=spec,
        )


# Global KV cache entry.
@dataclass
class KVCacheEntry:
    cache_id: str
    model_name: str
    node_id: str
    created_at: float
    size_mb: float
    ttl_seconds: float = 3600.0
    access_count: int = 0


# Issue #82 resident-node session registry - cowork registers a session at creation (origin device), hands off to
# the resident node when the laptop goes offline; master records ownership as the distributed state layer; actual stream
# forwarding is done by the cowork WS layer (this repo only tracks state).
# State machine: active (origin device running) → handed_off (host_node resident machine took over) → closed (terminal).
#
@dataclass
class ClusterSession:
    session_id: str
    origin_node: str = ""
    host_node: str = ""
    state: str = "active"
    owner: str = ""
    created_at: float = 0.0
    updated_at: float = 0.0
    meta: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "origin_node": self.origin_node,
            "host_node": self.host_node,
            "state": self.state,
            "owner": self.owner,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "meta": self.meta,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> ClusterSession:
        return cls(
            session_id=d.get("session_id", ""),
            origin_node=d.get("origin_node", ""),
            host_node=d.get("host_node", ""),
            state=d.get("state", "active"),
            owner=d.get("owner", ""),
            created_at=float(d.get("created_at", 0.0)),
            updated_at=float(d.get("updated_at", 0.0)),
            meta=dict(d.get("meta", {})),
        )


# ── Cluster Master ──


# Cluster master scheduling node - globally unique.
#
# Manages cluster lifecycle: discover nodes → health check → task scheduling → failover migration.
#
class ClusterMaster:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 11452,
        discovery_port: int = 11450,
        heartbeat_timeout: float = 15.0,
    ):
        self.host = host
        self.port = port
        self.discovery_port = discovery_port
        self.heartbeat_timeout = heartbeat_timeout

        # Cluster state
        self.nodes: dict[str, NodeInfo] = {}
        self.tasks: dict[str, ClusterTask] = {}
        self.kv_cache: dict[str, KVCacheEntry] = {}
        # Issue #79 test batch registry (batch_id → TestBatch), guarded by _tasks_lock (coupled to task lifecycle).
        self._test_batches: dict[str, TestBatch] = {}
        # Issue #79 batch snapshot staging (built under lock by _persist_tasks_locked, written outside by
        # _write_task_store).
        self._pending_batch_snap: list[dict[str, Any]] = []
        # Issue #82 resident-node session registry (session_id → ClusterSession), guarded by _tasks_lock
        # (same domain as task lifecycle: handoff blocks dispatch; close uses the task-terminal audit path).
        # (same domain as task lifecycle: handoff blocks dispatch; close uses the task-terminal audit path).
        self._sessions: dict[str, ClusterSession] = {}
        # Issue #82 session snapshot staging (same pattern as _pending_batch_snap: built under lock, written outside).
        self._pending_session_snap: list[dict[str, Any]] = []
        # Issue #84 sandbox delegation run-id index (X-Fusion-Run-Id → task_id), guarded by _tasks_lock;
        # agent-studio queries dispatch status by run_id (attach/resume); restored with the task snapshot.
        # agent-studio queries dispatch status by run_id (attach/resume); restored with the task snapshot.
        self._run_ids: dict[str, str] = {}
        self._pending_runs_snap: dict[str, str] = {}
        # #143 companion: idempotency snapshot staging (same as runs: built under lock, written outside).
        self._pending_idempotency_snap: dict[str, tuple[str, float]] = {}
        # P2-20 (audit §6.8): ClusterConfig instance (injected by start()), for MasterServer hot reload.
        self._cluster_config: ClusterConfig | None = None
        # P1-3 (audit §3.7): HTTP dispatch path PII scrubber - lazy-loaded; built only when security.http_pii_scrub is
        # on.
        self._pii_scrubber = None
        # M4-01 load-aware routing
        self.load_router = LoadRouter(strategy=RoutingStrategy.BALANCED)

        # Internal state
        self._running = False
        self._server: asyncio.AbstractServer | None = None
        # H2: per-resource-domain locks (nodes/tasks/kv), replacing the single global lock.
        # Lock order: nodes -> tasks -> kv. Cross-domain writes must take the needed domain locks in this order
        # to prevent deadlock.
        # Note: asyncio is single-thread cooperative; locks only actually block when the critical section contains
        # await;
        #     the per-domain locks here mainly provide snapshot interfaces for external readers such as master_server
        #     (snapshot_nodes/snapshot_tasks/snapshot_kv), avoiding iterate-while-mutating dicts.
        self._nodes_lock = asyncio.Lock()
        self._tasks_lock = asyncio.Lock()
        self._kv_lock = asyncio.Lock()
        self._health_task: asyncio.Task | None = None
        self._retry_task: asyncio.Task | None = None
        self._pending_retry: list[ClusterTask] = []
        self._max_retry_attempts = 1
        self._max_completed_tasks = 1000
        self._max_kv_cache = 500
        # P1-H priority queue + tenant quotas: assign_task enqueues (not 503) when nodes run short or tenant over quota;
        # _drain_pending_locked dispatches in descending priority order when tasks complete/nodes come online.
        # On task completion/node online _drain_pending_locked dispatches in descending priority order.
        # tenant_max_concurrent=0 unlimited; default 4 (DEFAULT_CONFIG scheduling).
        self._pending_queue: list[ClusterTask] = []
        self._tenant_max_concurrent = 4
        # Issue #74: per-tenant concurrency quota overrides (set per tid when fusion-identity is opted in).
        # Empty dict → use global _tenant_max_concurrent (offline default). Guarded by _tasks_lock.
        # Empty dict -> use global _tenant_max_concurrent (offline default). Guarded by _tasks_lock.
        self._tenant_quotas: dict[str, int] = {}
        # Issue #71 idempotency keys: X-Idempotency-Key → (task_id, expires_at). Lazily evicted on access after TTL
        # expiry.
        # Guarded by _tasks_lock. Cap 10000 to prevent memory leaks (drops oldest when full).
        # Guarded by _tasks_lock. Cap 10000 to prevent memory leaks (drops oldest when full).
        self._idempotency_keys: dict[str, tuple[str, float]] = {}
        self._idempotency_ttl: float = 86400.0
        self._MAX_IDEMPOTENCY_KEYS = 10000
        # Issue #69: drain long-task threshold - in-flight tasks with timeout above it marked long_task_active;
        # --wait times out.
        self._drain_long_task_threshold: float = 300.0
        # Issue #72: fencing token - leader's current term; injected as dispatch header X-Fencing-Token; agents reject
        # stale masters.
        # Single Master/active-active = 0 (never rejects, backward compatible).
        # Single Master/active-active = 0 (never rejects, backward compatible).
        self._fencing_token: int = 0
        # M3-03 election
        self._election: MasterElection | None = None
        self._is_leader = True
        # Issue #63 Active-Active: dual-master flag + this master's node_id + peer list (no election, bidirectional
        # sync).
        self._ha_mode: str = "standby"
        self._ha_node_id: str = ""
        self._active_peers: list[dict[str, Any]] = []
        self._aa_sync_interval: float = 2.0
        # Issue #72: timestamp of the latest state sync received from the leader (updated by receive_synced_state).
        # /api/nodes cluster_view uses it to decide whether the standby view is within the sync window (authoritative).
        # /api/nodes cluster_view uses this to decide whether the standby view is within the sync window
        # (authoritative).
        self._last_leader_sync: float = 0.0
        # P1 dispatch: Master→Agent /api/execute delivery. Lazily reuses httpx + cluster token
        # (same token as master_server cancel notification; validated by agent BearerAuthMiddleware).
        # (same token as master_server cancel notification; validated by agent BearerAuthMiddleware).
        self._dispatch_token: str | None = None
        self._dispatch_http: httpx.AsyncClient | None = None
        self._dispatch_tasks: dict[str, asyncio.Task] = {}
        # F-A13 fault isolation: node_id → unban timestamp (time.time()+_BAN_DURATION_S).
        # report_fault reaching the threshold within the window auto-bans; register_node refuses banned nodes.
        # report_fault reaching the threshold within the window auto-bans; register_node refuses banned nodes.
        self._banned_nodes: dict[str, float] = {}
        self._fault_counts: dict[str, list[float]] = defaultdict(list)
        # P1-24: rate-limited dispatch cumulative counter (rate_limited category), exposed via Prometheus node metrics.
        self._rate_limited_total = 0
        # H3 task persistence: non-terminal tasks persisted + startup recovery; a master crash loses no RUNNING/PENDING.
        # Atomic write (tmp + os.replace), same paradigm as config.py. Terminal tasks (COMPLETED/FAILED/
        # CANCELLED/TIMEOUT) not persisted - one-shot results; recovered as RUNNING for re-dispatch.
        # Atomic write (tmp + os.replace), same paradigm as config.py. Terminal tasks (COMPLETED/FAILED/
        # CANCELLED/TIMEOUT) not persisted - one-shot results; recovered as RUNNING for re-dispatch.
        self._task_store_path = Path.home() / ".fusion" / "multi-node" / "tasks.json"
        # P1-11: dispatch hot-path immediate-persist throttle - if < _PERSIST_THROTTLE_S since the last write, set the
        # dirty flag;
        # _persist_loop (15s) is the backstop; terminal transitions are not throttled (durability critical).
        # Backstopped by _persist_loop (15s); terminal transitions are not throttled (durability critical).
        self._last_persist_ts: float = 0.0
        self._persist_dirty: bool = False
        # C2: election state persistence path (term/voted_for), same directory as tasks.json.
        self._election_state_path = Path.home() / ".fusion" / "multi-node" / "election_state.json"
        # #143 companion: persist drain state — operator intent survives master restarts.
        # Draining is an ops action (node taken down for maintenance); after a master
        # restart the agent re-registers and must stay draining or it starts accepting tasks again.
        self._drain_state_path = Path.home() / ".fusion" / "multi-node" / "drain_state.json"
        self._drain_state: dict[str, bool] = self._load_drain_state()
        self._persist_task: asyncio.Task | None = None
        # v0.14.0 item 7: rule epoch/confirm persistence paths - no reset across restarts/HA failover.
        # Reuses pattern D (election.py:336-388): atomic tmp+flush+fsync+os.replace, out-of-lock to_thread.
        # Reuses pattern D (election.py:336-388): atomic tmp+flush+fsync+os.replace, out-of-lock to_thread.
        self._rule_epoch_path = Path.home() / ".fusion" / "multi-node" / "rule_epoch.json"
        self._rule_epoch_dirty: bool = False
        self._last_epoch_persist_ts: float = 0.0
        # GAP-1 (Phase C): full-state sync loop - leader periodically pushes nodes/kv/banned to standby;
        # standby holds the full cluster topology and can schedule immediately after failover (always-on).
        # Standby holds the full cluster topology and can schedule immediately after failover (always-on).
        self._state_sync_task: asyncio.Task | None = None
        # P0-8: cluster-wide observability - health_check_loop periodically collects node metrics + alert rules;
        # /api/v1/observability/* routes read via master._observability (was always None → 503).
        # In-memory deque (maxlen 10000), lost on restart (same debt as P1 KV persistence).
        # /api/v1/observability/* routes read via master._observability (was always None -> 503).
        # Fully in-memory deque (maxlen 10000), lost on restart (same debt as P1 KV persistence).
        self._observability: ClusterObservability | None = None
        # P1-18 (audit §5.5): task status push channel - list of SSE subscriber queues.
        # On task terminal/failed/retry/cancel _emit_task_event does non-blocking put_nowait to all subscribers;
        # /api/tasks/events SSE endpoint streams to clients; no longer pure polling to learn of FAILED.
        # On task terminal/failed/retry/cancel _emit_task_event does non-blocking put_nowait to all subscribers,
        # /api/tasks/events SSE endpoint streams to clients; no longer pure polling to learn of FAILED.
        self._event_subscribers: list[asyncio.Queue] = []
        # F3 (#27): /v1/chat/completions lightweight proxy - sync inference bypasses the task pipeline (no pollution of
        # self.tasks/persistence/priority queue). Per-user in-flight counter gates tenant concurrency:
        # _tenant_max_concurrent (0=unlimited) reuses the scheduling quota; 429 when exceeded.
        # Lightweight lock independent of the three domain locks.
        # self.tasks/persistence/priority queue). Uses a per-user in-flight counter to gate tenant concurrency:
        # _tenant_max_concurrent (0=unlimited) reuses the scheduling quota, 429 when over. Light lock separate from the
        # three domain locks.
        self._chat_lock = asyncio.Lock()
        self._inflight_chat: dict[str, int] = {}
        # issue #52 primitive 2 - rule epoch: in-memory monotonic counter; broadcast on advance as needed;
        # state_sync_loop patches gaps periodically.
        # Known limitation v0.13.0: zeroed on restart and after HA failover; guard re-baselines (CHANGELOG note).
        # Known limitation v0.13.0: zeroed on restart / HA failover starts from 0; guard re-baselines (CHANGELOG note).
        self._rule_epoch = 0
        self._rule_epoch_lock = asyncio.Lock()
        # issue #52 primitive 3 - confirm relay: master aggregates node guard confirmations; guards query the
        # aggregation.
        # Not relayed on HA standby (failover drops in-flight confirms; guards re-query - CHANGELOG note).
        # Not relayed on HA standby (failover drops in-flight confirms; guards re-query - CHANGELOG note).
        self._confirms: dict[tuple[str, str], dict] = {}
        self._confirms_lock = asyncio.Lock()
        self._max_confirms = 10000

    # ── Node Management ──

    # Register or update a node (F-A12 idempotent: re-register = PATCH, keeps Master-authoritative runtime fields).
    #
    # Banned nodes refused. Returns True=allowed, False=rejected by ban.
    #
    async def register_node(self, info: NodeInfo) -> bool:
        # H1 (AR #24): validate ip at registration - blocks cloud-metadata/link-local and other malicious hosts from the
        # registry.
        # Allows loopback + private ranges (single machine/trusted LAN); looser than outbound is_safe_peer_host.
        # Allows loopback + private ranges (single machine/trusted LAN); looser than outbound is_safe_peer_host.
        if not is_registerable_host(info.ip_address):
            logger.warning(f"拒绝注册: 节点 {info.node_id} ip 非法 {info.ip_address!r}")
            return False
        async with self._nodes_lock:
            if self._is_node_banned_locked(info.node_id):
                logger.warning(
                    f"拒绝注册 banned 节点: {info.node_id} "
                    f"(解封剩余 {self._banned_nodes[info.node_id] - time.time():.0f}s)"
                )
                return False
            now = time.time()
            # #143 companion: re-apply persisted drain intent on re-register
            # (agent restart/reconnect does not clear drain).
            if self._drain_state.get(info.node_id):
                info.draining = True
            existing = self.nodes.get(info.node_id)
            if existing is not None:
                # Re-register = PATCH: keep Master-authoritative runtime fields; update only hardware-declared fields.
                # #168: FAULT resets on re-register like OFFLINE — a live agent proving itself must not
                # stay latched in FAULT (dispatch starvation).
                info.status = (
                    existing.status
                    if existing.status not in (NodeStatus.OFFLINE, NodeStatus.FAULT)
                    else NodeStatus.ONLINE
                )
                info.last_heartbeat = now
                info.active_tasks = existing.active_tasks
                info.max_tasks = existing.max_tasks
                info.network_rtt_ms = existing.network_rtt_ms
                logger.info(f"节点再注册 (PATCH): {info.hostname} ({info.ip_address}:{info.port})")
            else:
                info.status = NodeStatus.ONLINE
                info.last_heartbeat = now
                logger.info(f"节点注册: {info.hostname} ({info.ip_address}:{info.port})")
            self.nodes[info.node_id] = info
            # M4-01 sync load metrics into LoadRouter
            self._sync_node_metrics(info)
        # P1-H: new node online → drain the pending queue (higher priority gets the free node first).
        await self._drain_pending_locked()
        return True

    # Unregister a node (F-A13: reason="banned" blacklists for _BAN_DURATION_S).
    async def unregister_node(self, node_id: str, reason: str = "") -> None:
        async with self._nodes_lock:
            self.nodes.pop(node_id, None)
            self.load_router.remove_node(node_id)
            if reason == "banned":
                self._banned_nodes[node_id] = time.time() + self._BAN_DURATION_S
                logger.warning(f"节点拉黑: {node_id} ({self._BAN_DURATION_S:.0f}s)")
            else:
                logger.info(f"节点离线: {node_id} ({reason})" if reason else f"节点离线: {node_id}")

    # Ban check while already holding _nodes_lock (lazy cleanup of expired entries).
    def _is_node_banned_locked(self, node_id: str) -> bool:
        unban_at = self._banned_nodes.get(node_id)
        if unban_at is None:
            return False
        if time.time() >= unban_at:
            self._banned_nodes.pop(node_id, None)
            self._fault_counts.pop(node_id, None)
            logger.info(f"节点 ban 到期自动解封: {node_id}")
            return False
        return True

    # External ban-period query (lock-free snapshot read; expired-entry lazy cleanup left to the register path).
    def is_node_banned(self, node_id: str) -> bool:
        unban_at = self._banned_nodes.get(node_id)
        return unban_at is not None and time.time() < unban_at

    # Manually unban a node; returns whether a ban was actually removed.
    def unban_node(self, node_id: str) -> bool:
        removed = self._banned_nodes.pop(node_id, None) is not None
        self._fault_counts.pop(node_id, None)
        if removed:
            logger.info(f"节点手动解封: {node_id}")
        return removed

    # P2-5 (audit §5.9): active health probing of nodes whose ban expired.
    #
    # Old implementation only passively unbanned at expiry - _is_node_banned lazily cleared entries on the next
    # select_nodes call, but bad nodes never actively recovered; continuously banned nodes missed their recovery
    # window until a task was dispatched to them again.
    # Here _health_check_loop sends a lightweight GET /api/health to expired-ban nodes:
    # - probe OK (HTTP 200) → unban_node + clear fault counts; node immediately dispatchable;
    # - probe failure (connect refused/timeout/non-200) → re-ban one period (_BAN_DURATION_S); bad node not readmitted.
    # but bad nodes never actively recovered; continuously banned nodes miss the recovery window until re-dispatch.
    # Here _health_check_loop sends a lightweight GET /api/health to expired-ban nodes:
    # - probe OK (HTTP 200) -> unban_node + clear fault counts; node immediately dispatchable;
    # - probe failure (connect refused/timeout/non-200) -> re-ban one period (_BAN_DURATION_S); bad node not readmitted.
    #
    # Inside the lock only snapshot expired-ban nodes + NodeInfo (ip/port); HTTP sent outside the lock (no await under
    # lock).
    # Pure-string bans without NodeInfo (historical/external bans) are skipped - no address, cannot probe.
    # Pure-string bans without NodeInfo (historical/external bans) skipped - no address, cannot probe.
    #
    async def _probe_banned_nodes(self) -> None:
        now = time.time()
        # Snapshot inside the lock: expired-ban node ids + matching NodeInfo (ip/port for probing).
        probes: list[tuple[str, NodeInfo]] = []
        async with self._nodes_lock:
            for nid, unban_at in list(self._banned_nodes.items()):
                if now < unban_at:
                    continue
                node = self.nodes.get(nid)
                if node is None:
                    # Ban without NodeInfo (external ban/already cleaned node) - just lazily clear the entry, no probe.
                    self._banned_nodes.pop(nid, None)
                    self._fault_counts.pop(nid, None)
                    logger.info(f"P2-5 ban 到期节点 {nid} 无 NodeInfo, 惰性清 ban 条目")
                    continue
                probes.append((nid, node))
        if not probes:
            return
        client = await self._get_dispatch_http()
        token = self._get_dispatch_token()
        for nid, node in probes:
            ok = await self._probe_node_health(client, node, token)
            if ok:
                self.unban_node(nid)
                logger.info(f"P2-5 ban 到期节点 {nid} 健康探测 OK, 主动解封")
            else:
                # Probe failure re-bans one period - bad node not readmitted (avoids instant failure on next
                # select_nodes dispatch).
                self._banned_nodes[nid] = time.time() + self._BAN_DURATION_S
                self._fault_counts.pop(nid, None)
                logger.warning(f"P2-5 ban 到期节点 {nid} 健康探测失败, 续 ban {self._BAN_DURATION_S:.0f}s")

    # P2-5: single-node lightweight GET /api/health probe. Returns True=alive and unban-able, False=unreachable.
    #
    # SSRF guard same as _dispatch_to_node (is_safe_peer_host); short timeout (5s) to avoid slowing the health loop.
    # Any exception (connect refused/timeout/non-200/SSRF) counts as False - probe failure re-bans.
    # Any exception (connect refused/timeout/non-200/SSRF) counts as False - probe failure re-bans.
    #
    async def _probe_node_health(self, client: httpx.AsyncClient, node: NodeInfo, token: str) -> bool:
        try:
            if not is_safe_peer_host(node.ip_address):
                logger.debug(f"P2-5 探测节点 {node.node_id} ip {node.ip_address} 非安全对端, 跳过")
                return False
            url = build_safe_url(mtls_scheme(), node.ip_address, node.port, "/api/health")
            headers = {"Authorization": f"Bearer {token}", "X-Node-Id": "master", "X-Node-Role": "master"}
            resp = await client.get(url, headers=headers, timeout=5.0)
            if resp.status_code == 200:
                return True
            logger.debug(f"P2-5 探测节点 {node.node_id} HTTP {resp.status_code}, 续 ban")
            return False
        except Exception as e:
            logger.debug(f"P2-5 探测节点 {node.node_id} 异常: {e}, 续 ban")
            return False

    # ── H3 Task Persistence + Startup Recovery ──

    # spec rebuilt from model_* fields, not serialized directly;
    # #171: retry_exclude_nodes is deliberately NOT persisted — a restored task must be dispatchable
    # (the stale retry exclude from before a master restart must not starve it); _last_failed_nodes
    # is a transient per-attempt signal.
    _PERSIST_SKIP_FIELDS = {"spec", "retry_exclude_nodes", "_last_failed_nodes"}

    def _task_to_dict(self, task: ClusterTask) -> dict[str, Any]:
        d = asdict(task)
        for f in self._PERSIST_SKIP_FIELDS:
            d.pop(f, None)
        d["mode"] = task.mode.value
        d["status"] = task.status.value
        # P2-26 (audit §5.7): _retry_count is a dynamic attribute (not a dataclass field); asdict does not serialize it
        # →
        # reset to 0 after crash recovery, allowing retries beyond _max_retry_attempts. Persist/restore explicitly.
        # reset to 0 after master crash recovery, allowing extra retries beyond _max_retry_attempts. Persist/restore
        # explicitly.
        d["_retry_count"] = getattr(task, "_retry_count", 0)
        # P1-21 (audit §5.4): next_retry_at is a dynamic attribute; persist explicitly so backoff state
        # is not lost after a crash and the task is not re-dispatched immediately.
        d["next_retry_at"] = float(getattr(task, "next_retry_at", 0.0) or 0.0)
        return d

    def _task_from_dict(self, d: dict[str, Any]) -> ClusterTask:
        # RUNNING/MIGRATED restored as PENDING for re-dispatch (tasks mid-dispatch must be rescheduled after a crash)
        # P3-29: PARTIAL is terminal; keep unchanged on recovery (no re-dispatch, partial result retained)
        # P3-29: PARTIAL is terminal; keep unchanged on recovery (no re-dispatch, partial result retained)
        st = d.get("status", "pending")
        was_running = st in ("running", "migrated")
        if was_running:
            st = "pending"
        # P1-1 (audit §4.6): pre-crash assigned nodes merge into exclude_nodes, avoiding re-dispatch to the same
        # bad node (works with P1-14); clear started_at (assign_task resets it on re-dispatch);
        # do not bump retry_count (a crash is not a task failure).
        # clear started_at (assign_task resets on re-dispatch); do not bump retry_count (crash is not a task failure).
        recovered_exclude = list(d.get("exclude_nodes", []))
        recovered_assigned = list(d.get("assigned_nodes", []))
        if was_running and recovered_assigned:
            seen = set(recovered_exclude)
            # Issue #84: hard-pinned tasks do not merge the pinned node into exclude (otherwise recovery re-dispatch has
            # no node)
            _pinned = d.get("pinned_node_id", "")
            for nid in recovered_assigned:
                if nid == _pinned:
                    continue
                if nid not in seen:
                    recovered_exclude.append(nid)
                    seen.add(nid)
        t = ClusterTask(
            task_id=d["task_id"],
            name=d.get("name", ""),
            mode=ParallelMode(d.get("mode", "pipeline")),
            model_name=d.get("model_name", ""),
            model_id=d.get("model_id"),
            model_shards=d.get("model_shards", []),
            # P1-1: after RUNNING/MIGRATED recovery clear assigned_nodes (PENDING has no dispatch); original nodes
            # already in exclude.
            assigned_nodes=[] if was_running else recovered_assigned,
            status=TaskStatus(st),
            created_at=d.get("created_at", 0.0),
            # P1-1: after RUNNING/MIGRATED recovery reset started_at to 0 (assign_task resets on re-dispatch; prevents
            # stuck orphans).
            started_at=0.0 if was_running else d.get("started_at", 0.0),
            timeout_seconds=d.get("timeout_seconds", 300.0),
            error=d.get("error", ""),
            user=d.get("user", ""),
            required_capability=d.get("required_capability", ""),
            preferred_node_id=d.get("preferred_node_id", ""),
            exclude_nodes=recovered_exclude,
            priority=d.get("priority", 0),
            degraded_from_model=d.get("degraded_from_model", ""),
            degradation_count=d.get("degradation_count", 0),
            max_degradations=d.get("max_degradations", 2),
            sub_tasks=d.get("sub_tasks", []),
            cancel_reason=d.get("cancel_reason", ""),
            task_type=d.get("task_type", "inference"),
            params=d.get("params", {}),
            result=d.get("result", {}),
            owner_master=d.get("owner_master", ""),
            pinned_node_id=d.get("pinned_node_id", ""),
            tier=d.get("tier", "general"),
            batch_id=d.get("batch_id", ""),
        )
        # P2-26 (audit §5.7): restore _retry_count, so the retry budget is not reset after a crash (allows over-limit
        # retries).
        t._retry_count = int(d.get("_retry_count", 0) or 0)
        # P1-21 (audit §5.4): restore next_retry_at; a task already backing off before the crash is not re-dispatched
        # immediately.
        t.next_retry_at = float(d.get("next_retry_at", 0.0) or 0.0)
        # P2-10 (audit §5.9): PARTIAL terminal-state crash completion (enabled via env FUSION_PARTIAL_RECOVERY=1).
        # PARTIAL = DATA parallelism with some nodes succeeded; keep succeeded nodes' outputs; re-dispatch only failed
        # nodes.
        # Extract succeeded nodes from result.outputs[].node_id → merge into exclude_nodes (select_nodes skips them);
        # old outputs stored in _partial_prev_outputs, merged (not overwritten) after _dispatch_data completes;
        # switch to PENDING + clear assigned_nodes/start (re-dispatched via the same P1-1 path).
        # PARTIAL = DATA parallelism with some nodes succeeded; succeeded nodes' outputs kept, only failed nodes
        # re-dispatched.
        # Extract succeeded nodes from result.outputs[].node_id -> merge into exclude_nodes (select_nodes skips them);
        # old outputs stored in _partial_prev_outputs, merged (not overwritten) after _dispatch_data completes;
        # switch to PENDING + clear assigned_nodes/start (re-dispatch via the same P1-1 path).
        if st == "partial" and os.environ.get("FUSION_PARTIAL_RECOVERY", "0") == "1":
            prev_result = d.get("result", {}) or {}
            prev_outputs = list(prev_result.get("outputs", [])) if isinstance(prev_result, dict) else []
            prev_succeeded = {o.get("node_id") for o in prev_outputs if isinstance(o, dict) and o.get("node_id")}
            if prev_succeeded:
                seen_excl = set(recovered_exclude)
                for nid in prev_succeeded:
                    if nid not in seen_excl:
                        recovered_exclude.append(nid)
                        seen_excl.add(nid)
                t.exclude_nodes = recovered_exclude
                t._partial_prev_outputs = prev_outputs
                logger.info(
                    f"P2-10 PARTIAL 补全: {t.task_id} 保留 {len(prev_outputs)} 已成功节点 "
                    f"outputs, exclude={list(prev_succeeded)}, 转 PENDING 重派未完成节点"
                )
            # PARTIAL → PENDING re-dispatch (similar to the RUNNING/MIGRATED path)
            t.status = TaskStatus.PENDING
            t.assigned_nodes = []
            t.started_at = 0.0
        return t

    # Snapshot non-terminal tasks while holding _tasks_lock (no disk write).
    # Terminal (COMPLETED/FAILED/CANCELLED/TIMEOUT) not stored.
    #
    # P1-11 (audit §4.2): split out I/O - inside the lock only build the snapshot; persisting (incl. blocking os.fsync)
    # moved to _write_task_store, executed after _tasks_lock is released; no longer fsync under lock.
    # P2-10 (audit §5.9): PARTIAL terminal state not stored by default (keeps P3-29 no-re-dispatch); with env
    # FUSION_PARTIAL_RECOVERY=1
    # enabled PARTIAL is also persisted → after a crash _restore_tasks switches to PENDING and re-dispatches only
    # unfinished nodes (succeeded nodes
    # extracted from result.outputs[].node_id and merged into exclude_nodes), completing DATA-parallel partial-failure
    # tasks.
    # executed after _tasks_lock is released; no longer fsync under lock.
    # P2-10 (audit §5.9): PARTIAL terminal state not stored by default (keeps P3-29 no-re-dispatch); with env
    # FUSION_PARTIAL_RECOVERY=1
    # enabled, PARTIAL is also persisted -> after a crash _restore_tasks switches to PENDING and re-dispatches only
    # unfinished nodes (succeeded
    # nodes extracted from result.outputs[].node_id and merged into exclude_nodes), completing DATA-parallel
    # partial-failure tasks.
    #
    def _persist_tasks_locked(self) -> list[dict[str, Any]]:
        _TERMINAL = {
            TaskStatus.COMPLETED,
            TaskStatus.FAILED,
            TaskStatus.CANCELLED,
            TaskStatus.TIMEOUT,
            TaskStatus.PARTIAL,
        }
        partial_recovery = os.environ.get("FUSION_PARTIAL_RECOVERY", "0") == "1"
        if partial_recovery:
            _TERMINAL = {
                TaskStatus.COMPLETED,
                TaskStatus.FAILED,
                TaskStatus.CANCELLED,
                TaskStatus.TIMEOUT,
            }
        # Issue #79 snapshot test batches synchronously (built under lock, written outside by _write_task_store).
        # Only non-empty batches stored (with non-terminal tasks).
        self._pending_batch_snap = [b.to_snapshot() for b in self._test_batches.values()]
        self._pending_session_snap = [s.to_dict() for s in self._sessions.values()]
        # Issue #84 run-id index snapshot (keep only tasks that still exist; terminal-task queries go through the
        # in-memory tasks table)
        self._pending_runs_snap = {r: t for r, t in self._run_ids.items() if t in self.tasks}
        # #143 companion: snapshot idempotency keys (unexpired only) — client retries after
        # a master restart must not create duplicate tasks.
        now = time.time()
        self._pending_idempotency_snap = {k: v for k, v in self._idempotency_keys.items() if v[1] > now}
        return [self._task_to_dict(t) for t in self.tasks.values() if t.status not in _TERMINAL]

    # Write task snapshots to disk without holding _tasks_lock (P1-11: fsync moved out of the lock). Atomic tmp+replace.
    def _write_task_store(self, pending: list[dict[str, Any]]) -> None:
        if pending is None:
            return
        try:
            self._task_store_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._task_store_path.with_suffix(self._task_store_path.suffix + ".tmp")
            with open(tmp, "w") as f:
                json.dump(
                    {
                        "tasks": pending,
                        "batches": list(self._pending_batch_snap),
                        "sessions": list(self._pending_session_snap),
                        "runs": dict(self._pending_runs_snap),
                        "idempotency": dict(self._pending_idempotency_snap),
                        "saved_at": time.time(),
                    },
                    f,
                    ensure_ascii=False,
                )
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self._task_store_path)
            # P1-11: persist succeeded - record timestamp + clear dirty flag (on failure it stays dirty; _persist_loop
            # retries next round).
            self._last_persist_ts = time.time()
            self._persist_dirty = False
            logger.debug(f"H3 任务持久化: {len(pending)} 非终态任务落盘")
        except Exception as e:
            # P1-15 (audit §5.6): persist failures are not silently swallowed - task persistence is the foundation of
            # crash recovery;
            # on failure RUNNING tasks cannot be recovered after a master crash. Emit critical alert + failure metric,
            # wired to P0-8 Observability.
            # RUNNING tasks cannot be recovered after a master crash. Emit critical alert + failure metric, wired to
            # P0-8 Observability.
            logger.error(f"H3 任务持久化失败: {e}")
            obs = self._observability
            if obs is not None:
                try:
                    obs.create_alert(
                        severity="critical",
                        title="H3 任务持久化失败",
                        message=(
                            f"任务落盘失败: {e}。Master 崩溃后 RUNNING 任务将无法恢复, "
                            f"请检查磁盘/权限: {self._task_store_path}"
                        ),
                    )
                    obs.record_metric("cluster", "task_persist_failed", 1.0)
                except Exception as alert_err:
                    logger.error(f"H3 持久化失败告警发出异常: {alert_err}")

    # Snapshot under lock → release lock → persist (P1-11: fsync does not hold the lock). HA leader additionally pushes
    # task snapshots to standbys.
    async def _persist_tasks(self) -> None:
        snapshot: list[dict[str, Any]] = []
        targets: list[tuple[str, str, int, dict[str, Any]]] = []
        async with self._tasks_lock:
            snapshot = self._persist_tasks_locked()
            # HA: leader builds push targets (payload built under lock, sent async outside)
            targets = self._sync_tasks_to_standbys_locked()
        # P1-11: persist (fsync) moved out of the _tasks_lock hold region. P0-4: fsync blocks the event loop, moved to
        # to_thread.
        await asyncio.to_thread(self._write_task_store, snapshot)
        if targets:
            await self._push_sync_to_standbys(targets)

    # Startup recovery: read disk → rebuild non-terminal tasks (RUNNING/MIGRATED → PENDING re-dispatch). Returns the
    # recovered count.
    async def _restore_tasks(self) -> int:
        if not self._task_store_path.exists():
            return 0
        try:
            data = json.loads(self._task_store_path.read_text())
        except Exception as e:
            logger.error(f"H3 任务恢复读盘失败: {e}")
            return 0
        tasks = data.get("tasks", [])
        batches_data = data.get("batches", [])
        restored = 0
        async with self._tasks_lock:
            for d in tasks:
                try:
                    task = self._task_from_dict(d)
                    self.tasks[task.task_id] = task
                    restored += 1
                except Exception as e:
                    logger.warning(f"H3 任务恢复跳过 {d.get('task_id', '?')}: {e}")
            # Issue #79 restore test batch registry (backward compatible: old files without the batches key → skip
            # empty)
            for bd in batches_data:
                try:
                    batch = TestBatch.from_snapshot(bd)
                    if batch.batch_id:
                        self._test_batches[batch.batch_id] = batch
                except Exception as e:
                    logger.warning(f"#79 测试批次恢复跳过 {bd.get('batch_id', '?')}: {e}")
            # Issue #82 restore session registry (backward compatible: old files without the sessions key → skip empty)
            for sd in data.get("sessions", []):
                try:
                    sess = ClusterSession.from_dict(sd)
                    if sess.session_id:
                        self._sessions[sess.session_id] = sess
                except Exception as e:
                    logger.warning(f"#82 会话恢复跳过 {sd.get('session_id', '?')}: {e}")
            # Issue #84 restore run-id index (backward compatible: old files without the runs key → skip)
            for rid, tid in (data.get("runs", {}) or {}).items():
                if rid and tid in self.tasks:
                    self._run_ids[rid] = tid
            # #143 companion: restore idempotency keys (unexpired only; old files without the key are skipped)
            now = time.time()
            for k, v in (data.get("idempotency", {}) or {}).items():
                try:
                    task_id, expires_at = v[0], float(v[1])
                    if expires_at > now and task_id:
                        self._idempotency_keys[k] = (task_id, expires_at)
                except Exception as e:
                    logger.warning(f"#143 幂等键恢复跳过 {k!r}: {e}")
        if restored:
            logger.warning(f"H3 启动恢复 {restored} 任务 (崩溃前未完成, 已置 PENDING 待重派)")
        return restored

    # Update node heartbeat under lock - routing layers must not mutate node fields directly (races with
    # _health_check_loop).
    async def update_heartbeat(
        self,
        node_id: str,
        total_memory_gb: float | None = None,
        available_memory_gb: float | None = None,
        active_tasks: int | None = None,
        supervisor_available: bool | None = None,
        models: list[str] | None = None,
    ) -> bool:
        async with self._nodes_lock:
            node = self.nodes.get(node_id)
            if not node:
                return False
            node.last_heartbeat = time.time()
            if total_memory_gb is not None:
                node.total_memory_gb = total_memory_gb
            if available_memory_gb is not None:
                node.available_memory_gb = available_memory_gb
            if active_tasks is not None:
                node.active_tasks = active_tasks
            if supervisor_available is not None:
                node.supervisor_available = supervisor_available
            if models is not None:
                # #179: refresh the served-model list on every heartbeat (60s agent-side cache).
                node.models = list(dict.fromkeys(models))
            if node.status == NodeStatus.OFFLINE:
                node.status = NodeStatus.ONLINE
                logger.info(f"节点恢复上线: {node_id}")
            return True

    # ── Issue #82 resident-node session registry ──

    # Issue #84 sandbox delegation run-id registration (X-Fusion-Run-Id → task_id), idempotent overwrite.
    #
    # agent-studio queries dispatch status by run_id (attach/resume); resubmission with the same run_id (idempotency key
    # reuse/retry) overwrites to point at the latest task.
    # reuse/retry) overwrites to point at the latest task.
    #
    async def register_run_id(self, run_id: str, task_id: str) -> None:
        if not run_id or not task_id:
            raise ValueError("run_id/task_id 不可为空")
        async with self._tasks_lock:
            self._run_ids[run_id] = task_id
            self._persist_dirty = True
        logger.info(f"#84 run-id 登记: {run_id} → {task_id}")

    # Issue #84 look up a task by run_id (lock-free dict read; keys/values written under _tasks_lock; atomic under GIL).
    def get_task_by_run_id(self, run_id: str) -> ClusterTask | None:
        if not run_id:
            return None
        task_id = self._run_ids.get(run_id)
        if not task_id:
            return None
        return self.tasks.get(task_id)

    # Register/refresh a resident-node session (upsert, idempotent).
    #
    # The origin device registers at session start; after handoff host_node=the resident node. Re-register after closed
    # = reactivate.
    #
    async def register_session(
        self,
        session_id: str,
        origin_node: str = "",
        host_node: str = "",
        owner: str = "",
        meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if not session_id:
            raise ValueError("session_id 不可为空")
        async with self._tasks_lock:
            now = time.time()
            s = self._sessions.get(session_id)
            if s is None:
                s = ClusterSession(session_id=session_id, created_at=now)
                self._sessions[session_id] = s
            s.origin_node = origin_node or s.origin_node
            # host defaults to origin when unspecified (registration means running locally); host_node changes at
            # handoff.
            s.host_node = host_node or s.host_node or origin_node
            s.owner = owner or s.owner
            if meta:
                s.meta = {**(s.meta or {}), **meta}
            s.state = "active"
            s.updated_at = now
            self._persist_dirty = True
        logger.info(f"#82 会话登记: {session_id} origin={s.origin_node} host={s.host_node}")
        return s.to_dict()

    # Session handoff - origin laptop offline, host_node switched to the resident node, state → handed_off.
    #
    # Target node must be registered (check under _nodes_lock, session ops under _tasks_lock; the two locks never nest).
    #
    async def handoff_session(self, session_id: str, target_node_id: str) -> dict[str, Any]:
        if not session_id:
            raise ValueError("session_id 不可为空")
        if not target_node_id:
            raise ValueError("target_node_id 不可为空")
        async with self._nodes_lock:
            target_exists = target_node_id in self.nodes
        if not target_exists:
            raise ValueError(f"目标节点未注册: {target_node_id}")
        async with self._tasks_lock:
            s = self._sessions.get(session_id)
            if s is None:
                raise KeyError(session_id)
            if s.state == "closed":
                raise ValueError(f"会话已终态 (closed), 不可交接: {session_id}")
            s.host_node = target_node_id
            s.state = "handed_off"
            s.updated_at = time.time()
            self._persist_dirty = True
        logger.info(f"#82 会话交接: {session_id} → {target_node_id} (state=handed_off)")
        return s.to_dict()

    async def get_session(self, session_id: str) -> dict[str, Any] | None:
        async with self._tasks_lock:
            s = self._sessions.get(session_id)
            return s.to_dict() if s else None

    async def list_sessions(self) -> list[dict[str, Any]]:
        async with self._tasks_lock:
            return [s.to_dict() for s in self._sessions.values()]

    async def close_session(self, session_id: str) -> dict[str, Any]:
        async with self._tasks_lock:
            s = self._sessions.get(session_id)
            if s is None or s.state == "closed":
                raise KeyError(session_id)
            s.state = "closed"
            s.updated_at = time.time()
            self._persist_dirty = True
        logger.info(f"#82 会话关闭: {session_id}")
        return s.to_dict()

    # Mark node faulty under lock + accumulate fault counts (F-A13: reaching the threshold within the window auto-bans).
    async def report_fault(self, node_id: str, fault_type: str = "", message: str = "") -> bool:
        async with self._nodes_lock:
            node = self.nodes.get(node_id)
            if not node:
                return False
            node.status = NodeStatus.FAULT
            now = time.time()
            counts = self._fault_counts[node_id]
            counts.append(now)
            # Lazily clean old faults outside the window
            self._fault_counts[node_id] = [t for t in counts if now - t <= self._FAULT_WINDOW_S]
            windowed = self._fault_counts[node_id]
            logger.warning(
                f"节点故障: {node_id} [{fault_type}] {message} (窗口内 {len(windowed)}/{self._FAULT_THRESHOLD})"
            )
            if len(windowed) >= self._FAULT_THRESHOLD:
                self._banned_nodes[node_id] = now + self._BAN_DURATION_S
                logger.warning(f"节点故障达阈值自动 ban: {node_id} ({self._BAN_DURATION_S:.0f}s) [{fault_type}]")
            return True

    # Pure snapshot: returns nodes currently ONLINE/BUSY with fresh heartbeats; mutates nothing.
    #
    # State transitions (ONLINE→BUSY/OFFLINE, BUSY→ONLINE/OFFLINE) are performed centrally by _refresh_node_statuses
    # inside _health_check_loop - reads must not have side effects (R6).
    # executed centrally in _health_check_loop - read operations must not have side effects (R6).
    #
    async def get_online_nodes(self) -> list[NodeInfo]:
        now = time.time()
        online = []
        async with self._nodes_lock:
            for node in self.nodes.values():
                if node.status in (NodeStatus.ONLINE, NodeStatus.BUSY):
                    if now - node.last_heartbeat < self.heartbeat_timeout:
                        online.append(node)
        return online

    # Unified state transitions - called only from _health_check_loop, never on read paths.
    #
    # P1-15 (audit §4.8): when a node goes OFFLINE, trigger fast retry for its in-flight RUNNING tasks - offline
    # assigned nodes attached as the #171 bounded retry exclude + switch to PENDING + _enqueue_retry, avoiding the
    # full 300s timeout wait.
    # Rate limited: one refresh batches per node (all just-OFFLINE nodes handled together, no repeated migration
    # flapping).
    # task.exclude_nodes (P1-14) + switch to PENDING + _enqueue_retry, avoiding the full 300s timeout wait.
    # Rate limited: one refresh batches per node (all just-OFFLINE nodes handled together, no repeated migration
    # flapping).
    #
    async def _refresh_node_statuses(self) -> None:
        now = time.time()
        offline_nodes: list[str] = []
        async with self._nodes_lock:
            for node in self.nodes.values():
                if node.status == NodeStatus.ONLINE:
                    if now - node.last_heartbeat >= self.heartbeat_timeout:
                        node.status = NodeStatus.OFFLINE
                        offline_nodes.append(node.node_id)
                        logger.warning(f"节点心跳超时: {node.hostname}")
                    elif node.active_tasks >= node.max_tasks:
                        node.status = NodeStatus.BUSY
                        logger.info(f"节点任务满载: {node.hostname} ({node.active_tasks}/{node.max_tasks})")
                elif node.status == NodeStatus.BUSY:
                    if now - node.last_heartbeat >= self.heartbeat_timeout:
                        node.status = NodeStatus.OFFLINE
                        offline_nodes.append(node.node_id)
                        logger.warning(f"节点心跳超时(BUSY): {node.hostname}")
                    elif node.active_tasks < node.max_tasks:
                        node.status = NodeStatus.ONLINE
                        logger.info(f"节点恢复空闲: {node.hostname}")
                elif node.status == NodeStatus.FAULT:
                    # #168: FAULT was latched forever (never touched here) and starved dispatch even
                    # after the agent re-registered/heartbeated. A fresh heartbeat proves liveness —
                    # recover to ONLINE (fault counts decay via the report_fault window). A stale
                    # heartbeat transitions to OFFLINE like every other live state.
                    if now - node.last_heartbeat < self.heartbeat_timeout:
                        node.status = NodeStatus.ONLINE
                        logger.info(f"#168 节点故障恢复: {node.hostname} (心跳新鲜, FAULT → ONLINE)")
                    else:
                        node.status = NodeStatus.OFFLINE
                        offline_nodes.append(node.node_id)
                        logger.warning(f"#168 节点故障转离线: {node.hostname} (心跳过期)")
        # P1-15: OFFLINE nodes' in-flight tasks switch to retry (take _tasks_lock outside _nodes_lock, no nesting).
        if not offline_nodes:
            return
        offline_set = set(offline_nodes)
        _snapshot: list[dict[str, Any]] | None = None
        async with self._tasks_lock:
            affected = [
                t
                for t in self.tasks.values()
                if t.status == TaskStatus.RUNNING and any(nid in offline_set for nid in t.assigned_nodes)
            ]
            if not affected:
                return
            for task in affected:
                # #171: attach only the OFFLINE assigned nodes as the failed set for this attempt
                # (bounded retry exclude via _enqueue_retry), clear assigned_nodes, go through
                # _enqueue_retry (backoff + retry budget; not direct assign to avoid lock nesting).
                task._last_failed_nodes = [nid for nid in task.assigned_nodes if nid in offline_set]
                task.assigned_nodes = []
                task.status = TaskStatus.MIGRATED  # transient marker; _enqueue_retry flips to PENDING
                self._enqueue_retry(task)
            _snapshot = self._persist_tasks_locked()
        if _snapshot is not None:
            await asyncio.to_thread(self._write_task_store, _snapshot)
        logger.warning(f"P1-15 OFFLINE 节点在途任务迁移: nodes={offline_nodes} tasks={len(affected)}")

    # Check whether a node's heartbeat timed out.
    async def check_heartbeat(self, node_id: str) -> bool:
        async with self._nodes_lock:
            node = self.nodes.get(node_id)
            if not node:
                return False
            now = time.time()
            if now - node.last_heartbeat > self.heartbeat_timeout:
                node.status = NodeStatus.OFFLINE
                return False
            return True

    # Sync base metrics from NodeInfo into LoadRouter.
    #
    # Issue #64: metal_util derived from NodeInfo.gpu_memory_*_gb (agent heartbeat already stores real MLX memory),
    # no longer always 0.0 (VRAM_FIRST weight 0.2 was a dead field).
    # no longer always 0.0 (VRAM_FIRST weight 0.2 was a dead field).
    #
    def _sync_node_metrics(self, info: NodeInfo) -> None:
        uma_ratio = 1.0 - (info.available_memory_gb / max(info.total_memory_gb, 1))
        metal_util = (
            round(min(1.0, info.gpu_memory_used_gb / max(info.gpu_memory_total_gb, 0.001)), 3)
            if info.gpu_memory_total_gb > 0
            else 0.0
        )
        metrics = LoadMetrics(
            uma_used_ratio=uma_ratio,
            cpu_percent=0.0,
            metal_util=metal_util,
            task_queue_len=info.active_tasks,
            net_rtt_ms=info.network_rtt_ms,
            node_id=info.node_id,
        )
        self.load_router.update_metrics(info.node_id, metrics)

    # Update node load metrics (called by Worker reports).
    #
    # Issue #64: gpu_memory_*_gb reported by agent heartbeat as real MLX Metal memory, stored on NodeInfo for inspection
    # endpoints.
    # Issue #73: supervisor_available reported by agent heartbeat (SupervisorBridge.call pings fusion-sv status).
    # #73: supervisor_available reported by agent heartbeat (SupervisorBridge.call pings fusion-sv status).
    #
    async def update_node_load(
        self,
        node_id: str,
        metrics: LoadMetrics,
        gpu_memory_used_gb: float | None = None,
        gpu_memory_total_gb: float | None = None,
        supervisor_available: bool | None = None,
    ) -> None:
        async with self._nodes_lock:
            node = self.nodes.get(node_id)
            if not node:
                logger.warning(f"更新负载: 节点不存在 {node_id}")
                return
            self.load_router.update_metrics(node_id, metrics)
            # Write key fields back to NodeInfo
            node.available_memory_gb = node.total_memory_gb * (1.0 - metrics.uma_used_ratio)
            node.active_tasks = metrics.task_queue_len
            node.network_rtt_ms = metrics.net_rtt_ms
            if gpu_memory_used_gb is not None:
                node.gpu_memory_used_gb = gpu_memory_used_gb
            if gpu_memory_total_gb is not None:
                node.gpu_memory_total_gb = gpu_memory_total_gb
            if supervisor_available is not None:
                node.supervisor_available = supervisor_available
            logger.debug(
                f"节点负载更新: {node_id} uma={metrics.uma_used_ratio:.2f} "
                f"metal={metrics.metal_util:.2f} gpu={node.gpu_memory_used_gb:.1f}/{node.gpu_memory_total_gb:.1f}GB"
            )

    # Issue #63: set node drain state - a draining node takes no new tasks (in-flight continues).
    # #143 companion: drain intent is persisted to drain_state.json and re-applied when
    # the agent re-registers after a master restart.
    async def set_node_draining(self, node_id: str, draining: bool) -> bool:
        async with self._nodes_lock:
            node = self.nodes.get(node_id)
            if not node:
                logger.warning(f"set_node_draining: 节点不存在 {node_id}")
                return False
            node.draining = draining
            if draining:
                self._drain_state[node_id] = True
            else:
                self._drain_state.pop(node_id, None)
            logger.info(f"节点 drain 状态: {node_id} draining={draining}")
        await asyncio.to_thread(self._save_drain_state)
        return True

    # #143 companion: atomically persist drain state. Small file (draining node ids only), failure logs a warning.
    def _save_drain_state(self) -> None:
        try:
            self._drain_state_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._drain_state_path.with_suffix(self._drain_state_path.suffix + ".tmp")
            with open(tmp, "w") as f:
                json.dump(
                    {"draining": sorted(self._drain_state), "saved_at": time.time()},
                    f,
                    ensure_ascii=False,
                )
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self._drain_state_path)
        except Exception as e:
            logger.warning(f"#143 drain 状态落盘失败 (重启后 drain 意图可能丢失): {e}")

    # #143 companion: restore drain intent at startup.
    def _load_drain_state(self) -> dict[str, bool]:
        if not self._drain_state_path.exists():
            return {}
        try:
            data = json.loads(self._drain_state_path.read_text())
            state = {nid: True for nid in (data.get("draining", []) or []) if nid}
            if state:
                logger.info(f"#143 drain 状态已恢复: {len(state)} 节点保持 draining")
            return state
        except Exception as e:
            logger.warning(f"#143 drain 状态恢复读盘失败 (从空状态启动): {e}")
            return {}

    # Issue #69: count in-flight tasks on a node (RUNNING and node in assigned_nodes). Holds _tasks_lock.
    async def _inflight_count_for_node(self, node_id: str) -> int:
        async with self._tasks_lock:
            return sum(
                1 for t in self.tasks.values() if t.status == TaskStatus.RUNNING and node_id in (t.assigned_nodes or [])
            )

    # Issue #69: drain status contract - {draining, in_flight, ready, long_task_active}.
    #
    # ready = draining AND in_flight==0 (supervisor waits for this signal before stopping the service).
    # long_task_active = an in-flight task has timeout_seconds > LONG_TASK_THRESHOLD (MVP refuse-long signal).
    # Node missing → None.
    # long_task_active = an in-flight task has timeout_seconds > LONG_TASK_THRESHOLD (MVP refuse-long signal).
    # Node missing -> None.
    #
    async def drain_status(self, node_id: str) -> dict[str, Any] | None:
        threshold = self._drain_long_task_threshold
        async with self._nodes_lock:
            node = self.nodes.get(node_id)
            if not node:
                logger.warning(f"drain_status: 节点不存在 {node_id}")
                return None
            draining = node.draining
        in_flight = await self._inflight_count_for_node(node_id)
        long_task_active = False
        async with self._tasks_lock:
            for t in self.tasks.values():
                if (
                    t.status == TaskStatus.RUNNING
                    and node_id in (t.assigned_nodes or [])
                    and t.timeout_seconds > threshold
                ):
                    long_task_active = True
                    break
        ready = draining and in_flight == 0
        return {
            "node_id": node_id,
            "draining": draining,
            "in_flight": in_flight,
            "ready": ready,
            "long_task_active": long_task_active,
        }

    # ── Resource Scheduling ──

    # Select the best nodes per policy. M4-01 load-aware + M4-02 local-first.
    #
    # Issue #63: task_tier - heavy/general, passed to LoadRouter for heavy-role affinity (soft bonus).
    # Issue #63: draining nodes take no new tasks (in-flight continues).
    # Issue #65: shard_roles - pipeline mode only selects nodes with these roles (hard filter).
    # Issue #84: pinned_node_id - sandbox delegation hard pin; candidates collapse to that node (offline/ban/draining
    # filtered out → return empty, dispatch fails/queues; never reroutes to another node).
    # #63: draining nodes take no new tasks (in-flight continues).
    # #65: shard_roles - pipeline mode only selects nodes with these roles (hard filter).
    # #84: pinned_node_id - sandbox delegation hard pin; candidates collapse to that node (offline/ban/draining
    # filtered out -> return empty, dispatch fails/queues; never reroutes to another node).
    #
    async def select_nodes(
        self,
        mode: ParallelMode,
        required_memory_gb: float = 0.0,
        count: int = 1,
        required_capability: str = "",
        preferred_node_id: str = "",
        exclude_nodes: list[str] | None = None,
        task_tier: str = "general",
        shard_roles: list[str] | None = None,
        pinned_node_id: str = "",
        model_name: str = "",
    ) -> list[NodeInfo]:
        candidates = await self.get_online_nodes()

        # S1 circuit breaker: skip nodes in ban period (accumulated dispatch failures past the threshold auto-ban; no
        # longer selected)
        candidates = [n for n in candidates if not self.is_node_banned(n.node_id)]

        # Issue #63: draining nodes take no new tasks
        candidates = [n for n in candidates if not n.draining]

        # #179: model-aware selection - only nodes reporting the requested model stay candidates.
        # Fail-closed: nodes with an empty models list are treated as not serving the model, so an
        # unreported model never silently routes to a node that cannot serve it. Callers that do not
        # pass model_name keep the legacy behavior.
        if model_name:
            candidates = [n for n in candidates if model_name in n.models]
            if not candidates:
                logger.warning(f"select_nodes: 无节点可服务模型 {model_name!r} (模型感知过滤后为空)")

        # Issue #65: pipeline shard role hard filter - dispatch only to nodes whose role is in pipeline_shard_roles
        if mode == ParallelMode.PIPELINE and shard_roles:
            candidates = [n for n in candidates if n.role in shard_roles]

        # Issue #31 retry node avoidance: hard blacklist filter (failed nodes carried into retries,
        # breaking the "retry to same bad node" loop)
        if exclude_nodes:
            excluded = set(exclude_nodes)
            candidates = [n for n in candidates if n.node_id not in excluded]
            if not candidates:
                logger.warning(f"select_nodes: exclude_nodes={list(excluded)} 过滤后无候选节点")
                return []

        # Issue #84: hard-pin filter - keep only the pinned node as candidate (applied after exclude/ban/draining;
        # strongest semantics)
        if pinned_node_id:
            candidates = [n for n in candidates if n.node_id == pinned_node_id]
            if not candidates:
                logger.warning(f"select_nodes: pinned 节点不可用: {pinned_node_id}")
                return []

        # M3-05 capability filter (#79: tags ∪ drivers; nodes report capabilities via drivers)
        if required_capability:
            candidates = [n for n in candidates if required_capability in n.tags or required_capability in n.drivers]

        if required_memory_gb > 0:
            candidates = [n for n in candidates if n.available_memory_gb >= required_memory_gb]

        candidate_ids = [n.node_id for n in candidates]
        required_uma = required_memory_gb / max(sum(n.total_memory_gb for n in candidates) or 1, 1)

        # M4-01 prefer LoadRouter structured scoring
        # Issue #63: pass task_tier + node role map; heavy tasks prefer heavy-role nodes (soft bonus).
        node_roles = {n.node_id: n.role for n in candidates}
        results = self.load_router.select_n(
            candidate_ids=candidate_ids,
            count=count,
            preferred_node_id=preferred_node_id,
            required_uma_ratio=required_uma,
            task_tier=task_tier,
            node_roles=node_roles,
        )

        if results:
            id_to_node = {n.node_id: n for n in candidates}
            selected = [id_to_node[r.node_id] for r in results if r.node_id in id_to_node]
            if selected:
                return selected

        # Fallback: fall back to the old logic when no LoadMetrics
        if preferred_node_id:
            preferred = [n for n in candidates if n.node_id == preferred_node_id]
            others = [n for n in candidates if n.node_id != preferred_node_id]
            candidates = preferred + others

        if mode == ParallelMode.PIPELINE:
            candidates.sort(key=lambda n: n.score, reverse=True)
        else:
            candidates.sort(key=lambda n: (n.active_tasks, -n.score))

        return candidates[:count]

    # Re-pick free nodes under lock - called when select_nodes ran outside the lock and concurrent grabbing filled the
    # preferred node.
    # Reuses select_nodes' filter/sort logic but reads self.nodes directly (already holding _nodes_lock).
    # Returns only online, non-banned nodes with active_tasks < max_tasks.
    # Reuses select_nodes' filter/sort logic but reads self.nodes directly (already holding _nodes_lock).
    # Returns only online, non-banned nodes with active_tasks < max_tasks.
    #
    def _select_free_nodes_locked(
        self,
        mode: ParallelMode,
        required_memory_gb: float,
        required_capability: str,
        exclude_ids: set[str],
        count: int,
    ) -> list[NodeInfo]:
        if count <= 0:
            return []
        candidates = [
            n
            for n in self.nodes.values()
            if n.status == NodeStatus.ONLINE
            and n.node_id not in exclude_ids
            and n.active_tasks < n.max_tasks
            and not self._is_node_banned_locked(n.node_id)
            and not n.draining  # Issue #63: draining nodes take no new tasks
        ]
        if required_capability:
            candidates = [n for n in candidates if required_capability in n.tags or required_capability in n.drivers]
        if required_memory_gb > 0:
            candidates = [n for n in candidates if n.available_memory_gb >= required_memory_gb]
        if mode == ParallelMode.PIPELINE:
            candidates.sort(key=lambda n: n.score, reverse=True)
        else:
            candidates.sort(key=lambda n: (n.active_tasks, -n.score))
        return candidates[:count]

    # ── P1-H Priority Queue + Tenant Quotas ──

    # Current RUNNING task count for a tenant (called under lock, reads self.tasks directly).
    def _running_count_for_user(self, user: str) -> int:
        if not user:
            user = ""
        return sum(1 for t in self.tasks.values() if t.status == TaskStatus.RUNNING and (t.user or "") == user)

    # Issue #74: set a per-tenant concurrency quota (called on fusion-identity opt-in). 0=unlimited.
    #
    # _tenant_quotas guarded by _tasks_lock. Injected by the master_server submit route after resolving the user.
    #
    async def set_tenant_quota(self, tid: str, concurrent: int) -> None:
        async with self._tasks_lock:
            if concurrent <= 0:
                self._tenant_quotas.pop(tid, None)
            else:
                self._tenant_quotas[tid] = concurrent
            logger.info(f"#74 per-tenant 配额设置: tid={tid} concurrent={concurrent}")

    # Issue #74: the tenant's concurrency cap - per-tenant override first, else global _tenant_max_concurrent. Called
    # under lock.
    def _tenant_limit_for(self, user: str) -> int:
        if user and user in self._tenant_quotas:
            return self._tenant_quotas[user]
        return self._tenant_max_concurrent

    # P1-H: set tenant concurrency quota (0=unlimited). Lets the CLI inject from ClusterConfig.
    #
    # P1-19: max_pending_queue = priority queue length cap (0=unlimited); full queue rejects submit enqueue.
    # None = keep current value (backward compatible with old callers passing only tenant_max_concurrent).
    # Issue #71: idempotency_ttl_seconds = idempotency key lifetime in seconds; an expired key hit means a new task.
    # None = keep default 86400.
    # None = keep current value (backward compatible with old callers passing only tenant_max_concurrent).
    # #71: idempotency_ttl_seconds = idempotency key lifetime in seconds; expired key reuse means a new task. None =
    # keep default 86400.
    #
    def configure_scheduling(
        self,
        tenant_max_concurrent: int,
        max_pending_queue: int | None = None,
        idempotency_ttl_seconds: float | None = None,
        drain_long_task_threshold: float | None = None,
    ) -> None:
        self._tenant_max_concurrent = max(0, int(tenant_max_concurrent))
        logger.info(f"P1-H 租户并发配额: {self._tenant_max_concurrent} (0=不限)")
        if max_pending_queue is not None:
            self._MAX_PENDING_QUEUE = max(0, int(max_pending_queue))
            logger.info(f"P1-19 优先级队列上限: {self._MAX_PENDING_QUEUE} (0=不限)")
        if idempotency_ttl_seconds is not None:
            self._idempotency_ttl = max(0.0, float(idempotency_ttl_seconds))
            logger.info(f"#71 幂等键 TTL: {self._idempotency_ttl}s")
        if drain_long_task_threshold is not None:
            self._drain_long_task_threshold = max(0.0, float(drain_long_task_threshold))
            logger.info(f"#69 drain 长任务阈值: {self._drain_long_task_threshold}s")

    # ── Issue #71 Idempotency Keys ──

    # Idempotency key hit → return the existing task_id (no new task); miss/expired/task terminal → None.
    #
    # Holds _tasks_lock. Expired keys lazily evicted on access. Terminal tasks do not hit (allows same-key retry reuse).
    #
    async def try_idempotency(self, key: str) -> str | None:
        if not key:
            return None
        now = time.time()
        async with self._tasks_lock:
            entry = self._idempotency_keys.get(key)
            if entry is not None:
                task_id, expires_at = entry
                if now >= expires_at:
                    del self._idempotency_keys[key]
                    logger.debug(f"#71 幂等键过期清除: key={key!r}")
                    return None
                task = self.tasks.get(task_id)
                if task is not None and task.status in (
                    TaskStatus.COMPLETED,
                    TaskStatus.FAILED,
                    TaskStatus.CANCELLED,
                    TaskStatus.TIMEOUT,
                ):
                    del self._idempotency_keys[key]
                    logger.info(
                        f"#71 幂等键关联任务已终态, 允许复用: key={key!r} task={task_id} status={task.status.value}"
                    )
                    return None
                st = task.status.value if task else "gone"
                logger.info(f"#71 幂等命中: key={key!r} → task_id={task_id} status={st}")
                return task_id
            return None

    # Register idempotency key → task_id mapping. Holds _tasks_lock. Drops oldest when at cap.
    async def register_idempotency(self, key: str, task_id: str) -> None:
        if not key:
            return
        now = time.time()
        async with self._tasks_lock:
            if len(self._idempotency_keys) >= self._MAX_IDEMPOTENCY_KEYS and key not in self._idempotency_keys:
                oldest = next(iter(self._idempotency_keys))
                del self._idempotency_keys[oldest]
                logger.warning(f"#71 幂等键达上限 {self._MAX_IDEMPOTENCY_KEYS}, 丢弃最旧: key={oldest!r}")
            self._idempotency_keys[key] = (task_id, now + self._idempotency_ttl)
            logger.debug(f"#71 幂等键登记: key={key!r} → task_id={task_id} ttl={self._idempotency_ttl}s")

    # ── F3 (#27): /v1/chat/completions lightweight proxy tenant quota ──

    # Try to take one tenant in-flight inference slot. Returns False when over quota (caller replies 429).
    #
    # Unlike _running_count_for_user: the chat proxy creates no task (synchronous return), never enters self.tasks,
    # hence an independent counter. Quota reuses per-tenant (_tenant_limit_for, 0=unlimited). Pure counting under lock,
    # no await, safe.
    # hence an independent counter. Quota reuses per-tenant (_tenant_limit_for, 0=unlimited). Pure counting under lock,
    # no await, safe.
    #
    # #179: cluster model inventory — union of models reported by all known nodes (online or not;
    # callers filter by availability as needed). Used by the master /v1/models aggregation endpoint.
    def cluster_models(self) -> list[str]:
        models: set[str] = set()
        for node in self.nodes.values():
            models.update(node.models)
        return sorted(models)

    async def acquire_chat_slot(self, user: str) -> bool:
        limit = self._tenant_limit_for(user)
        if limit == 0:
            return True
        uid = user or ""
        async with self._chat_lock:
            current = self._inflight_chat.get(uid, 0)
            if current >= limit:
                logger.info(f"chat 代理租户配额满: user={uid!r} {current}/{limit}")
                return False
            self._inflight_chat[uid] = current + 1
            return True

    # Release one tenant in-flight inference slot (called in finally, prevents leaks). No-op when quota 0=unlimited.
    async def release_chat_slot(self, user: str) -> None:
        if self._tenant_limit_for(user) == 0:
            return
        uid = user or ""
        async with self._chat_lock:
            current = self._inflight_chat.get(uid, 0)
            if current <= 1:
                self._inflight_chat.pop(uid, None)
            else:
                self._inflight_chat[uid] = current - 1

    # Enqueue into the priority queue - insert in descending priority order to keep the queue ordered (stable sort).
    #
    # Also registered in self.tasks - queued tasks must be findable by cancel_task/list_tasks/H3 persistence
    # (PENDING is non-terminal; _persist_tasks_locked persists it).
    # (PENDING is non-terminal; _persist_tasks_locked persists it).
    #
    # P1-19 (audit §4.7): queue at _MAX_PENDING_QUEUE cap rejects enqueue (force=True exception -
    # internal drain re-enqueue/retry backfill bypasses the cap, avoiding losing already-queued tasks).
    # Returns False → caller (assign_task entry) returns False → master_server submit 503 cluster queue full.
    # internal drain re-enqueue/retry backfill bypasses the cap, avoiding losing already-queued tasks). Returns False ->
    # caller (assign_task
    # first entry) returns False -> master_server submit 503 cluster queue full.
    #
    def _enqueue_pending(self, task: ClusterTask, *, force: bool = False) -> bool:
        if not force and len(self._pending_queue) >= self._MAX_PENDING_QUEUE:
            logger.warning(f"P1-19 待派发队列已满 ({self._MAX_PENDING_QUEUE}), 拒入队: {task.name} ({task.task_id})")
            return False
        task.status = TaskStatus.PENDING
        task.assigned_nodes = []
        self.tasks[task.task_id] = task
        idx = len(self._pending_queue)
        for i, t in enumerate(self._pending_queue):
            if task.priority > t.priority:
                idx = i
                break
        self._pending_queue.insert(idx, task)
        logger.info(
            f"P1-H 任务入队: {task.name} ({task.task_id}) user={task.user} "
            f"priority={task.priority} 队列长度={len(self._pending_queue)}"
        )
        return True

    # Dispatch dispatchable tasks from the queue - called when a node frees up/quota is released.
    #
    # Caller must hold _tasks_lock. Pops queue-head tasks one by one and retries assign_task;
    # assign_task takes the lock internally - release first here, then re-enter, avoiding double locking.
    # assign_task takes the lock internally - release first here, then re-enter, avoiding double locking.
    #
    async def _drain_pending_locked(self) -> None:
        if not self._pending_queue:
            return
        # Snapshot the queue; dispatch one by one after releasing the lock (assign_task takes its own lock).
        queued = self._pending_queue[:]
        self._pending_queue.clear()
        logger.info(f"P1-H 排空队列: {len(queued)} 个待派发任务")
        for task in queued:
            ok = await self.assign_task(task)
            if not ok:
                # Still undeliverable (not enough nodes/quota full) → re-enqueue, preserving priority order.
                # P1-19: force=True - internal drain re-enqueue bypasses the queue cap (the task was already queued, not
                # a new submit).
                # P1-19: force=True - internal drain re-enqueue bypasses the queue cap (the task was already queued, not
                # a new submit).
                self._enqueue_pending(task, force=True)

    # #176: self-healing pending-queue redrive. The queue only drained on node register / task
    # complete / cancel before — a task requeued by the retry-exclusion select-fail path had NO
    # trigger once nodes recovered (heartbeat offline→online did not drain, retry loop no longer
    # owned the task) and sat PENDING forever. The health loop calls this every cycle: drain when
    # the queue is non-empty and at least one node is online.
    async def _redrive_pending_if_online(self) -> None:
        if not self._pending_queue:
            return
        async with self._nodes_lock:
            online = any(n.status == NodeStatus.ONLINE for n in self.nodes.values())
        if not online:
            return
        logger.info(f"#176 待派发队列自愈重驱: {len(self._pending_queue)} 个任务, 有在线节点")
        await self._drain_pending_locked()

    # Complete a task.
    async def complete_task(self, task_id: str, error: str = "") -> None:
        async with self._nodes_lock:
            async with self._tasks_lock:
                task = self.tasks.get(task_id)
                if not task:
                    return
                task.status = TaskStatus.COMPLETED if not error else TaskStatus.FAILED
                task.completed_at = time.time()
                task.error = error

                for nid in task.assigned_nodes:
                    node = self.nodes.get(nid)
                    if node:
                        node.active_tasks = max(0, node.active_tasks - 1)
        # P1-H: task completion frees quota/nodes → drain the pending queue (highest priority first).
        await self._drain_pending_locked()

    # Issue #63: task ID prefix in active-active mode (includes owner_master node_id) ensuring cross-master uniqueness.
    # standby/single Master returns empty string (no prefix).
    def aa_task_prefix(self) -> str:
        return self._ha_node_id if self._ha_mode == "active-active" else ""

    # Issue #63: this machine's owner_master in active-active mode; otherwise empty string.
    def aa_owner(self) -> str:
        return self._ha_node_id if self._ha_mode == "active-active" else ""

    # Issue #79 register a test batch (holds _tasks_lock). Same batch_id overwrites.
    def register_test_batch(self, batch: TestBatch) -> None:
        self._test_batches[batch.batch_id] = batch

    # Issue #79 get a test batch (no lock; caller locks as needed).
    def get_test_batch(self, batch_id: str) -> TestBatch | None:
        return self._test_batches.get(batch_id)

    # Assign a task to nodes - idempotent: already-RUNNING tasks return True immediately.
    #
    # M4-02: lightweight tasks/≤0.5B models forced local.
    # M4-03: large models (≥13B) use VRAM-first strategy.
    # HA: standby (election configured and not leader) refuses dispatch; only the leader schedules.
    # M4-03: large models (>=13B) use VRAM-first strategy.
    # HA: standby (election configured and not leader) refuses dispatch; only the leader schedules.
    #
    async def assign_task(self, task: ClusterTask) -> bool:
        # HA standby guard: election configured and this node is not leader → refuse dispatch
        if self._election is not None and not self._is_leader:
            logger.warning(f"standby 模式拒绝派发任务: {task.task_id} (非 leader)")
            return False
        # Issue #63 active-active owner-skip: mirrored tasks not owned by this master are not dispatched (owner
        # schedules only).
        # owner_master=="" (standby/single Master) unaffected; in active-active only own tasks are dispatched.
        # owner_master=="" (standby/single Master) unaffected; in active-active only own tasks are dispatched.
        if self._ha_mode == "active-active" and task.owner_master and task.owner_master != self._ha_node_id:
            logger.debug(f"#63 跳过镜像任务派发: {task.task_id} (owner={task.owner_master})")
            return False
        # P1-17: election vacancy (this node not leader and leader unknown) → refuse dispatch, avoiding mis-dispatch
        # during the split-brain window.
        # Note: with _is_leader=True this node considers itself leader and bypasses this guard (leader self-dispatch not
        # blocked).
        # Note: with _is_leader=True this node considers itself leader and bypasses this guard (leader self-dispatch not
        # blocked).
        if self._election is not None and not self._is_leader and not self._election.leader_known:
            logger.warning(f"选举过渡中拒绝派发任务: {task.task_id} (leader 未定)")
            return False
        # P1-11: inside the lock only snapshot; persist (fsync) moved outside the lock (audit §4.2).
        _snapshot: list[dict[str, Any]] | None = None
        async with self._tasks_lock:
            existing = self.tasks.get(task.task_id)
            if existing and existing.status == TaskStatus.RUNNING:
                logger.debug(f"任务已分配，跳过: {task.task_id}")
                return True
            # P1-H tenant quota: tenant's RUNNING tasks at cap → enqueue into the priority queue (not 503).
            # 0 = unlimited. Issue #74: per-tenant override first (_tenant_limit_for), else global.
            # 0 = unlimited. #74: per-tenant override first (_tenant_limit_for), else global.
            limit = self._tenant_limit_for(task.user)
            if limit > 0:
                running = self._running_count_for_user(task.user)
                if running >= limit:
                    if task.task_id in {t.task_id for t in self._pending_queue}:
                        logger.debug(f"P1-H 任务已在队列, 跳过重复入队: {task.task_id}")
                        return True
                    # P1-19: queue full → return False (submit 503); enqueue success returns True.
                    enqueued = self._enqueue_pending(task)
                    return bool(enqueued)

        required_mem = self._estimate_memory(task)

        # M4-02 local-force gating: lightweight tasks forced local
        if self._is_local_force(task, required_mem):
            preferred = task.preferred_node_id
            if preferred and preferred in self.nodes:
                # nodes reads also take the nodes lock, isolating from register_node writes (R6/H2)
                async with self._nodes_lock:
                    node = self.nodes.get(preferred)
                    available_ok = bool(
                        node and node.status == NodeStatus.ONLINE and node.available_memory_gb >= required_mem
                    )
                if available_ok:
                    async with self._nodes_lock:
                        async with self._tasks_lock:
                            # TOCTOU re-confirm: concurrent assign_task may have assigned this task or exhausted
                            # capacity
                            existing = self.tasks.get(task.task_id)
                            if existing and existing.status == TaskStatus.RUNNING:
                                logger.debug(f"M4-02 本地强制: 任务已被并发分配: {task.task_id}")
                                return True
                            node = self.nodes.get(preferred)
                            if not node or node.status != NodeStatus.ONLINE or node.active_tasks >= node.max_tasks:
                                logger.info("M4-02 本地强制: 首选节点并发抢占后不可用，退回普通调度")
                            else:
                                task.assigned_nodes = [preferred]
                                task.status = TaskStatus.RUNNING
                                task.started_at = time.time()
                                self.tasks[task.task_id] = task
                                node.active_tasks += 1
                                logger.info(f"M4-02 本地强制: {task.name} → {preferred} (轻量级任务)")
                                self._emit_task_event(task, "running")
                                self._trigger_dispatch(task)
                                return True
            logger.info(f"M4-02 本地强制: {task.name} 首选节点不可用，退回普通调度")

        # M4-03 VRAM-first: switch routing strategy for large models
        original_strategy = self.load_router.strategy
        if self._is_vram_first(task):
            self.load_router.set_strategy(RoutingStrategy.VRAM_FIRST)
            logger.debug(f"M4-03 VRAM优先策略: {task.name} (model={task.model_name})")

        # #65: pipeline shard role filter (config parallel.pipeline_shard_roles, default ["heavy"])
        _shard_roles = None
        if task.mode == ParallelMode.PIPELINE and self._cluster_config is not None:
            _shard_roles = self._cluster_config.get("parallel.pipeline_shard_roles", ["heavy"]) or ["heavy"]
        # #171 round 2: single-use semantics — the retry exclusion applies to exactly ONE selection
        # attempt. Capture it, then clear it right after select_nodes returns whatever the outcome:
        # a zero-candidate requeue (both agents down at the failed attempt, both recovered since)
        # used to re-apply the stale exclusion on every drain, leaving the task PENDING forever with
        # all nodes online.
        _retry_exclude = list(task.retry_exclude_nodes)
        task.retry_exclude_nodes = []
        try:
            nodes = await self.select_nodes(
                task.mode,
                required_memory_gb=required_mem,
                count=len(task.model_shards) or 1,
                required_capability=task.required_capability,
                preferred_node_id=task.preferred_node_id,
                exclude_nodes=[*task.exclude_nodes, *_retry_exclude],
                task_tier=task.tier,
                shard_roles=_shard_roles,
                pinned_node_id=task.pinned_node_id,
            )
        finally:
            if self._is_vram_first(task) and self.load_router.strategy != original_strategy:
                self.load_router.set_strategy(original_strategy)

        if len(nodes) < (len(task.model_shards) or 1):
            # P1-H: not enough nodes no longer 503 directly -> enqueue into the priority queue, drained when nodes free
            # up.
            # #144: zero candidates = the role/capability/exclude/draining filters eliminated every node — the task
            # would sit PENDING forever with no diagnostics. Surface the filter summary on task.error
            # (GET /api/tasks/{id} exposes it) so operators see why nothing is scheduled.
            if not nodes:
                diag = (
                    f"无满足过滤条件的节点 (在线 {len(self.nodes)}, 需要 {len(task.model_shards) or 1}, "
                    f"mode={task.mode.value}, tier={task.tier}, "
                    f"capability={task.required_capability!r}, exclude={task.exclude_nodes}, "
                    f"retry_exclude={_retry_exclude} (已消费, 下轮不再排除), "
                    f"pinned={task.pinned_node_id!r}) — 已入队等待, 节点上线且满足过滤条件后自动派发"
                )
                task.error = diag
                logger.warning(f"#144 {task.task_id}: {diag}")
            logger.warning(f"可用节点不足: 需要 {len(task.model_shards) or 1}, 可用 {len(nodes)} → 入队等待")
            async with self._tasks_lock:
                if task.task_id in {t.task_id for t in self._pending_queue}:
                    return True
                # P1-19: queue full -> return False (submit 503).
                return bool(self._enqueue_pending(task))

        async with self._nodes_lock:
            async with self._tasks_lock:
                # TOCTOU re-confirm: concurrent assign_task may have assigned this task (double-counting active_tasks)
                existing = self.tasks.get(task.task_id)
                if existing and existing.status == TaskStatus.RUNNING:
                    logger.debug(f"任务已被并发分配，跳过重复计 active_tasks: {task.task_id}")
                    return True
                # Re-confirm selected nodes are still online and not full (select_nodes ran outside the lock)
                confirmed = []
                for n in nodes:
                    node = self.nodes.get(n.node_id)
                    if node and node.status == NodeStatus.ONLINE and node.active_tasks < node.max_tasks:
                        confirmed.append(node)
                need = len(task.model_shards) or 1
                # TOCTOU re-pick: preferred node concurrently grabbed to full -> re-pick other free nodes under lock,
                # not direct 503.
                if len(confirmed) < need:
                    shortfall = need - len(confirmed)
                    # #84: hard-pinned tasks do not re-pick other nodes concurrently (sandbox semantics = run only on
                    # the pinned node),
                    # shortage goes to the enqueue-wait path below (drained by _persist_loop once the pinned node frees
                    # up).
                    if task.pinned_node_id:
                        logger.info(
                            f"#84 pinned 任务并发抢占不足: {task.task_id} pinned={task.pinned_node_id} → 入队等待"
                        )
                        return bool(self._enqueue_pending(task))
                    excluded = {n.node_id for n in confirmed}
                    # #31: re-pick also honors the retry node blacklist, no fallback to failed nodes
                    excluded.update(task.exclude_nodes)
                    excluded.update(_retry_exclude)
                    extra = self._select_free_nodes_locked(
                        mode=task.mode,
                        required_memory_gb=required_mem,
                        required_capability=task.required_capability,
                        exclude_ids=excluded,
                        count=shortfall,
                    )
                    if extra:
                        logger.info(
                            f"并发抢占补选: 原选 {len(confirmed)}/{need}, "
                            f"补选 {len(extra)} 节点 {[x.hostname for x in extra]}"
                        )
                        confirmed.extend(extra)
                if len(confirmed) < need:
                    # P1-H: still short after concurrent grabbing -> enqueue into the priority queue (under lock,
                    # _enqueue_pending needs no lock).
                    logger.warning(f"并发抢占后可用节点不足: 需要 {need}, 确认 {len(confirmed)} → 入队等待")
                    # P1-19: queue full -> return False (submit 503).
                    return bool(self._enqueue_pending(task))
                task.assigned_nodes = [n.node_id for n in confirmed]
                task.status = TaskStatus.RUNNING
                task.started_at = time.time()
                self.tasks[task.task_id] = task
                # P1-11: inside the lock only snapshot; persisting (fsync) moved outside the lock (audit §4.2).
                _snapshot = self._persist_tasks_locked()

                for node in confirmed:
                    node.active_tasks += 1
                self._emit_task_event(task, "running")

        # P1-11: persist after _nodes_lock/_tasks_lock are released. P0-4: fsync blocks the event loop, moved to
        # to_thread.
        # Dispatch hot-path throttle - if < _PERSIST_THROTTLE_S since the last immediate write, set the dirty flag and
        # defer to _persist_loop,
        # lowering O(N) full-snapshot frequency (prevents O(N²) at high dispatch rates). RUNNING->PENDING recovery is
        # backstopped by P1-1.
        if time.time() - self._last_persist_ts >= self._PERSIST_THROTTLE_S:
            await asyncio.to_thread(self._write_task_store, _snapshot)
        else:
            self._persist_dirty = True
        logger.info(f"任务分配: {task.name} → {[n.hostname for n in nodes]}")
        self._trigger_dispatch(task)
        return True

    def _enqueue_retry(self, task: ClusterTask) -> None:
        retry_count = getattr(task, "_retry_count", 0)
        if retry_count >= self._max_retry_attempts:
            task.status = TaskStatus.FAILED
            task.error = f"重试次数超限 ({self._max_retry_attempts})"
            logger.error(f"任务重试放弃: {task.name} ({task.task_id})")
            self._emit_task_event(task, "failed", error=task.error)
            return
        # #171: bounded retry avoidance — exclude only the nodes that failed the LAST attempt
        # (replaced, never accumulated). Blanket-merging all assigned_nodes into exclude_nodes
        # starved multi-node tasks: a 2-shard pipeline with one transient 429 kept zero candidates
        # forever (PENDING + H3-restored with the stale exclude). User/operator excludes stay in
        # exclude_nodes untouched; #84: hard-pinned tasks never exclude the pinned node.
        if task._last_failed_nodes is not None:
            failed = list(dict.fromkeys(task._last_failed_nodes))
        else:
            # No per-attempt info (e.g. timeout path): fall back to the dispatched node set.
            failed = list(dict.fromkeys(task.assigned_nodes))
        task._last_failed_nodes = None
        task.retry_exclude_nodes = [nid for nid in failed if nid != task.pinned_node_id]
        task._retry_count = retry_count + 1
        task.status = TaskStatus.PENDING
        task.assigned_nodes = []
        # P1-21 (audit §5.4): exponential-backoff next_retry_at - retry_loop skips tasks not yet due, avoiding infinite
        # immediate re-dispatch.
        # Base 30s, cap 600s, deterministic no jitter (Rule 5). retry_count already +1; backoff computed from the
        # current retry count.
        backoff = min(
            self._RETRY_BACKOFF_BASE_S * (2 ** max(0, task._retry_count - 1)),
            self._RETRY_BACKOFF_MAX_S,
        )
        task.next_retry_at = time.time() + backoff
        self._pending_retry.append(task)
        logger.info(
            f"任务入重试队列: {task.name} ({task.task_id}), 第 {task._retry_count} 次重试, "
            f"退避 {backoff:.0f}s, retry_exclude={task.retry_exclude_nodes}, exclude={task.exclude_nodes}"
        )
        self._emit_task_event(task, "retry")

    # ── P1 Master->Agent Task Dispatch ──

    # Trigger background dispatch - called after assign_task marks RUNNING, fire-and-forget.
    #
    # Old implementation: assign_task only marked RUNNING and filled assigned_nodes, sent no HTTP ->
    # the agent never executed submitted tasks (broken consumer chain). This adds real dispatch.
    # Idempotent: skips if the same task_id is already dispatching.
    #
    def _trigger_dispatch(self, task: ClusterTask) -> None:
        if not task.assigned_nodes:
            logger.warning(f"派发跳过: 任务 {task.task_id} 无 assigned_nodes")
            return
        if task.task_id in self._dispatch_tasks and not self._dispatch_tasks[task.task_id].done():
            logger.debug(f"派发跳过: 任务 {task.task_id} 已在派发中")
            return
        handle = asyncio.create_task(self._dispatch_task(task), name=f"dispatch_{task.task_id}")
        self._dispatch_tasks[task.task_id] = handle
        handle.add_done_callback(lambda h: self._dispatch_tasks.pop(task.task_id, None))

    # Lazily load the cluster token - same source as agent BearerAuthMiddleware.
    def _get_dispatch_token(self) -> str:
        if self._dispatch_token is None:
            self._dispatch_token = load_or_create_token()
        return self._dispatch_token

    async def _get_dispatch_http(self) -> httpx.AsyncClient:
        if self._dispatch_http is None or self._dispatch_http.is_closed:
            # P1-13: explicit httpx.Limits - read config network.http_limits (default 100/20).
            # 0 = unlimited; None (no config) falls back to httpx defaults. Prevents default-pool exhaustion at high
            # dispatch concurrency.
            max_conn = 100
            max_keepalive = 20
            if self._cluster_config is not None:
                max_conn = int(self._cluster_config.get("network.http_limits.max_connections", 100) or 100)
                max_keepalive = int(self._cluster_config.get("network.http_limits.max_keepalive_connections", 20) or 20)
            limits = httpx.Limits(
                max_connections=max_conn if max_conn > 0 else None,
                max_keepalive_connections=max_keepalive if max_keepalive > 0 else None,
            )
            logger.info(f"P1-13 派发 HTTP 连接池: max_connections={max_conn} max_keepalive={max_keepalive}")
            self._dispatch_http = httpx.AsyncClient(
                trust_env=False, timeout=300.0, limits=limits, **mtls_client_kwargs()
            )
        return self._dispatch_http

    def _is_http_pii_scrub_enabled(self) -> bool:
        # P1-3 (audit §3.7): HTTP dispatch/chat/warm_cache path PII scrub switch - read config, default off (LAN
        # plaintext).
        if self._cluster_config is None:
            return False
        return bool(self._cluster_config.get("security.http_pii_scrub", False))

    def _get_pii_scrubber(self) -> DataScrubber:
        # P1-3: lazily load the shared DataScrubber instance (chat proxy/warm_cache reuse the same scrubber).
        if self._pii_scrubber is None:
            self._pii_scrubber = DataScrubber()
        return self._pii_scrubber

    def _scrub_payload_text_fields(self, payload: dict[str, Any]) -> dict[str, Any]:
        # P1-3: when enabled, PII-scrub the dispatch payload's prompt/messages (DataScrubber).
        # Default off - trusted LAN keeps plaintext; enable + mTLS across untrusted network segments. Scrubs only
        # plaintext inference fields, not task_id/structure.
        if not self._is_http_pii_scrub_enabled():
            return payload
        if self._pii_scrubber is None:
            self._pii_scrubber = DataScrubber()
        scrubbed, hits = self._pii_scrubber.scrub_value(payload.get("prompt", ""))
        if hits:
            payload["prompt"] = scrubbed
            logger.info(f"P1-3 dispatch prompt 脱敏命中: {hits}")
        messages = payload.get("messages")
        if messages:
            scrubbed_msgs, mhits = self._pii_scrubber.scrub_value(messages)
            if mhits:
                payload["messages"] = scrubbed_msgs
                logger.info(f"P1-3 dispatch messages 脱敏命中: {mhits}")
        return payload

    # Dispatch to assigned_nodes - DATA concurrent per node / PIPELINE sequential chain.
    #
    # PIPELINE hooks upstream fusion-mlx /distributed/* (#621) real layer sharding: each node runs a
    # segment of layer forward; hidden_states (b64.npy) passed sequentially via the scheduler chain;
    # the last node's output = final hidden_states (lm_head/decode beyond the upstream first version,
    #
    async def _dispatch_task(self, task: ClusterTask) -> None:
        node_ids = list(task.assigned_nodes)
        nodes_snap = await self._snapshot_nodes(node_ids)
        token = self._get_dispatch_token()
        try:
            if task.mode == ParallelMode.PIPELINE:
                await self._dispatch_pipeline(task, node_ids, nodes_snap, token)
            else:
                await self._dispatch_data(task, node_ids, nodes_snap, token)
        except Exception as e:
            logger.error(f"派发异常: {task.name} ({task.task_id}): {e}")
            # C8: dispatch-level exception (missing node/SSRF/HTTP framework error) = transient transport failure,
            # retryable.
            await self._finalize_task(task, success=False, error=f"派发异常: {e}", retryable=True)

    # DATA parallelism - each assigned_node POSTs /api/execute concurrently; one failure records error without blocking
    # the rest.
    #
    # C8/C9: distinguish two failure classes -
    # - transport-level (Exception: TCP reset/5xx/timeout/SSRF) -> report_fault + transient retryable;
    # - agent internal logic error (200+ok+result contains error) -> report_fault + non-retryable
    #   (retrying the same node same task very likely reproduces).
    #
    async def _dispatch_data(
        self, task: ClusterTask, node_ids: list[str], nodes_snap: dict[str, NodeInfo], token: str
    ) -> None:
        client = await self._get_dispatch_http()
        coros = [self._dispatch_to_node(client, task, nid, nodes_snap, token) for nid in node_ids]
        results = await asyncio.gather(*coros, return_exceptions=True)
        outputs = []
        errors = []
        transient_fail = False
        logic_fail = False
        # #171: per-attempt failed-node set — only transport-level exceptions count as node failures
        # for the bounded retry exclude; rate_limited/overload nodes are healthy (transient backoff,
        # node stays eligible) and cancelled is not a fault at all.
        failed_nids: list[str] = []
        for nid, r in zip(node_ids, results):
            if isinstance(r, Exception):
                # Transport-level failure - _dispatch_to_node already report_fault'ed (before raise); here only
                # aggregate
                errors.append(f"{nid}: {type(r).__name__}: {r}")
                transient_fail = True
                failed_nids.append(nid)
            elif isinstance(r, dict) and r.get("rate_limited"):
                # GAP-6: fusion-mlx 429 rate limiting (client backoff budget exhausted) = transient failure, retryable;
                # not into logic_fail (no banning healthy nodes), no circuit-breaker fault accumulation.
                errors.append(f"{nid}: 限流 (rate_limited): {r.get('error', '')}")
                transient_fail = True
                self._rate_limited_total += 1  # P1-24: rate-limited dispatch counter exposed via Prometheus
                logger.info(f"节点 {nid} 限流瞬时失败 (可重试, 不计熔断): {r.get('error', '')[:120]}")
            elif isinstance(r, dict) and r.get("overload"):
                # P1-18: node tasks full (local max_tasks gate) = transient failure, retryable to other nodes;
                # not into logic_fail (no banning healthy nodes), no circuit-breaker fault accumulation.
                errors.append(f"{nid}: 节点任务已满 (overload): {r.get('error', '')}")
                transient_fail = True
                logger.info(f"节点 {nid} 任务已满瞬时失败 (可重试, 不计熔断): {r.get('error', '')[:120]}")
            elif isinstance(r, dict) and (r.get("dedup_blocked") or r.get("sandbox_blocked")):
                # P0-2: dedup/sandbox block = master's own re-dispatch or config problem, not a node fault;
                # no report_fault (no mis-banning healthy nodes), not into logic_fail/transient_fail (no retry back to
                # the same node).
                reason = "去重阻塞" if r.get("dedup_blocked") else "沙箱阻塞"
                errors.append(f"{nid}: {reason}: {r.get('error', '')}")
                logger.info(f"节点 {nid} {reason} ({task.task_id}), 不计熔断不重试: {r.get('error', '')[:120]}")
            elif isinstance(r, dict) and r.get("fencing_rejected"):
                # #72: agent rejects stale master dispatch (incoming fencing_token < agent last).
                # A resurrected old master (partition-heal) dispatch rejected by the agent = logic failure,
                # non-retryable
                # (retrying with the same stale token is rejected again); no report_fault (node healthy, only master
                # stale).
                errors.append(f"{nid}: 过期 master 派发被拒 (fencing_rejected): {r.get('error', '')}")
                logic_fail = True
                logger.warning(
                    f"#72 过期 master 派发被节点 {nid} 拒 (fencing_rejected, 不重试): {r.get('error', '')[:120]}"
                )
            elif isinstance(r, dict) and r.get("cancelled"):
                # #168: user-initiated cancel — the agent's in-flight task ends with
                # {"error": "cancelled", "cancelled": True}. Not a node fault: no report_fault,
                # no logic_fail, no transient retry (the task is cancelled master-side;
                # _finalize_task skips non-RUNNING tasks so CANCELLED is preserved).
                errors.append(f"{nid}: 已取消 (cancelled)")
                logger.info(f"节点 {nid} 任务被用户取消 ({task.task_id}), 不计熔断: {r.get('error', '')[:120]}")
            elif isinstance(r, dict) and "error" in r:
                # C9: agent internal error (OOM/bad model) returns 200+ok+error - visible to the circuit breaker
                errors.append(f"{nid}: {r['error']}")
                logic_fail = True
                await self.report_fault(nid, fault_type="agent_internal_error", message=str(r["error"])[:200])
            elif isinstance(r, dict):
                outputs.append(r)
            else:
                errors.append(f"{nid}: 空响应")
                transient_fail = True
        # P3-29 (audit §5.9): partial-success semantics -
        #   all success -> COMPLETED; all failure -> FAILED (transient failures go through _enqueue_retry);
        #   mixed -> PARTIAL (terminal, no retry, outputs kept for the client to fetch partial results).
        all_success = bool(outputs) and not errors
        partial_success = bool(outputs) and bool(errors)
        # P2-10 (audit §5.9): PARTIAL completion re-dispatch - merge last run's succeeded-node outputs (not overwrite).
        # _task_from_dict stores _partial_prev_outputs on PARTIAL recovery; this re-dispatch runs only unfinished nodes
        # (succeeded nodes in exclude_nodes, select_nodes skips them), so this run's outputs are all new and must merge
        # with the old.
        prev_outputs = getattr(task, "_partial_prev_outputs", None) or []
        if prev_outputs:
            merged = list(prev_outputs) + list(outputs)
            outputs = merged
        if all_success:
            await self._finalize_task(
                task,
                success=True,
                error="",
                result={"outputs": outputs, "errors": errors, "node_count": len(node_ids)},
            )
            # P2-10: completion succeeded -> clear _partial_prev_outputs (done, no more merging).
            if hasattr(task, "_partial_prev_outputs"):
                task._partial_prev_outputs = None
        elif partial_success:
            logger.warning(
                f"DATA 并行部分成功: {task.name} ({task.task_id}) "
                f"成功 {len(outputs)}/{len(node_ids)} 节点, 失败 {len(errors)} 节点"
            )
            await self._finalize_task(
                task,
                success=False,
                partial=True,
                error="; ".join(errors),
                result={"outputs": outputs, "errors": errors, "node_count": len(node_ids)},
            )
            # P2-10: completion still PARTIAL (new failures this run) -> clear _partial_prev_outputs to prevent
            # duplicate merging next time.
            if hasattr(task, "_partial_prev_outputs"):
                task._partial_prev_outputs = outputs
        else:
            # All failed: only transport-level failures -> retryable; any agent logic error -> no retry (C9 already
            # report_fault'ed, breaker will ban)
            retryable = transient_fail and not logic_fail
            await self._finalize_task(
                task,
                success=False,
                error="; ".join(errors),
                result={"outputs": outputs, "errors": errors, "node_count": len(node_ids)},
                retryable=retryable,
                failed_nodes=failed_nids,
            )

    # PIPELINE real layer-sharding chain - hooks upstream fusion-mlx /distributed/* (#621).
    #
    # task.model_shards segments carry layer_range + shard_index; node order matches assigned_nodes.
    # First segment (shard_index=0) carries input_ids (embed+layers); later segments carry the previous segment's output
    # hidden_states (b64.npy, layers only). Last segment's output = final hidden_states (lm_head/decode beyond
    # the upstream first version, docs/distributed-pipeline.md line 151 - the scheduler only does the layer-forward
    # chain, no token generation).
    # Each node is dispatched task_type=pipeline_step; pipeline fields passed through via _dispatch_to_node.
    #
    # P2-11 (audit §6.7): PIPELINE segment-level checkpoints (env FUSION_PIPELINE_CHECKPOINT=1).
    # Each segment's hidden_states stored in task.params["_pipeline_ckpt"]; on segment failure retryable=True enters
    # retry,
    # re-dispatch resumes from the last completed segment (not from the first), avoiding re-running succeeded segments
    # (large-model layer forward is expensive).
    # Semantics unchanged: any segment failure still fails the whole task (hidden_states chain is a hard dependency);
    # only lowers retry cost.
    #
    async def _dispatch_pipeline(
        self, task: ClusterTask, node_ids: list[str], nodes_snap: dict[str, NodeInfo], token: str
    ) -> None:
        client = await self._get_dispatch_http()
        model_id = task.params.get("model_id", task.model_name)
        input_ids = task.params.get("input_ids")
        hidden_states = None  # first segment None -> upstream embed+layers
        steps = []
        # P2-11: checkpoint resume - ckpt stores last completed step idx + that step's output hidden_states.
        # On re-dispatch (retry/crash recovery) resume from ckpt.step+1, skipping succeeded segments. Env off -> no
        # ckpt, start from scratch.
        ckpt_enabled = os.environ.get("FUSION_PIPELINE_CHECKPOINT", "0") == "1"
        ckpt = task.params.get("_pipeline_ckpt") if ckpt_enabled else None
        start_idx = 0
        if isinstance(ckpt, dict) and "step" in ckpt and "hidden_states" in ckpt:
            start_idx = int(ckpt.get("step", -1)) + 1
            hidden_states = ckpt.get("hidden_states")
            # Restore succeeded segments' steps metadata (for last-segment shape/dtype + complete result.steps).
            prev_steps = ckpt.get("steps", [])
            if isinstance(prev_steps, list):
                steps = list(prev_steps)
            logger.info(f"P2-11 PIPELINE 检点续跑: {task.task_id} 从段 {start_idx} 续 (ckpt 含 {start_idx} 段已完成)")
        for idx, nid in enumerate(node_ids):
            if idx < start_idx:
                # Checkpoint resume skips succeeded segments (assigned_nodes order aligns with model_shards)
                continue
            shard = task.model_shards[idx] if idx < len(task.model_shards) else {}
            layer_range = shard.get("layer_range", [])
            shard_index = int(shard.get("shard_index", idx))
            step_params = {
                "model_id": model_id,
                "shard_index": shard_index,
                "layer_range": layer_range,
                "hidden_states": hidden_states,
                "input_ids": input_ids if idx == 0 else None,
            }
            r = await self._dispatch_to_node(client, task, nid, nodes_snap, token, pipeline_step_params=step_params)
            if isinstance(r, Exception):
                await self._finalize_task(
                    task,
                    success=False,
                    error=f"流水线步骤 {nid} 失败: {r}",
                    retryable=True,
                    # #171: pipeline re-dispatch needs the FULL node set — excluding any node of a
                    # minimal cluster makes the task permanently undeliverable. A down node is
                    # already skipped by select_nodes (offline / stale heartbeat).
                    failed_nodes=[],
                )
                return
            if isinstance(r, dict) and r.get("rate_limited"):
                # GAP-6: pipeline segment rate limiting = transient retryable, no node ban.
                self._rate_limited_total += 1  # P1-24: rate-limited dispatch counter exposed via Prometheus
                await self._finalize_task(
                    task,
                    success=False,
                    error=f"流水线步骤 {nid} 限流: {r.get('error', '')}",
                    retryable=True,
                    failed_nodes=[],  # #171: 429 node is healthy — pipeline retry keeps the full node set
                )
                return
            if isinstance(r, dict) and r.get("overload"):
                # P1-18: pipeline segment node tasks full = transient retryable, no node ban.
                await self._finalize_task(
                    task,
                    success=False,
                    error=f"流水线步骤 {nid} 节点任务已满: {r.get('error', '')}",
                    retryable=True,
                    failed_nodes=[],  # #171: full node set on retry
                )
                return
            if isinstance(r, dict) and (r.get("dedup_blocked") or r.get("sandbox_blocked")):
                # P0-2: pipeline segment dedup/sandbox block = not a node fault; no report_fault, no retry (retrying the
                # same segment same task very likely reproduces the dedup block).
                reason = "去重阻塞" if r.get("dedup_blocked") else "沙箱阻塞"
                await self._finalize_task(task, success=False, error=f"流水线步骤 {nid} {reason}: {r.get('error', '')}")
                return
            if isinstance(r, dict) and r.get("fencing_rejected"):
                # #72: pipeline segment rejected by agent for stale master dispatch = non-retryable FAILED (retrying
                # with the same stale token is rejected again).
                await self._finalize_task(
                    task,
                    success=False,
                    error=f"流水线步骤 {nid}: 过期 master 派发被拒 (fencing_rejected): {r.get('error', '')}",
                )
                _err = r.get("error", "")[:120]
                logger.warning(f"#72 流水线步骤 {nid} fencing_rejected (过期 master, 不重试): {_err}")
                return
            if isinstance(r, dict) and r.get("upstream_missing"):
                # #65: upstream /distributed/* not implemented (fusion-mlx#621) -> non-retryable FAILED with an explicit
                # error.
                await self._finalize_task(
                    task,
                    success=False,
                    error=f"流水线步骤 {nid}: 上游 /distributed/* 未实现 (fusion-mlx#621)",
                )
                return
            if isinstance(r, dict) and r.get("cancelled"):
                # #168: user cancel during a pipeline segment — not a node fault, no report_fault.
                # Finalize non-retryably (skips when the task is already CANCELLED master-side).
                await self._finalize_task(task, success=False, error=f"流水线步骤 {nid} 已取消 (cancelled)")
                logger.info(f"流水线步骤 {nid} 被用户取消 ({task.task_id}), 不计熔断")
                return
            if isinstance(r, dict) and "error" in r:
                await self._finalize_task(task, success=False, error=f"流水线步骤 {nid}: {r['error']}")
                return
            if not isinstance(r, dict) or "hidden_states" not in r:
                await self._finalize_task(task, success=False, error=f"流水线步骤 {nid} 未返回 hidden_states")
                return
            hidden_states = r["hidden_states"]
            steps.append(
                {
                    "node_id": nid,
                    "shard_id": r.get("shard_id", ""),
                    "shape": r.get("shape"),
                    "dtype": r.get("dtype"),
                }
            )
            logger.info(f"P3 流水线段 {idx} ({nid}) 完成: shape={r.get('shape')} dtype={r.get('dtype')}")
            # P2-11: checkpoint on each segment completion (env on) - on segment failure re-dispatch can resume from
            # here, not re-run succeeded segments.
            # Checkpoint stores last completed segment idx + output hidden_states + steps metadata, reusing the
            # task.params persistence path.
            if ckpt_enabled:
                task.params["_pipeline_ckpt"] = {
                    "step": idx,
                    "hidden_states": hidden_states,
                    "steps": steps,
                }
        # P2-11: all success -> clear checkpoint (done, no resume needed).
        if ckpt_enabled:
            task.params.pop("_pipeline_ckpt", None)
        await self._finalize_task(
            task,
            success=True,
            error="",
            result={
                "hidden_states": hidden_states,
                "shape": steps[-1].get("shape") if steps else None,
                "dtype": steps[-1].get("dtype") if steps else None,
                "steps": steps,
                "node_count": len(node_ids),
            },
        )

    # POST /api/execute to a single agent. Returns the agent result dict or raises.
    #
    # Non-empty pipeline_step_params -> task_type=pipeline_step, extra passes pipeline fields through
    # (model_id/layer_range/hidden_states/input_ids/...). Otherwise dispatches via task.task_type normally.
    #
    async def _dispatch_to_node(
        self,
        client: httpx.AsyncClient,
        task: ClusterTask,
        node_id: str,
        nodes_snap: dict[str, NodeInfo],
        token: str,
        pipeline_step_params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        node = nodes_snap.get(node_id)
        if not node:
            raise RuntimeError(f"节点 {node_id} 不存在或已离线")
        # S1 breaker: dispatch failure (SSRF reject / HTTP non-200 / agent non-ok) accumulates reported faults;
        # reaching _FAULT_THRESHOLD (3) within the window auto-bans, select_nodes skips banned nodes.
        try:
            # SSRF guard: agent ip goes through is_safe_peer_host (consistent with master_server/agent)
            if not is_safe_peer_host(node.ip_address):
                raise RuntimeError(f"节点 {node_id} ip {node.ip_address} 非安全对端, 拒绝派发")
            params = dict(task.params)
            if pipeline_step_params is not None:
                # P3 real-tensor PIPELINE - goes through the /distributed/* layer-forward chain
                task_type = "pipeline_step"
                extra = {k: v for k, v in pipeline_step_params.items() if v is not None}
                # P1-14 (audit §5.3): pass the real dispatch id for agent dedup - pipeline gets one id per segment
                # (same task across nodes with different segments does not conflict; re-dispatching the same segment
                # with the same id triggers agent duplicate rejection).
                shard_index = int(extra.get("shard_index", 0))
                dispatch_id = f"{task.task_id}-step{shard_index}"
                payload = {
                    "task_id": dispatch_id,
                    "task_type": task_type,
                    "model_name": task.model_name,
                    "extra": extra,
                }
            else:
                # Regular inference/Embedding dispatch
                # P1-14 (audit §5.3): pass the real task_id for the agent to reject duplicate dispatch of the same
                # task_id.
                if task.task_type == "test":
                    # #79 test task dispatch: command/cwd/env/timeout passed through in extra (read by agent
                    # _execute_test)
                    payload = {
                        "task_id": task.task_id,
                        "task_type": "test",
                        "model_name": task.model_name,
                        "extra": {k: v for k, v in params.items() if k in ("command", "cwd", "env", "timeout")},
                    }
                else:
                    payload = {
                        "task_id": task.task_id,
                        "task_type": task.task_type,
                        "model_name": task.model_name,
                        "prompt": params.get("prompt", ""),
                        "messages": params.get("messages", []),
                        "max_tokens": params.get("max_tokens", 2048),
                        "temperature": params.get("temperature", 0.7),
                        "extra": {k: v for k, v in params.items() if k in ("top_p", "top_k", "repeat_penalty", "seed")},
                    }
                    # P1-3 (audit §3.7): HTTP dispatch path optional PII scrub (config security.http_pii_scrub, default
                    # off).
                    payload = self._scrub_payload_text_fields(payload)
            # #72: inject fencing token + leader id; agent rejects stale master dispatch (stale-after-partition) based
            # on them.
            payload["fencing_token"] = self._fencing_token
            payload["leader_id"] = self._ha_node_id or "master"
            url = build_safe_url(mtls_scheme(), node.ip_address, node.port, "/api/execute")
            headers = {
                "Authorization": f"Bearer {token}",
                "X-Node-Id": "master",
                "X-Node-Role": "master",
                "X-Fencing-Token": str(self._fencing_token),
                "X-Leader-Id": self._ha_node_id or "master",
            }
            # P1-13 (audit §5.4): per-request HTTP timeout follows task.timeout_seconds, no longer the client default
            # fixed 300s.
            # Set to task timeout + buffer so the task-level timeout (_check_task_timeouts -> TIMEOUT+retry) fires
            # before the HTTP dead-proxy backstop;
            # >300s tasks are no longer cut off early by HTTP and misjudged FAILED without retry. Floor 30s against tiny
            # timeouts.
            http_timeout = max(30.0, float(task.timeout_seconds) + 30.0)
            resp = await client.post(url, json=payload, headers=headers, timeout=http_timeout)
            if resp.status_code != 200:
                # P1-23 (audit §5.4): agent_server's own 429 rate limiting = transient failure (healthy node throttled
                # at peak),
                # same class as GAP-6 (fusion-mlx internal 429) - no report_fault (no banning healthy nodes),
                # return a rate_limited dict for the existing _dispatch_data/_dispatch_pipeline rate-limited branch to
                # handle (retryable).
                if resp.status_code == 429:
                    retry_after = resp.headers.get("Retry-After", "")
                    logger.info(f"节点 {node_id} agent 限流 429 (可重试, 不计熔断): {resp.text[:120]}")
                    return {
                        "rate_limited": True,
                        "error": f"agent {node_id} 限流 429: {resp.text[:200]}",
                        "retry_after": retry_after,
                        "node_id": node_id,
                    }
                raise RuntimeError(f"agent {node_id} HTTP {resp.status_code}: {resp.text[:200]}")
            data = resp.json()
            if data.get("status") != "ok":
                raise RuntimeError(f"agent {node_id} 返回非 ok: {str(data)[:200]}")
            agent_result = data.get("result", {})
            # Inject node_id for upper-layer aggregation
            if isinstance(agent_result, dict):
                agent_result.setdefault("node_id", node_id)
            return agent_result
        except Exception as e:
            await self.report_fault(node_id, fault_type="dispatch_failed", message=str(e)[:200])
            raise

    # Backfill task status after dispatch completes + release node active_tasks counts.
    #
    # C8: success=False and retryable=True (transient transport failure: TCP reset/5xx/timeout/SSRF) ->
    # not direct FAILED; goes through _enqueue_retry (re-dispatch within the retry budget, FAILED only when exhausted).
    # Agent internal logic error (OOM/bad model) retryable=False -> direct FAILED, no retry (retrying same task same
    # node very likely reproduces).
    # P3-29 (audit §5.9): partial=True (DATA parallelism with some nodes succeeded) -> PARTIAL terminal, no retry,
    # result.outputs kept for the client to fetch partial results, not wasting succeeded nodes' work.
    #
    async def _finalize_task(
        self,
        task: ClusterTask,
        success: bool,
        error: str,
        result: dict[str, Any] | None = None,
        retryable: bool = False,
        partial: bool = False,
        failed_nodes: list[str] | None = None,
    ) -> None:
        # #171: dispatch paths attach the per-attempt failed-node set here; _enqueue_retry consumes
        # it as the bounded retry exclude. None = caller has no per-node info (legacy blanket
        # fallback to assigned_nodes applies).
        if failed_nodes is not None:
            task._last_failed_nodes = list(dict.fromkeys(failed_nodes))
        # P1-11: inside the lock only snapshot; persisting (fsync) moved outside the lock (audit §4.2).
        _snapshot: list[dict[str, Any]] | None = None
        # #74: collect terminal info for out-of-lock usage reporting (best-effort on fusion-identity opt-in, does not
        # block scheduling).
        _usage_report: tuple[str, str, bool] | None = None
        async with self._nodes_lock:
            async with self._tasks_lock:
                t = self.tasks.get(task.task_id)
                if not t or t.status != TaskStatus.RUNNING:
                    # already re-stated by cancel/timeout, do not overwrite
                    cur_state = t.status.value if t else "gone"
                    logger.debug(f"派发回填跳过: 任务 {task.task_id} 状态已非 RUNNING ({cur_state})")
                    return
                for nid in t.assigned_nodes:
                    node = self.nodes.get(nid)
                    if node:
                        node.active_tasks = max(0, node.active_tasks - 1)
                if success:
                    t.status = TaskStatus.COMPLETED
                    t.completed_at = time.time()
                    t.error = ""
                    if result is not None:
                        t.result = result
                    _snapshot = self._persist_tasks_locked()  # H3 terminal snapshot (persist moved outside the lock)
                    logger.info(f"派发回填: {t.name} ({t.task_id}) → {t.status.value}")
                    self._emit_task_event(t, "completed")
                    _usage_report = (t.user or "", t.model_name or "", True)
                # P3-29: partial success -> PARTIAL terminal (no retry, partial results kept)
                elif partial:
                    t.status = TaskStatus.PARTIAL
                    t.completed_at = time.time()
                    t.error = error
                    if result is not None:
                        t.result = result
                    _snapshot = self._persist_tasks_locked()
                    logger.info(f"派发回填: {t.name} ({t.task_id}) → {t.status.value}")
                    self._emit_task_event(t, "partial", error=error)
                # failure: transient retryable -> enter retry queue (within budget); otherwise FAILED
                elif retryable:
                    t.error = error
                    self._enqueue_retry(t)
                    _snapshot = self._persist_tasks_locked()
                else:
                    t.status = TaskStatus.FAILED
                    t.completed_at = time.time()
                    t.error = error
                    if result is not None:
                        t.result = result
                    _snapshot = self._persist_tasks_locked()  # H3 terminal snapshot (persist moved outside the lock)
                    logger.info(f"派发回填: {t.name} ({t.task_id}) → {t.status.value}")
                    self._emit_task_event(t, "failed", error=error)
                    _usage_report = (t.user or "", t.model_name or "", False)
        if _snapshot is not None:
            await asyncio.to_thread(self._write_task_store, _snapshot)
        # #74: report usage to fusion-identity (opt-in). Out-of-lock best-effort; failure only logs.
        if _usage_report is not None:
            self._report_usage_best_effort(*_usage_report)
        # #176: dispatch-backfill frees node quota on every outcome (terminal or retry) — drain the
        # pending queue too. register/cancel/complete already drained; this completion path did not,
        # so a requeued task could wait for the next external trigger.
        await self._drain_pending_locked()

    # #74: report usage to fusion-identity (opt-in). Out-of-lock best-effort; failure only logs, no raise.
    def _report_usage_best_effort(self, user: str, model_name: str, success: bool) -> None:
        from fusion_multi_node.security.identity_provider import get_identity_provider

        identity = get_identity_provider()
        if identity is None or not identity.enabled or not user:
            return
        metric = "tasks_completed" if success else "tasks_failed"
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return
        try:
            asyncio.create_task(asyncio.to_thread(identity.report_usage, user, metric, 1, model_name, user))
        except Exception as e:
            logger.warning(f"#74 用量上报调度失败 (best-effort, 忽略): {e}")

    # Snapshot node (deep-copied reference, immune to heartbeat field mutation during dispatch).
    async def _snapshot_nodes(self, node_ids: list[str]) -> dict[str, NodeInfo]:
        async with self._nodes_lock:
            return {nid: self.nodes[nid] for nid in node_ids if nid in self.nodes}

    # Migrate a task to other nodes.
    async def migrate_task(self, task_id: str) -> bool:
        async with self._nodes_lock:
            async with self._tasks_lock:
                task = self.tasks.get(task_id)
                if not task or task.status != TaskStatus.RUNNING:
                    return False

                logger.info(f"迁移任务: {task.name} ({task_id})")
                task.status = TaskStatus.MIGRATED
                # P1-14 (audit §5.3): merge the source node into exclude_nodes before migration, avoiding migrating back
                # to the original node.
                seen = set(task.exclude_nodes)
                for nid in task.assigned_nodes:
                    if nid not in seen:
                        task.exclude_nodes.append(nid)
                        seen.add(nid)
                    node = self.nodes.get(nid)
                    if node:
                        node.active_tasks = max(0, node.active_tasks - 1)

                task.assigned_nodes = []
                task.status = TaskStatus.PENDING

        ok = await self.assign_task(task)
        if not ok:
            self._enqueue_retry(task)
        return ok

    # M5-04 full-lifecycle task cancellation
    # Cancel a task and its sub-tasks.
    async def cancel_task(self, task_id: str, reason: str = "", cancel_sub_tasks: bool = True) -> bool:
        cancelled_sub = []
        # P1-11: inside the lock only snapshot; persisting (fsync) moved outside the lock (audit §4.2).
        _snapshot: list[dict[str, Any]] | None = None
        async with self._nodes_lock:
            async with self._tasks_lock:
                task = self.tasks.get(task_id)
                if not task:
                    logger.warning(f"取消任务未找到: {task_id}")
                    return False
                if task.status not in (TaskStatus.PENDING, TaskStatus.RUNNING):
                    logger.warning(f"任务无法取消 (状态: {task.status.value}): {task_id}")
                    return False

                task.cancel_reason = reason or "用户取消"
                for nid in task.assigned_nodes:
                    node = self.nodes.get(nid)
                    if node:
                        node.active_tasks = max(0, node.active_tasks - 1)
                task.assigned_nodes = []
                # P1-H: remove from the priority queue (if queued).
                self._pending_queue = [t for t in self._pending_queue if t.task_id != task_id]

                # Recursively cancel sub-tasks (multi-level)
                if cancel_sub_tasks and task.sub_tasks:
                    cancel_stack = list(task.sub_tasks)
                    while cancel_stack:
                        sub_id = cancel_stack.pop()
                        sub = self.tasks.get(sub_id)
                        if sub and sub.status in (TaskStatus.PENDING, TaskStatus.RUNNING):
                            for nid in sub.assigned_nodes:
                                node = self.nodes.get(nid)
                                if node:
                                    node.active_tasks = max(0, node.active_tasks - 1)
                            sub.assigned_nodes = []
                            sub.status = TaskStatus.CANCELLED
                            sub.cancel_reason = f"父任务取消: {task_id}"
                            sub.error = sub.cancel_reason
                            cancelled_sub.append(sub_id)
                            self._pending_queue = [t for t in self._pending_queue if t.task_id != sub_id]
                            if sub.sub_tasks:
                                cancel_stack.extend(sub.sub_tasks)

                task.status = TaskStatus.CANCELLED
                task.error = task.cancel_reason
                _snapshot = self._persist_tasks_locked()  # H3 terminal snapshot (persist moved outside the lock)
                self._emit_task_event(task, "cancelled")
                for sid in cancelled_sub:
                    sub = self.tasks.get(sid)
                    if sub:
                        self._emit_task_event(sub, "cancelled", error=sub.cancel_reason)

        # P1-11: persist after _nodes_lock/_tasks_lock are released.
        if _snapshot is not None:
            await asyncio.to_thread(self._write_task_store, _snapshot)
        logger.info(f"任务取消: {task_id} (原因: {task.cancel_reason}), 子任务取消: {cancelled_sub}")
        # P1-H: cancel frees nodes/quota -> drain the queue.
        await self._drain_pending_locked()
        return True

    # M4-04 automatic task degradation
    MODEL_DEGRADATION_CHAIN = {
        "70b": "32b",
        "32b": "13b",
        "13b": "8b",
        "8b": "3b",
        "3b": "1b",
    }

    # Degrade the task to a smaller model and re-assign.
    async def degrade_task(self, task_id: str) -> bool:
        async with self._nodes_lock:
            async with self._tasks_lock:
                task = self.tasks.get(task_id)
                if not task or task.status not in (
                    TaskStatus.RUNNING,
                    TaskStatus.PENDING,
                    TaskStatus.FAILED,
                ):
                    return False

                if task.degradation_count >= task.max_degradations:
                    logger.error(f"任务降级次数超限: {task_id} ({task.degradation_count})")
                    return False

                current_size = self._extract_model_size(task.model_name)
                next_size = self.MODEL_DEGRADATION_CHAIN.get(current_size)
                if not next_size:
                    logger.warning(f"任务无法降级，无更小模型: {task.model_name}")
                    return False

                # Release original nodes
                for nid in task.assigned_nodes:
                    node = self.nodes.get(nid)
                    if node:
                        node.active_tasks = max(0, node.active_tasks - 1)
                task.assigned_nodes = []

                # Degrade model (R7: regex-boundary replacement, avoiding substring hits like 130b->320b)
                old_model = task.model_name
                pattern = rf"(?<!\d){re.escape(current_size)}(?!\d)"
                task.model_name = re.sub(pattern, next_size, task.model_name, flags=re.IGNORECASE)
                task.degraded_from_model = old_model
                task.degradation_count += 1
                task.status = TaskStatus.PENDING
                task.error = ""

        logger.info(f"任务降级: {task_id} {old_model} → {task.model_name} (第{task.degradation_count}次)")

        ok = await self.assign_task(task)
        if not ok:
            self._enqueue_retry(task)
        return ok

    # R7: regex-boundary model-size matching, replacing substring `in`.
    #
    # `(?<!\d)<N>b(?!\d)` ensures 13b does not match 130b, 3b does not match 13b/30b/33b.
    # Match in descending numeric order (70b before 7b), avoiding short keys swallowing long keys.
    # Returns the matched size_key, None when no match.
    #
    def _match_model_size(self, model_name: str, size_keys: set[str] | dict) -> str | None:
        name_lower = (model_name or "").lower()
        if not name_lower:
            return None

        # Descending numeric: "70b"->70, "0.5b"->0.5
        def _num(key: str) -> float:
            return float(key[:-1]) if key.endswith("b") else 0.0

        for size_key in sorted(size_keys, key=_num, reverse=True):
            pattern = rf"(?<!\d){re.escape(size_key)}(?!\d)"
            if re.search(pattern, name_lower):
                return size_key
        return None

    def _extract_model_size(self, model_name: str) -> str:
        size = self._match_model_size(model_name, self.MODEL_DEGRADATION_CHAIN)
        return size or ""

    # Check and handle timed-out tasks, auto-entering the retry queue.
    async def check_timeouts(self) -> list[str]:
        now = time.time()
        timed_out = []
        async with self._tasks_lock:
            for tid, task in list(self.tasks.items()):
                if task.status == TaskStatus.RUNNING and task.started_at > 0:
                    if now - task.started_at > task.timeout_seconds:
                        task.status = TaskStatus.TIMEOUT
                        task.error = f"任务超时 ({task.timeout_seconds}s)"
                        timed_out.append(tid)
                        logger.warning(f"任务超时: {task.name} ({tid}), 入重试队列")
                        self._enqueue_retry(task)
        return timed_out

    MODEL_MEMORY_PROFILE = {
        "70b": 34.0,
        "32b": 18.0,
        "13b": 12.0,
        "8b": 8.0,
        "3b": 6.0,
        "1b": 4.0,
        "0.5b": 2.0,
    }
    _BASE_MEMORY_GB = 2.0
    _DEFAULT_MODEL_MEMORY_GB = 4.0

    # M4-02 lightweight model threshold (<=0.5B forced local)
    _LOCAL_FORCE_MODEL_SIZES = {"0.5b"}
    # M4-02 lightweight task memory threshold (GB)
    _LOCAL_FORCE_MEMORY_GB = 4.0

    # M4-03 large model threshold (>=13B uses VRAM-first strategy)
    _VRAM_FIRST_MODEL_SIZES = {"70b", "32b", "13b"}

    # F-A13 fault isolation - report_fault reaching the threshold within the window enters the blacklist; banned nodes
    # refused at registration.
    _FAULT_WINDOW_S = 60.0
    _FAULT_THRESHOLD = 3
    _BAN_DURATION_S = 300.0
    # P1-19 (audit §4.7): pending queue cap - prevents overload pile-up. Full queue -> assign_task returns False ->
    # submit 503.
    # configure_scheduling injects from config scheduling.max_pending_queue (default 1000).
    _MAX_PENDING_QUEUE = 1000
    # P1-21 (audit §5.4): retry backoff - exponential base 30s cap 600s, deterministic no jitter (Rule 5).
    # _max_retry_loop_attempts differs from _max_retry_attempts (=1 finalize path): retry_loop has its own budget
    # (default 10),
    # over-limit -> FAILED (no more infinite retry). Tasks with next_retry_at > now are skipped by retry_loop this
    # round.
    _RETRY_BACKOFF_BASE_S = 30.0
    _RETRY_BACKOFF_MAX_S = 600.0
    _max_retry_loop_attempts = 10
    # P1-11 (audit §4.2): dispatch hot-path immediate-persist throttle - assign_task writes immediately at most once per
    # N seconds,
    # beyond that sets _persist_dirty=True backstopped by _persist_loop (15s). Terminal transitions (finalize/cancel)
    # not throttled (durability critical for crash recovery). Lowers O(N) full-snapshot frequency, preventing O(N²) at
    # 1000 tasks high dispatch rate.
    _PERSIST_THROTTLE_S = 5.0
    # v0.14.0 item 7: rule-epoch write throttle - high-frequency advance/confirm writes defer if < this value since the
    # last write,
    # backstopped by _persist_loop (15s). Same paradigm as _PERSIST_THROTTLE_S (less disk I/O, prevents epoch flapping).
    _EPOCH_PERSIST_THROTTLE_S = 5.0

    # M4-02 decide whether to force local execution (R7: regex-boundary matching).
    def _is_local_force(self, task: ClusterTask, required_mem: float) -> bool:
        if not task.model_name:
            return required_mem <= self._LOCAL_FORCE_MEMORY_GB
        if self._match_model_size(task.model_name, self._LOCAL_FORCE_MODEL_SIZES):
            return True
        return required_mem <= self._LOCAL_FORCE_MEMORY_GB

    # M4-03 decide whether to use the VRAM-first strategy (R7: regex-boundary matching).
    def _is_vram_first(self, task: ClusterTask) -> bool:
        if not task.model_name:
            return False
        return self._match_model_size(task.model_name, self._VRAM_FIRST_MODEL_SIZES) is not None

    # Estimate the task's required memory (R7: regex-boundary matching).
    def _estimate_memory(self, task: ClusterTask) -> float:
        base = self._BASE_MEMORY_GB
        if task.model_name:
            base += self._DEFAULT_MODEL_MEMORY_GB
            size_key = self._match_model_size(task.model_name, self.MODEL_MEMORY_PROFILE)
            if size_key:
                mem = self.MODEL_MEMORY_PROFILE[size_key]
                base += mem - self._DEFAULT_MODEL_MEMORY_GB
        return base

    # ── KV Cache Management ──

    # Node-online snapshot (nodes-domain read-only, for cross-domain readers like kv, avoiding cross-domain nested
    # locking).
    async def _is_node_online(self, node_id: str) -> bool:
        async with self._nodes_lock:
            node = self.nodes.get(node_id)
            return bool(node and node.status == NodeStatus.ONLINE)

    # Register a KV cache entry.
    async def register_kv_cache(self, entry: KVCacheEntry) -> None:
        async with self._kv_lock:
            self.kv_cache[entry.cache_id] = entry
            if len(self.kv_cache) > self._max_kv_cache:
                oldest = min(self.kv_cache.items(), key=lambda x: x[1].created_at)
                del self.kv_cache[oldest[0]]
            logger.info(f"KV 缓存注册: {entry.model_name} @ {entry.node_id} ({entry.size_mb:.1f}MB)")

    # Find a reusable KV cache entry.
    #
    # P1-12 (audit §2.4/§4.4): no longer holding _kv_lock while awaiting the cross-domain _is_node_online
    # (old kv->nodes lock order violated the nodes->kv convention; nested cross-domain locking risks deadlock).
    # First snapshot the online node set under _nodes_lock (nodes domain), release, then match under _kv_lock -
    # lock order nodes->kv; the two lock domains are never held nested.
    #
    async def find_kv_cache(self, model_name: str) -> KVCacheEntry | None:
        now = time.time()
        async with self._nodes_lock:
            online_nodes = {nid for nid, n in self.nodes.items() if n.status == NodeStatus.ONLINE}
        async with self._kv_lock:
            for cid, entry in list(self.kv_cache.items()):
                if entry.model_name == model_name and now - entry.created_at < entry.ttl_seconds:
                    if entry.node_id in online_nodes:
                        entry.access_count += 1
                        return entry
                if now - entry.created_at > entry.ttl_seconds:
                    self.kv_cache.pop(cid, None)
        return None

    # P1-16: KV sync HTTP failure classification - 429/5xx transient (record metric, no report_fault),
    # others (4xx logic errors) warning only. The bool return contract is maintained by callers (uniform return False).
    #
    def _kv_sync_fail_classify(self, node_id: str, status_code: int, body: str, hop: str) -> None:
        if status_code == 429 or status_code >= 500:
            logger.warning(f"GAP-7 KV 同步: {hop} 瞬时失败 node={node_id} HTTP {status_code} (可重试): {body[:200]}")
            self._kv_sync_transient_metric(node_id)
        else:
            logger.warning(f"GAP-7 KV 同步: {hop} 逻辑失败 node={node_id} HTTP {status_code}: {body[:200]}")

    # P1-16: record an observability metric for transient failures - no report_fault (KV sync is not a node logic error,
    # no breaker window accumulation).
    def _kv_sync_transient_metric(self, node_id: str) -> None:
        obs = self._observability
        if obs is not None:
            try:
                obs.record_metric(node_id, "kv_sync_transient_fail", 1.0)
            except Exception as metric_err:
                logger.debug(f"KV 同步瞬时 metric 记录异常: {metric_err}")

    # GAP-7 (#33): cross-node KV tensor sync - source agent /api/kv/export -> target agent /api/kv/import.
    #
    # Parse the registered KV entry (master metadata), pick the target node (explicit target_node_id or
    # select_nodes(DATA) excluding the source), drive both agents' HTTP routing via cluster-token Bearer + SSRF guards.
    # Target import_bundle store_local budget hard gate (max_local_cache_mb + LRU).
    # Returns True = import confirmed; False = any hop failed or entry missing (no silent partial success).
    #
    async def sync_kv_cache(
        self,
        cache_id: str,
        model_name: str,
        source_node_id: str,
        size_mb: float,
        target_node_id: str = "",
    ) -> bool:
        from fusion_multi_node.protocol import KVCacheSyncMessage

        sync_msg = KVCacheSyncMessage(
            cache_id=cache_id,
            model_name=model_name,
            source_node_id=source_node_id,
            size_mb=size_mb,
            protocol="fmp",
        )
        logger.info(
            f"GAP-7 KV 张量同步: cache_id={cache_id} model={model_name} "
            f"source={source_node_id} size={size_mb:.1f}MB protocol={sync_msg.protocol}"
        )

        # 1. Fetch registered entry + source/target nodes (snapshot under lock, HTTP outside to avoid long lock holds)
        async with self._kv_lock:
            entry = self.kv_cache.get(cache_id)
            if not entry:
                logger.warning(f"GAP-7 KV 同步: cache_id={cache_id} 未注册，跳过同步")
                return False

        src_id = source_node_id or entry.node_id
        nodes_snap = await self._snapshot_nodes([src_id])
        src_node = nodes_snap.get(src_id)
        if not src_node:
            logger.warning(f"GAP-7 KV 同步: 源节点 {src_id} 不存在或已离线")
            return False

        # 2. Pick the target node
        if target_node_id:
            tgt_snap = await self._snapshot_nodes([target_node_id])
            tgt_node = tgt_snap.get(target_node_id)
            if not tgt_node:
                logger.warning(f"GAP-7 KV 同步: 目标节点 {target_node_id} 不存在或已离线")
                return False
        else:
            # Default: pick one non-source online node (DATA, small memory requirement)
            candidates = await self.select_nodes(
                ParallelMode.DATA,
                required_memory_gb=0.0,
                count=1,
                exclude_nodes=[src_id],
            )
            if not candidates:
                logger.warning(f"GAP-7 KV 同步: 无可用目标节点 (排除源 {src_id})")
                return False
            tgt_node = candidates[0]

        # 3. SSRF-guard both ends
        if not is_safe_peer_host(src_node.ip_address):
            logger.warning(f"GAP-7 KV 同步: 源节点 {src_id} ip 非安全对端")
            return False
        if not is_safe_peer_host(tgt_node.ip_address):
            logger.warning(f"GAP-7 KV 同步: 目标节点 {tgt_node.node_id} ip 非安全对端")
            return False

        token = self._get_dispatch_token()
        client = await self._get_dispatch_http()
        headers = {"Authorization": f"Bearer {token}", "X-Node-Id": "master", "X-Node-Role": "master"}
        # Timeout scales with tensor size (P1-13 pattern), floor 30s
        http_timeout = max(30.0, size_mb * 2.0 + 30.0)

        # 4. Source agent /api/kv/export-stream streams the tensor bundle (P0-3 audit §4.3)
        # Old /api/kv/export base64+JSON materialized the whole bundle, 1.5GB peak; streaming metadata header + raw
        # tensor bytes never materializes the full bundle.
        #    404 (old peer lacks the streaming route) -> degrade to JSON export/import (backward compatible).
        src_stream_url = build_safe_url(mtls_scheme(), src_node.ip_address, src_node.port, "/api/kv/export-stream")
        src_url = build_safe_url(mtls_scheme(), src_node.ip_address, src_node.port, "/api/kv/export")
        try:
            exp_resp = await client.post(
                src_stream_url,
                json={"cache_id": cache_id, "model_name": model_name},
                headers=headers,
                timeout=http_timeout,
            )
            if exp_resp.status_code == 404:
                # Old peer lacks the streaming route -> degrade to full JSON (backward compatible, viable for small
                # tensors)
                logger.info(f"GAP-7 KV 同步: 源 {src_id} 无流式路由, 降级 JSON export")
                exp_resp = await client.post(
                    src_url,
                    json={"cache_id": cache_id, "model_name": model_name},
                    headers=headers,
                    timeout=http_timeout,
                )
                if exp_resp.status_code != 200:
                    # P1-16: classification - 429/5xx transient (record metric, not silent), others logic errors.
                    self._kv_sync_fail_classify(src_id, exp_resp.status_code, exp_resp.text, "export JSON")
                    return False
                bundle = exp_resp.json().get("bundle")
                if not bundle:
                    logger.warning(f"GAP-7 KV 同步: 源 {src_id} export 返回空 bundle")
                    return False
                # Degrade: target goes through JSON import
                tgt_url = build_safe_url(mtls_scheme(), tgt_node.ip_address, tgt_node.port, "/api/kv/import")
                imp_resp = await client.post(
                    tgt_url,
                    json={"bundle": bundle},
                    headers=headers,
                    timeout=http_timeout,
                )
                if imp_resp.status_code != 200 or imp_resp.json().get("stored", 0) != 1:
                    self._kv_sync_fail_classify(tgt_node.node_id, imp_resp.status_code, imp_resp.text, "import JSON")
                    return False
            else:
                if exp_resp.status_code != 200:
                    self._kv_sync_fail_classify(src_id, exp_resp.status_code, exp_resp.text, "export-stream")
                    return False
                # 5. Binary relay: source export-stream raw bytes -> target import-stream request body.
                #    Agent-side export_stream produces raw tensor bytes (no base64+JSON materialization),
                #    import_stream consumes streaming (no whole-bundle JSON parsing), lowering peak memory.
                # Master's 2-hop HTTP relay still holds the full binary (no true byte-pipe primitive) - but base64/JSON
                # bloat is gone,
                #    peak = one copy of raw bytes (500MB) instead of the old JSON-parse peak (1.5GB).
                tgt_stream_url = build_safe_url(
                    mtls_scheme(), tgt_node.ip_address, tgt_node.port, "/api/kv/import-stream"
                )
                src_bytes = await exp_resp.aread()

                imp_resp = await client.post(
                    tgt_stream_url,
                    content=src_bytes,
                    headers={**headers, "Content-Type": "application/octet-stream"},
                    timeout=http_timeout,
                )
                if imp_resp.status_code != 200 or imp_resp.json().get("stored", 0) != 1:
                    self._kv_sync_fail_classify(tgt_node.node_id, imp_resp.status_code, imp_resp.text, "import-stream")
                    return False
        except (httpx.TimeoutException, httpx.ConnectError, httpx.RemoteProtocolError) as e:
            # P1-16: transient network exception (timeout/connect refused/protocol break) - warning + metric, no
            # report_fault (not a node logic error).
            logger.warning(f"GAP-7 KV 同步: 源 {src_id} 瞬时网络异常 ({type(e).__name__}): {e}")
            self._kv_sync_transient_metric(src_id)
            return False
        except Exception as e:
            logger.warning(f"GAP-7 KV 同步: 源 {src_id} export 异常: {e}")
            return False

        # 6. Update master metadata - record that the target node holds a replica
        async with self._kv_lock:
            existing = self.kv_cache.get(cache_id)
            if existing:
                # Copy the entry pointing at the target node (marks the tensor copy migrated), keeping the original
                # source record for traceability.
                replica = KVCacheEntry(
                    cache_id=f"{cache_id}@{tgt_node.node_id}",
                    model_name=existing.model_name,
                    node_id=tgt_node.node_id,
                    created_at=existing.created_at,
                    size_mb=existing.size_mb,
                    ttl_seconds=existing.ttl_seconds,
                    access_count=existing.access_count,
                )
                self.kv_cache[replica.cache_id] = replica
                _trim = len(self.kv_cache) - self._max_kv_cache
                if _trim > 0:
                    oldest = sorted(self.kv_cache.items(), key=lambda kv: kv[1].created_at)[:_trim]
                    for cid, _ in oldest:
                        del self.kv_cache[cid]

        logger.info(f"GAP-7 KV 张量同步成功: cache_id={cache_id} {src_id}→{tgt_node.node_id} size={size_mb:.1f}MB")
        return True

    # ── M3-03 Election Configuration ──
    # P4: setup_election wired into start(ha_config=...) - starts the election loop when enabled=True.
    # HA = leader + standby; votes via HTTP POST /api/ha/vote, task state via /api/ha/sync-tasks.
    # Default enabled=False (single Master, backward compatible).

    def setup_election(
        self,
        node_id: str,
        priority: int = 0,
        known_nodes: list[dict[str, Any]] | None = None,
    ) -> None:
        logger.info(f"M3-03 Master 选举配置: node_id={node_id} priority={priority}")
        self._election = MasterElection(
            node_id=node_id,
            priority=priority,
            send_vote_request=self._send_vote_request_cb,
            send_heartbeat=self._send_heartbeat_cb,
            state_path=self._election_state_path,
        )
        if known_nodes:
            for node in known_nodes:
                self._election.add_known_node(
                    ElectionCandidate(
                        node_id=node.get("node_id", ""),
                        priority=node.get("priority", 0),
                        hostname=node.get("hostname", ""),
                        ip_address=node.get("ip_address", ""),
                        port=node.get("port", 0),
                        term=0,
                        voted_for="",
                        last_heartbeat=time.time(),
                    )
                )
        self._election.on_elected = self._on_elected_leader
        self._election.on_demoted = self._on_demoted_from_leader
        logger.info(f"M3-03 Master 选举已配置: node_id={node_id} priority={priority}")

    # HTTP vote-solicitation callback - POST /api/ha/vote to the peer master. Best-effort; failures raise and the caller
    # swallows.
    async def _send_vote_request_cb(self, vote_req: VoteRequest, peer_node_id: str) -> VoteResponse:
        if not self._election:
            return VoteResponse(term=0, vote_granted=False, voter_id=peer_node_id)
        cand = self._election.get_candidate(peer_node_id)
        if not cand or not cand.ip_address or not cand.port:
            logger.debug(f"拉票跳过无地址对端: {peer_node_id}")
            return VoteResponse(term=0, vote_granted=False, voter_id=peer_node_id)
        if not is_safe_peer_host(cand.ip_address):
            logger.warning(f"拉票拒绝不安全对端主机: {peer_node_id} ({cand.ip_address!r})")
            return VoteResponse(term=0, vote_granted=False, voter_id=peer_node_id)
        url = build_safe_url(mtls_scheme(), cand.ip_address, cand.port, "/api/ha/vote")
        token = self._get_dispatch_token()
        payload = {
            "term": vote_req.term,
            "candidate_id": vote_req.candidate_id,
            "candidate_priority": vote_req.candidate_priority,
            "last_log_index": vote_req.last_log_index,
            "last_log_term": vote_req.last_log_term,
        }
        try:
            client = await self._get_dispatch_http()
            resp = await client.post(url, json=payload, headers={"Authorization": f"Bearer {token}"}, timeout=5.0)
            if resp.status_code != 200:
                logger.debug(f"拉票 HTTP {resp.status_code} from {peer_node_id}")
                return VoteResponse(term=0, vote_granted=False, voter_id=peer_node_id)
            data = resp.json()
            return VoteResponse(
                term=data.get("term", 0),
                vote_granted=bool(data.get("vote_granted", False)),
                voter_id=data.get("voter_id", peer_node_id),
            )
        except Exception as e:
            logger.debug(f"拉票异常 {peer_node_id}: {e}")
            return VoteResponse(term=0, vote_granted=False, voter_id=peer_node_id)

    # C1: leader heartbeat broadcast callback - POST /api/ha/heartbeat to peer followers.
    #
    # Best-effort: missing peer address / unsafe host / HTTP failure all swallowed; does not affect leader authority.
    #
    async def _send_heartbeat_cb(self, peer_node_id: str) -> None:
        if not self._election:
            return
        cand = self._election.get_candidate(peer_node_id)
        if not cand or not cand.ip_address or not cand.port:
            return
        if not is_safe_peer_host(cand.ip_address):
            logger.warning(f"心跳跳过不安全对端: {peer_node_id} ({cand.ip_address!r})")
            return
        url = build_safe_url(mtls_scheme(), cand.ip_address, cand.port, "/api/ha/heartbeat")
        token = self._get_dispatch_token()
        payload = {
            "leader_id": self._election.node_id,
            "term": self._election.current_term,
        }
        try:
            client = await self._get_dispatch_http()
            resp = await client.post(url, json=payload, headers={"Authorization": f"Bearer {token}"}, timeout=3.0)
            if resp.status_code != 200:
                logger.debug(f"心跳 HTTP {resp.status_code} from {peer_node_id}")
        except Exception as e:
            logger.debug(f"心跳异常 {peer_node_id}: {e}")

    # Receive a peer leader heartbeat - forwards to the election manager (FOLLOWER updates term/heartbeat). Ignored
    # without election config.
    async def handle_heartbeat(self, leader_id: str, term: int) -> None:
        if not self._election:
            return
        await self._election.receive_heartbeat(leader_id, term)

    # Receive a peer master's vote solicitation - forwards to the election manager. Refused without election config
    # (single Master mode).
    async def handle_vote_request(self, req: VoteRequest) -> VoteResponse:
        if not self._election:
            return VoteResponse(term=0, vote_granted=False, voter_id="")
        return await self._election.handle_vote_request(req)

    # Standby receives leader-pushed task state, merges into self.tasks and persists. Idempotent.
    async def receive_synced_tasks(self, tasks: list[dict[str, Any]]) -> int:
        merged = 0
        # P1-11: inside the lock only snapshot; persisting (fsync) moved outside the lock (audit §4.2).
        _snapshot: list[dict[str, Any]] | None = None
        async with self._tasks_lock:
            for d in tasks:
                try:
                    task = self._task_from_dict(d)
                    existing = self.tasks.get(task.task_id)
                    # existing terminal tasks not overwritten (the leader's old snapshot may be stale)
                    if existing and existing.status in (
                        TaskStatus.COMPLETED,
                        TaskStatus.FAILED,
                        TaskStatus.CANCELLED,
                        TaskStatus.TIMEOUT,
                    ):
                        continue
                    # #63 owner-wins: tasks owned by this machine (owner_master == self) are not overwritten by the
                    # peer.
                    # The peer only holds a mirror copy; this machine is the task's authority. Non-owned tasks accept
                    # the peer mirror.
                    if existing and existing.owner_master == self._ha_node_id and self._ha_node_id:
                        continue
                    self.tasks[task.task_id] = task
                    merged += 1
                except Exception as e:
                    logger.warning(f"HA 同步任务跳过 {d.get('task_id', '?')}: {e}")
            if merged:
                _snapshot = self._persist_tasks_locked()
        # P1-11: persist after _tasks_lock is released.
        if _snapshot is not None:
            await asyncio.to_thread(self._write_task_store, _snapshot)
        if merged:
            logger.info(f"HA 同步接收 {merged} 任务 (standby 合并落盘)")
        return merged

    # Build the push payload + peer list while already holding _tasks_lock. Returns [(node_id, ip, port, payload), ...].
    #
    # Leader-only. Terminal tasks not pushed (consistent with _persist_tasks_locked).
    #
    def _sync_tasks_to_standbys_locked(self) -> list[tuple[str, str, int, dict[str, Any]]]:
        if not self._election or not self._is_leader:
            return []
        _TERMINAL = {
            TaskStatus.COMPLETED,
            TaskStatus.FAILED,
            TaskStatus.CANCELLED,
            TaskStatus.TIMEOUT,
            TaskStatus.PARTIAL,
        }
        pending = [self._task_to_dict(t) for t in self.tasks.values() if t.status not in _TERMINAL]
        payload = {"tasks": pending, "saved_at": time.time()}
        targets: list[tuple[str, str, int, dict[str, Any]]] = []
        for peer_id in self._election._known_nodes:
            if peer_id == self._election.node_id:
                continue
            cand = self._election.get_candidate(peer_id)
            if not cand or not cand.ip_address or not cand.port:
                continue
            if not is_safe_peer_host(cand.ip_address):
                continue
            targets.append((peer_id, cand.ip_address, cand.port, payload))
        return targets

    # Async push of task snapshots to each standby outside the lock (best-effort, does not block dispatch).
    async def _push_sync_to_standbys(self, targets: list[tuple[str, str, int, dict[str, Any]]]) -> None:
        if not targets:
            return
        token = self._get_dispatch_token()
        try:
            client = await self._get_dispatch_http()
        except Exception as e:
            logger.warning(f"HA 同步获取 HTTP 客户端失败: {e}")
            return
        for peer_id, ip, port, payload in targets:
            try:
                url = build_safe_url(mtls_scheme(), ip, port, "/api/ha/sync-tasks")
                resp = await client.post(url, json=payload, headers={"Authorization": f"Bearer {token}"}, timeout=5.0)
                if resp.status_code != 200:
                    logger.debug(f"HA 同步推送 {peer_id} HTTP {resp.status_code}")
                else:
                    logger.debug(f"HA 同步推送 {peer_id} ok ({len(payload['tasks'])} 任务)")
            except Exception as e:
                logger.debug(f"HA 同步推送 {peer_id} 异常: {e}")

    # ── GAP-1 (Phase C): HA full-state sync - standby holds the full cluster topology, schedulable right after failover
    # ──
    # Original HA synced only tasks; after the master died the standby lacked nodes/kv/banned -> re-registration needed
    # before scheduling,
    # not always-on. Extension: the leader periodically pushes nodes/kv_cache/banned_set/fault_counts;
    # standby merges idempotently via receive_synced_state. HA stays opt-in (single Master deployments unaffected).

    # NodeInfo serialization (status enum -> value string, consistent with _node_to_resp).
    def _node_to_dict(self, n: NodeInfo) -> dict[str, Any]:
        return {
            "node_id": n.node_id,
            "hostname": n.hostname,
            "ip_address": n.ip_address,
            "port": n.port,
            "arch": n.arch,
            "total_memory_gb": n.total_memory_gb,
            "available_memory_gb": n.available_memory_gb,
            "cpu_cores": n.cpu_cores,
            "mlx_version": n.mlx_version,
            "gpu_cores": n.gpu_cores,
            "device_model": n.device_model,
            "uma_size_gb": n.uma_size_gb,
            "role": n.role,
            "status": n.status.value,
            "last_heartbeat": n.last_heartbeat,
            "tags": list(n.tags),
            "active_tasks": n.active_tasks,
            "max_tasks": n.max_tasks,
            "network_rtt_ms": n.network_rtt_ms,
            "gpu_memory_used_gb": n.gpu_memory_used_gb,
            "gpu_memory_total_gb": n.gpu_memory_total_gb,
            "draining": n.draining,
            "supervisor_available": n.supervisor_available,
        }

    # NodeInfo deserialization (status string -> NodeStatus enum).
    def _node_from_dict(self, d: dict[str, Any]) -> NodeInfo:
        try:
            status = NodeStatus(d.get("status", "offline"))
        except ValueError:
            status = NodeStatus.OFFLINE
        return NodeInfo(
            node_id=str(d.get("node_id", "")),
            hostname=str(d.get("hostname", "")),
            ip_address=str(d.get("ip_address", "")),
            port=int(d.get("port", 0)),
            arch=str(d.get("arch", "arm64")),
            total_memory_gb=float(d.get("total_memory_gb", 0.0)),
            available_memory_gb=float(d.get("available_memory_gb", 0.0)),
            cpu_cores=int(d.get("cpu_cores", 0)),
            mlx_version=str(d.get("mlx_version", "")),
            gpu_cores=int(d.get("gpu_cores", 0)),
            device_model=str(d.get("device_model", "")),
            uma_size_gb=float(d.get("uma_size_gb", 0.0)),
            role=str(d.get("role", "worker")),
            status=status,
            last_heartbeat=float(d.get("last_heartbeat", 0.0)),
            tags=list(d.get("tags", [])),
            active_tasks=int(d.get("active_tasks", 0)),
            max_tasks=int(d.get("max_tasks", 4)),
            network_rtt_ms=float(d.get("network_rtt_ms", 0.0)),
            gpu_memory_used_gb=float(d.get("gpu_memory_used_gb", 0.0)),
            gpu_memory_total_gb=float(d.get("gpu_memory_total_gb", 0.0)),
            draining=bool(d.get("draining", False)),
            supervisor_available=bool(d.get("supervisor_available", False)),
        )

    def _kv_to_dict(self, e: KVCacheEntry) -> dict[str, Any]:
        return {
            "cache_id": e.cache_id,
            "model_name": e.model_name,
            "node_id": e.node_id,
            "created_at": e.created_at,
            "size_mb": e.size_mb,
            "ttl_seconds": e.ttl_seconds,
            "access_count": e.access_count,
        }

    def _kv_from_dict(self, d: dict[str, Any]) -> KVCacheEntry:
        return KVCacheEntry(
            cache_id=str(d.get("cache_id", "")),
            model_name=str(d.get("model_name", "")),
            node_id=str(d.get("node_id", "")),
            created_at=float(d.get("created_at", 0.0)),
            size_mb=float(d.get("size_mb", 0.0)),
            ttl_seconds=float(d.get("ttl_seconds", 3600.0)),
            access_count=int(d.get("access_count", 0)),
        )

    # Standby receives leader-pushed cluster state (nodes/kv/banned), idempotent merge.
    #
    # Lock order nodes->kv (declaration order); the two domains take their locks separately, never nested.
    # Returns merge counts {"nodes": N, "kv": K, "banned": B}.
    #
    async def receive_synced_state(self, state: dict[str, Any]) -> dict[str, int]:
        counts = {"nodes": 0, "kv": 0, "banned": 0}
        nodes_data = state.get("nodes", [])
        kv_data = state.get("kv_cache", [])
        banned_data = state.get("banned_nodes", {})
        # #72: record the latest leader state-sync time (for /api/nodes cluster_view decisions).
        self._last_leader_sync = time.time()

        # nodes domain: merge the node table + banned + fault_counts (all under _nodes_lock).
        async with self._nodes_lock:
            for d in nodes_data:
                try:
                    info = self._node_from_dict(d)
                    if not info.node_id:
                        continue
                    # the standby does not overwrite this machine's own master-node live runtime record
                    # (the leader's pushed active_tasks may lag slightly, but after failover the leader snapshot wins)
                    self.nodes[info.node_id] = info
                    self._sync_node_metrics(info)
                    counts["nodes"] += 1
                except Exception as e:
                    logger.warning(f"HA 状态同步跳过节点 {d.get('node_id', '?')}: {e}")
            if isinstance(banned_data, dict):
                now = time.time()
                # Merge bans: take the later unban time (either leader or standby ban is authoritative)
                for nid, unban_at_raw in banned_data.items():
                    try:
                        unban_at = float(unban_at_raw)
                    except (TypeError, ValueError):
                        continue
                    if unban_at <= now:
                        continue
                    cur = self._banned_nodes.get(nid)
                    if cur is None or unban_at > cur:
                        self._banned_nodes[nid] = unban_at
                        counts["banned"] += 1

        # kv domain: merge KV caches (overwrite by cache_id, keep under the _max_kv_cache cap).
        async with self._kv_lock:
            for d in kv_data:
                try:
                    entry = self._kv_from_dict(d)
                    if not entry.cache_id:
                        continue
                    self.kv_cache[entry.cache_id] = entry
                    counts["kv"] += 1
                except Exception as e:
                    logger.warning(f"HA 状态同步跳过 KV {d.get('cache_id', '?')}: {e}")
            # Lazily trim over-cap (consistent with register_kv_cache)
            while len(self.kv_cache) > self._max_kv_cache:
                oldest = min(self.kv_cache.items(), key=lambda x: x[1].created_at)
                del self.kv_cache[oldest[0]]

        # v0.14.0 item 7: rule-epoch/confirm merge - standby receives the leader epoch; failover does not restart from
        # 0.
        # Epoch takes max (no rollback); confirms merge overwriting by (confirm_id, node_id). Persisted outside the
        # lock.
        epoch_data = state.get("rule_epoch_state")
        if isinstance(epoch_data, dict):
            synced_epoch = int(epoch_data.get("rule_epoch", 0))
            confirms_raw = epoch_data.get("confirms", {})
            async with self._rule_epoch_lock:
                if synced_epoch > self._rule_epoch:
                    self._rule_epoch = synced_epoch
            if isinstance(confirms_raw, dict) and confirms_raw:
                async with self._confirms_lock:
                    for k, v in confirms_raw.items():
                        if "|" in k and isinstance(v, dict):
                            cid, nid = k.split("|", 1)
                            self._confirms[(cid, nid)] = v
                    while len(self._confirms) > self._max_confirms:
                        del self._confirms[next(iter(self._confirms))]
                await self._persist_rule_epoch_async()
            n_confirms = len(confirms_raw) if isinstance(confirms_raw, dict) else 0
            logger.info(f"HA 状态同步接收规则纪元: epoch={synced_epoch} confirms={n_confirms}")

        if any(counts.values()):
            logger.info(f"HA 状态同步接收: nodes={counts['nodes']} kv={counts['kv']} banned={counts['banned']}")
        return counts

    # Build the full-state push payload + peer list (snapshots nodes->kv locks separately, never nested).
    #
    # Leader-only. Returns [(node_id, ip, port, payload), ...].
    #
    async def _build_state_sync_targets(self) -> list[tuple[str, str, int, dict[str, Any]]]:
        if not self._election or not self._is_leader:
            return []
        now = time.time()
        # nodes-domain snapshot (includes banned - same _nodes_lock)
        nodes_list: list[dict[str, Any]] = []
        banned_snapshot: dict[str, float] = {}
        async with self._nodes_lock:
            nodes_list = [self._node_to_dict(n) for n in self.nodes.values()]
            banned_snapshot = {nid: unban_at for nid, unban_at in self._banned_nodes.items() if unban_at > now}
        # kv-domain snapshot
        kv_list: list[dict[str, Any]] = []
        async with self._kv_lock:
            kv_list = [self._kv_to_dict(e) for e in self.kv_cache.values()]
        # v0.14.0 item 7: rule-epoch + confirm domain snapshot (both locks taken in order, not nested with nodes/kv).
        # Via this sync the standby holds the leader-advanced epoch; failover does not restart from 0 (old pure
        # in-memory state fixed).
        epoch_snapshot: dict[str, Any] = {}
        async with self._rule_epoch_lock:
            async with self._confirms_lock:
                epoch_snapshot = self._build_rule_epoch_snapshot()
        payload = {
            "nodes": nodes_list,
            "kv_cache": kv_list,
            "banned_nodes": banned_snapshot,
            "rule_epoch_state": epoch_snapshot,
            "saved_at": now,
        }
        targets: list[tuple[str, str, int, dict[str, Any]]] = []
        for peer_id in self._election._known_nodes:
            if peer_id == self._election.node_id:
                continue
            cand = self._election.get_candidate(peer_id)
            if not cand or not cand.ip_address or not cand.port:
                continue
            if not is_safe_peer_host(cand.ip_address):
                continue
            targets.append((peer_id, cand.ip_address, cand.port, payload))
        return targets

    # Async push of full state to each standby outside the lock (best-effort).
    async def _push_sync_state_to_standbys(self, targets: list[tuple[str, str, int, dict[str, Any]]]) -> None:
        if not targets:
            return
        token = self._get_dispatch_token()
        try:
            client = await self._get_dispatch_http()
        except Exception as e:
            logger.warning(f"HA 状态同步获取 HTTP 客户端失败: {e}")
            return
        for peer_id, ip, port, payload in targets:
            try:
                url = build_safe_url(mtls_scheme(), ip, port, "/api/ha/sync-state")
                resp = await client.post(url, json=payload, headers={"Authorization": f"Bearer {token}"}, timeout=5.0)
                if resp.status_code != 200:
                    logger.debug(f"HA 状态同步推送 {peer_id} HTTP {resp.status_code}")
                else:
                    logger.debug(
                        f"HA 状态同步推送 {peer_id} ok (nodes={len(payload['nodes'])} kv={len(payload['kv_cache'])})"
                    )
            except Exception as e:
                logger.debug(f"HA 状态同步推送 {peer_id} 异常: {e}")

    # Leader periodically pushes full state to standbys (called by _state_sync_loop).
    async def _sync_state_to_standbys(self) -> None:
        targets = await self._build_state_sync_targets()
        if targets:
            await self._push_sync_state_to_standbys(targets)

    # GAP-1: periodic full-state sync - leader pushes nodes/kv/banned to standbys, best-effort.
    #
    # P1-17: interval read from config ha.state_sync_interval (default 2s, was 5s), reducing standby lag.
    #
    async def _state_sync_loop(self) -> None:
        try:
            while self._running:
                interval = 2.0
                if self._cluster_config is not None:
                    interval = float(self._cluster_config.get("ha.state_sync_interval", 2.0))
                await asyncio.sleep(interval)
                if self._election and self._is_leader:
                    try:
                        await self._sync_state_to_standbys()
                    except Exception as e:
                        logger.warning(f"HA 状态同步循环异常: {e}")
                    # issue #52: periodically re-broadcast the rule epoch to patch gaps (late-joining nodes / offline at
                    # advance time).
                    # Only cur_epoch>0 to avoid empty-broadcast spam (initial 0 is meaningless).
                    cur_epoch = await self.get_rule_epoch()
                    if cur_epoch > 0:
                        try:
                            await self._broadcast_rule_epoch(cur_epoch)
                        except Exception as e:
                            logger.debug(f"规则纪元周期补广播异常: {e}")
        except asyncio.CancelledError:
            pass

    # ── #63 Active-Active dual master: bidirectional peer sync (no election, no _is_leader gating) ──

    # Build the peer push list from _active_peers (active-active, both masters push).
    def _aa_targets(self, payload: dict[str, Any]) -> list[tuple[str, str, int, dict[str, Any]]]:
        targets: list[tuple[str, str, int, dict[str, Any]]] = []
        for peer in self._active_peers:
            ip = peer.get("ip_address", "")
            port = int(peer.get("port", 0))
            if not ip or port <= 0 or not is_safe_peer_host(ip):
                continue
            targets.append((peer.get("node_id", ""), ip, port, payload))
        return targets

    # #63: periodic bidirectional sync - pushes nodes+kv+banned+tasks to all _active_peers, best-effort.
    #
    # Both masters run this loop (no _is_leader gating) -> bidirectional convergence. owner-wins in
    # receive_synced_tasks/receive_synced_state guarantees own tasks are not overwritten by the peer.
    #
    async def _peer_sync_loop(self) -> None:
        try:
            while self._running:
                await asyncio.sleep(self._aa_sync_interval)
                try:
                    # state (nodes/kv/banned/epoch)
                    now = time.time()
                    nodes_list: list[dict[str, Any]] = []
                    banned_snapshot: dict[str, float] = {}
                    async with self._nodes_lock:
                        nodes_list = [self._node_to_dict(n) for n in self.nodes.values()]
                        banned_snapshot = {nid: t for nid, t in self._banned_nodes.items() if t > now}
                    kv_list: list[dict[str, Any]] = []
                    async with self._kv_lock:
                        kv_list = [self._kv_to_dict(e) for e in self.kv_cache.values()]
                    epoch_snapshot: dict[str, Any] = {}
                    async with self._rule_epoch_lock:
                        async with self._confirms_lock:
                            epoch_snapshot = self._build_rule_epoch_snapshot()
                    state_payload = {
                        "nodes": nodes_list,
                        "kv_cache": kv_list,
                        "banned_nodes": banned_snapshot,
                        "rule_epoch_state": epoch_snapshot,
                        "saved_at": now,
                        "owner_master": self._ha_node_id,
                    }
                    await self._push_sync_state_to_standbys(self._aa_targets(state_payload))

                    # tasks (non-terminal)
                    _TERMINAL = {
                        TaskStatus.COMPLETED,
                        TaskStatus.FAILED,
                        TaskStatus.CANCELLED,
                        TaskStatus.TIMEOUT,
                        TaskStatus.PARTIAL,
                    }
                    pending_tasks: list[dict[str, Any]] = []
                    async with self._tasks_lock:
                        pending_tasks = [
                            self._task_to_dict(t) for t in self.tasks.values() if t.status not in _TERMINAL
                        ]
                    task_payload = {"tasks": pending_tasks, "saved_at": time.time(), "owner_master": self._ha_node_id}
                    await self._push_sync_to_standbys(self._aa_targets(task_payload))
                except Exception as e:
                    logger.warning(f"#63 active-active 同步循环异常: {e}")
        except asyncio.CancelledError:
            pass

    def _on_elected_leader(self) -> None:
        self._is_leader = True
        # #72: record the current fencing token, injected into dispatch headers; agent rejects stale masters based on
        # it.
        if self._election is not None:
            self._fencing_token = self._election.current_fencing_token
            logger.info(f"本节点被选举为 Leader (fencing_token={self._fencing_token})")
        else:
            logger.info("本节点被选举为 Leader")

    def _on_demoted_from_leader(self) -> None:
        self._is_leader = False
        logger.warning("本节点从 Leader 降级")

    # ── issue #52 primitive 2: rule-epoch broadcast ──

    # Read the current rule epoch (guard reconcile baseline).
    async def get_rule_epoch(self) -> int:
        async with self._rule_epoch_lock:
            return self._rule_epoch

    # Leader advances the epoch + broadcasts to the cluster as needed. Standby refused (not leader).
    #
    # Returns the new epoch value. Non-leader raises RuntimeError (route layer 409).
    #
    async def advance_rule_epoch(self, reason: str = "") -> int:
        if self._election is not None and not self._is_leader:
            raise RuntimeError("非 leader 节点不可推进规则纪元")
        async with self._rule_epoch_lock:
            self._rule_epoch += 1
            new_epoch = self._rule_epoch
        logger.info(f"规则纪元推进 → {new_epoch} (reason={reason or 'n/a'})")
        await self._broadcast_rule_epoch(new_epoch)
        # v0.14.0 item 7: persist after advance (throttled); epoch survives restart/HA failover.
        await self._mark_rule_epoch_dirty()
        return new_epoch

    # Agent/standby receives an epoch broadcast. Behind -> rejected (no rollback); equal -> ignored (idempotent); ahead
    # -> accepted.
    #
    # Returns {"status": "ok"|"rejected", "epoch": current}.
    #
    async def receive_rule_epoch(self, epoch: int, source: str = "") -> dict:
        async with self._rule_epoch_lock:
            if epoch < self._rule_epoch:
                logger.warning(f"拒规则纪元回退: 收 {epoch} < 本地 {self._rule_epoch} (source={source})")
                return {"status": "rejected", "reason": "纪元回退", "epoch": self._rule_epoch}
            if epoch == self._rule_epoch:
                return {"status": "ok", "epoch": self._rule_epoch}
            self._rule_epoch = epoch
        logger.info(f"接受规则纪元 → {epoch} (source={source})")
        # v0.14.0 item 7: persist after accepting an ahead epoch (standby/agent persist on broadcast receipt).
        await self._mark_rule_epoch_dirty()
        return {"status": "ok", "epoch": epoch}

    # Build the epoch broadcast peer list (workers via get_online_nodes + HA peers via election candidates).
    #
    # Skips unsafe peers (is_safe_peer_host). Returns [(node_id, ip, port), ...].
    #
    async def _build_epoch_targets(self) -> list[tuple[str, str, int]]:
        targets: list[tuple[str, str, int]] = []
        for node in await self.get_online_nodes():
            if node.ip_address and node.port and is_safe_peer_host(node.ip_address):
                targets.append((node.node_id, node.ip_address, node.port))
        if self._election and self._is_leader:
            for peer_id in self._election._known_nodes:
                if peer_id == self._election.node_id:
                    continue
                cand = self._election.get_candidate(peer_id)
                if not cand or not cand.ip_address or not cand.port:
                    continue
                if not is_safe_peer_host(cand.ip_address):
                    continue
                targets.append((peer_id, cand.ip_address, cand.port))
        return targets

    # Best-effort epoch broadcast to all cluster workers + standbys (async outside the lock).
    #
    # POST /api/rules/epoch, Bearer + X-Node-Id/X-Node-Role:master, timeout 5s。
    #
    async def _broadcast_rule_epoch(self, epoch: int) -> None:
        targets = await self._build_epoch_targets()
        if not targets:
            return
        token = self._get_dispatch_token()
        try:
            client = await self._get_dispatch_http()
        except Exception as e:
            logger.warning(f"规则纪元广播获取 HTTP 客户端失败: {e}")
            return
        payload = {"epoch": epoch, "source": self._election.node_id if self._election else "master"}
        headers = {
            "Authorization": f"Bearer {token}",
            "X-Node-Id": self._election.node_id if self._election else "master",
            "X-Node-Role": "master",
        }
        for node_id, ip, port in targets:
            try:
                url = build_safe_url(mtls_scheme(), ip, port, "/api/rules/epoch")
                resp = await client.post(url, json=payload, headers=headers, timeout=5.0)
                if resp.status_code != 200:
                    logger.debug(f"规则纪元广播 {node_id} HTTP {resp.status_code}")
            except Exception as e:
                logger.debug(f"规则纪元广播 {node_id} 异常: {e}")

    # ── issue #52 primitive 3: confirm relay ──

    # Receive agent/guard confirm relays; stored in the aggregation table after MAC verification.
    #
    # Bad MAC returns rejected (route layer 401 + audit confirm_relay_fail).
    # Idempotent: same (confirm_id, node_id) overwrites received_at.
    #
    async def receive_confirm(
        self,
        confirm_id: str,
        node_id: str,
        action: str,
        epoch: int,
        ts: str,
        mac: str,
    ) -> dict:
        from fusion_multi_node.security.cluster_key import canonical_json, derive_confirm_relay_key, verify_mac

        token = self._get_dispatch_token()
        key = derive_confirm_relay_key(token)
        record = {
            "confirm_id": confirm_id,
            "node_id": node_id,
            "action": action,
            "epoch": epoch,
            "ts": ts,
        }
        if not verify_mac(key, canonical_json(record), mac):
            logger.warning(f"confirm 中继 MAC 校验失败: confirm_id={confirm_id} node={node_id}")
            return {"status": "rejected", "reason": "MAC 校验失败"}
        record["received_at"] = time.time()
        async with self._confirms_lock:
            self._confirms[(confirm_id, node_id)] = record
            if len(self._confirms) > self._max_confirms:
                oldest_key = next(iter(self._confirms))
                del self._confirms[oldest_key]
        logger.info(f"confirm 中继存入: confirm_id={confirm_id} node={node_id} action={action} epoch={epoch}")
        # v0.14.0 item 7: persist after confirm storage (throttled); aggregation table survives restart/HA failover.
        await self._mark_rule_epoch_dirty()
        return {"status": "ok", "confirm_id": confirm_id, "node_id": node_id}

    # Guards query aggregated confirms, filterable by epoch. Returns a list of records (copies).
    async def get_confirms(self, epoch: int | None = None) -> list[dict]:
        async with self._confirms_lock:
            records = list(self._confirms.values())
        if epoch is not None:
            records = [r for r in records if r.get("epoch") == epoch]
        return records

    # ── v0.14.0 item 7: rule-epoch/confirm persistence (pattern D) ──

    # Startup recovery of the rule epoch + confirm aggregation table. Missing file/bad disk -> defaults 0/empty (fault
    # tolerant, no raise).
    def _load_rule_epoch_state(self) -> None:
        if not self._rule_epoch_path or not self._rule_epoch_path.exists():
            return
        try:
            data = json.loads(self._rule_epoch_path.read_text())
            epoch = int(data.get("rule_epoch", 0))
            confirms_raw = data.get("confirms", {})
            if epoch < 0:
                epoch = 0
            self._rule_epoch = epoch
            self._confirms.clear()
            for k, v in confirms_raw.items():
                # key "confirm_id|node_id" -> tuple restore
                if "|" in k:
                    cid, nid = k.split("|", 1)
                    if isinstance(v, dict):
                        self._confirms[(cid, nid)] = v
            if len(self._confirms) > self._max_confirms:
                # Trim over-cap oldest (same paradigm as receive_confirm)
                while len(self._confirms) > self._max_confirms:
                    del self._confirms[next(iter(self._confirms))]
            logger.info(f"规则纪元恢复: epoch={epoch} confirms={len(self._confirms)}")
        except Exception as e:
            # Fault tolerant: bad disk/bad JSON does not raise, keeps defaults 0/empty (Rule 12: explicit warning, not
            # silently swallowed)
            logger.warning(f"规则纪元状态恢复失败, 保留默认: {e}")

    # Snapshot epoch/confirms under lock (persist outside the lock, preventing mutation during to_thread).
    def _build_rule_epoch_snapshot(self) -> dict[str, Any]:
        return {
            "rule_epoch": self._rule_epoch,
            "confirms": {f"{cid}|{nid}": rec for (cid, nid), rec in self._confirms.items()},
        }

    # Synchronous persist outside the lock (called via asyncio.to_thread). Atomic tmp+flush+fsync+os.replace.
    def _save_rule_epoch_snapshot(self, snapshot: dict[str, Any]) -> None:
        if not self._rule_epoch_path:
            return
        try:
            self._rule_epoch_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._rule_epoch_path.with_suffix(self._rule_epoch_path.suffix + ".tmp")
            with open(tmp, "w") as f:
                json.dump(snapshot, f, ensure_ascii=False)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self._rule_epoch_path)
        except Exception as e:
            logger.warning(f"规则纪元状态落盘失败 (脏标保留待下轮): {e}")

    # Snapshot under lock -> persist via to_thread outside the lock (same paradigm as election._persist_state_async).
    async def _persist_rule_epoch_async(self) -> None:
        async with self._rule_epoch_lock:
            async with self._confirms_lock:
                snapshot = self._build_rule_epoch_snapshot()
        await asyncio.to_thread(self._save_rule_epoch_snapshot, snapshot)

    # Write points set the dirty flag (throttle: immediate write defers if < _EPOCH_PERSIST_THROTTLE_S since the last).
    async def _mark_rule_epoch_dirty(self) -> None:
        now = time.time()
        if now - self._last_epoch_persist_ts >= self._EPOCH_PERSIST_THROTTLE_S:
            self._last_epoch_persist_ts = now
            await self._persist_rule_epoch_async()
        else:
            self._rule_epoch_dirty = True
            logger.debug("规则纪元写节流 defer, 由 _persist_loop 兜底")

    # ── Lifecycle ──

    def _register_alert_webhook(self) -> None:
        # P0-5 (audit §5.6): alerts have no outbound channel; on_alert has zero production registration ->
        # node-down/memory alerts only enter the deque,
        # ops must poll /api/v1/observability/alerts. Reads env FUSION_ALERT_WEBHOOK_URL;
        # non-empty registers a handler: Alert -> fire-and-forget asyncio.create_task (does not block the create_alert
        # sync path),
        # internally to_thread wraps the httpx POST; failure logger.warning, does not drag down the alert chain.
        # v0.14.0 item 3: config section observability.alerts.webhook_url (env takes precedence for old-deployment
        # compat).
        webhook_url = os.environ.get("FUSION_ALERT_WEBHOOK_URL", "").strip()
        if not webhook_url and self._cluster_config is not None:
            try:
                webhook_url = str(self._cluster_config.get("observability.alerts.webhook_url", "")).strip()
            except Exception:
                pass
        if not webhook_url:
            logger.info(
                "未配告警 webhook (FUSION_ALERT_WEBHOOK_URL / observability.alerts.webhook_url), 告警仅留内存 deque"
            )
            return
        logger.info(f"P0-5 告警 webhook 出站通道已注册: {webhook_url}")

        def _webhook_handler(alert: Any) -> None:
            # Sync handler (called inside create_alert) - only spawns the fire-and-forget task and returns,
            # non-blocking.
            payload = {
                "alert_id": alert.alert_id,
                "severity": alert.severity,
                "title": alert.title,
                "message": alert.message,
                "node_id": alert.node_id,
                "created_at": alert.created_at,
                "source": "fusion-multi-node",
            }
            asyncio.create_task(self._post_alert_webhook(webhook_url, payload))

        self._observability.on_alert(_webhook_handler)

    async def _post_alert_webhook(self, url: str, payload: dict[str, Any]) -> None:
        # fire-and-forget POST - to_thread avoids httpx sync blocking; failure does not raise (the alert chain is not
        # dragged down).
        def _post() -> None:
            try:
                with httpx.Client(trust_env=False, timeout=10.0) as client:
                    resp = client.post(url, json=payload)
                    if resp.status_code >= 400:
                        logger.warning(f"告警 webhook 返回 {resp.status_code}: {resp.text[:200]}")
            except Exception as e:
                logger.warning(f"告警 webhook 发送失败: {e}")

        await asyncio.to_thread(_post)

    # Start the cluster master service.
    #
    # ha_config (P4 HA): {"enabled": bool, "node_id": str, "priority": int,
    # "peers": [str | {"node_id","ip","port","priority"}]}
    # enabled=True wires setup_election to start the election loop + HTTP vote solicitation + task sync;
    # otherwise single Master without HA (default). Bare-string peers backward compatible (node_id only, unreachable).
    # config (P2-20 hot reload §6.8): ClusterConfig instance, passed to MasterServer for
    # /api/v1/config/reload hot reload (re-read config.json + re-apply runtime-tunable fields).
    #
    async def start(
        self,
        with_server: bool = True,
        with_mdns: bool = True,
        ha_config: dict[str, Any] | None = None,
        config: ClusterConfig | None = None,
    ) -> None:
        self._cluster_config = config
        self._running = True
        # #164: direct ClusterMaster.start(config=) callers get the same loopback-peer relaxation
        # wiring as MasterServer (default off = fail-closed unchanged).
        if config is not None:
            set_allow_loopback_peers(bool(config.get("security.allow_loopback_peers", False)))
        logger.info(f"Cluster Master 启动: {self.host}:{self.port}")
        logger.info(f"节点发现端口: {self.discovery_port}")

        # H3 startup recovery: rebuild unfinished tasks from before the crash (RUNNING->PENDING re-dispatch)
        restored = await self._restore_tasks()
        # P1-H: recovered PENDING tasks enter the priority queue for drained dispatch (queued awaiting registration when
        # no nodes).
        if restored:
            async with self._tasks_lock:
                for task in list(self.tasks.values()):
                    if task.status == TaskStatus.PENDING and task.task_id not in {
                        t.task_id for t in self._pending_queue
                    }:
                        # P1-19: recovery re-enqueue uses force=True - crash recovery never drops tasks (the cap only
                        # guards the submit path against overload).
                        self._enqueue_pending(task, force=True)
            await self._drain_pending_locked()

        # v0.14.0 item 7: recover the rule epoch + confirm aggregation table (no reset across restart/HA failover).
        self._load_rule_epoch_state()

        self._health_task = asyncio.create_task(self._health_check_loop())
        self._retry_task = asyncio.create_task(self._retry_loop())
        self._persist_task = asyncio.create_task(self._persist_loop())

        # P0-8: wire Observability - periodic metric collection + alerts; routes no longer 503.
        if self._observability is None:
            self._observability = ClusterObservability()
        await self._observability.start()
        # P2-12 (audit §6.5): with persist=True, startup restores historical metrics/alerts/logs (env-gated, default
        # off).
        recovered = self._observability.load()
        if recovered:
            logger.info(f"P2-12 Observability 恢复 {recovered} 条历史数据")
        logger.info("P0-8 Observability 已接线 (周期采集 + 告警规则)")
        # P0-5: alert outbound channel - register the webhook handler after observability wiring (env-gated).
        self._register_alert_webhook()

        # P4 HA election wiring - config-gated, single Master default off
        if ha_config and ha_config.get("enabled") and ha_config.get("node_id") and ha_config.get("peers"):
            peer_specs: list[dict[str, Any]] = []
            for peer in ha_config["peers"]:
                if peer == ha_config["node_id"]:
                    continue
                if isinstance(peer, dict):
                    peer_specs.append(
                        {
                            "node_id": peer.get("node_id", ""),
                            "priority": peer.get("priority", 0),
                            "hostname": peer.get("hostname", ""),
                            "ip_address": peer.get("ip_address", ""),
                            "port": peer.get("port", 0),
                        }
                    )
                else:
                    # bare-string peer: node_id only, no address (backward compatible, unreachable)
                    peer_specs.append({"node_id": str(peer), "priority": 0})
            self.setup_election(
                node_id=ha_config["node_id"],
                priority=ha_config.get("priority", 0),
                known_nodes=peer_specs,
            )
            if self._election:
                await self._election.start()
                # GAP-1 (Phase C): start the full-state sync loop - standby holds the full topology, schedulable right
                # after failover.
                self._state_sync_task = asyncio.create_task(self._state_sync_loop())
                logger.info("P4 HA 选举已启动 (HTTP 拉票 + 任务同步 + 全状态同步已接线)")
        elif ha_config and ha_config.get("mode") == "active-active" and ha_config.get("node_id"):
            # #63 Active-Active dual-master mode - no election started (_election stays None, _is_leader defaults True,
            # standby guards all pass -> both masters dispatch). Bidirectional peer sync + owner-wins convergence (no
            # consensus, offline safe).
            self._ha_node_id = ha_config["node_id"]
            self._ha_mode = "active-active"
            self._active_peers: list[dict[str, Any]] = []
            for peer in ha_config.get("peers", []) or []:
                if isinstance(peer, dict):
                    if peer.get("node_id") == self._ha_node_id:
                        continue
                    self._active_peers.append(
                        {
                            "node_id": peer.get("node_id", ""),
                            "ip_address": peer.get("ip_address", ""),
                            "port": int(peer.get("port", 0)),
                        }
                    )
                elif str(peer) != self._ha_node_id:
                    self._active_peers.append({"node_id": str(peer), "ip_address": "", "port": 0})
            self._aa_sync_interval = float(ha_config.get("state_sync_interval", 2.0))
            self._state_sync_task = asyncio.create_task(self._peer_sync_loop())
            logger.info(
                f"#63 Active-Active 双主模式: node_id={self._ha_node_id} peers={len(self._active_peers)} "
                f"sync_interval={self._aa_sync_interval}s (无选举, 双向同步 + owner-wins)"
            )
        else:
            logger.info("P4 HA 未启用 — 单 Master 模式 (默认)")

        if with_mdns:
            await self._start_mdns()

        if with_server:
            from fusion_multi_node.server import MasterServer

            server = MasterServer(master=self, config=self._cluster_config)
            await server.start(host=self.host, port=self.port)

    # Stop the cluster master service.
    async def stop(self) -> None:
        self._running = False
        for task in (
            self._health_task,
            self._retry_task,
            self._persist_task,
            self._state_sync_task,
        ):
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        # H3 final persist before shutdown (keep unfinished tasks for next-start recovery)
        await self._persist_tasks()
        # v0.14.0 item 7: final persist of rule epoch/confirms before shutdown (not throttled, durability critical).
        try:
            await self._persist_rule_epoch_async()
        except Exception as e:
            logger.warning(f"停机落盘规则纪元失败: {e}")
        # P1 dispatch: cancel in-flight dispatched tasks + close the http client
        for dtask in list(self._dispatch_tasks.values()):
            if not dtask.done():
                dtask.cancel()
                try:
                    await dtask
                except asyncio.CancelledError:
                    pass
        self._dispatch_tasks.clear()
        if self._dispatch_http and not self._dispatch_http.is_closed:
            await self._dispatch_http.aclose()
            self._dispatch_http = None
        # P4 HA: stop the election loop
        if self._election:
            await self._election.stop()
        # P0-8: stop the Observability cleanup loop
        if self._observability:
            await self._observability.stop()
            # P2-12 (audit §6.5): with persist=True, shutdown persists historical metrics/alerts/logs (env-gated,
            # default off).
            self._observability.save()
        self._stop_mdns()
        logger.info("Cluster Master 已停止")

    async def _start_mdns(self) -> None:
        try:
            from fusion_multi_node.discovery import MDNSDiscovery

            # P1-10: sysctl sync subprocess (100ms-1s) - moved to to_thread off the event loop (audit §4.5).
            device_model, uma_size_gb = await asyncio.to_thread(self._collect_mdns_props)
            self._mdns = MDNSDiscovery(node_id="fusion-master")
            ok = self._mdns.register(
                port=self.port,
                properties={
                    "role": "master",
                    "discovery_port": str(self.discovery_port),
                    "host": self.host,
                    "device_model": device_model,
                    "uma_size_gb": uma_size_gb,
                    "heartbeat_interval": "3",
                    "heartbeat_timeout": "15",
                },
            )
            if ok:
                logger.info("mDNS 服务注册成功")
            else:
                logger.warning("mDNS 服务注册失败，节点发现不可用")
        except Exception as e:
            logger.warning(f"mDNS 启动异常: {e}")
            self._mdns = None

    # Sync-collect sysctl device model/memory (for _start_mdns to_thread call).
    @staticmethod
    def _collect_mdns_props() -> tuple[str, str]:
        import subprocess

        device_model = ""
        uma_size_gb = "0.0"
        try:
            out = subprocess.check_output(["sysctl", "-n", "hw.model"], text=True).strip()
            device_model = out
        except Exception:
            pass
        try:
            out = subprocess.check_output(["sysctl", "-n", "hw.memsize"], text=True).strip()
            uma_size_gb = str(int(out) / (1024**3))
        except Exception:
            pass
        return device_model, uma_size_gb

    # Stop the mDNS service registration.
    def _stop_mdns(self) -> None:
        if hasattr(self, "_mdns") and self._mdns:
            self._mdns.unregister()
            self._mdns = None

    # H3 periodic snapshot backstop (15s) - critical-state write points persist immediately; this guards missed writes.
    #
    # P1-11: snapshots only when the dirty flag is set (dispatch-throttle defer or previous write failure), avoiding an
    # O(N) full pass every 15s with no changes.
    #
    async def _persist_loop(self) -> None:
        try:
            while self._running:
                await asyncio.sleep(15)
                # P0-1: per-iteration exception isolation; a single write-disk failure does not kill the loop (would
                # violate Rule 12 silent stall).
                try:
                    # P1-11: skip when no dirty flag (changes throttled out of the immediate write are triggered by the
                    # flag).
                    if not self._persist_dirty:
                        continue
                    await self._persist_tasks()
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.warning(f"持久化循环异常: {e}")
                # v0.14.0 item 7: rule-epoch dirty-flag backstop (throttle-deferred advance/confirm persists here).
                if self._rule_epoch_dirty:
                    try:
                        self._rule_epoch_dirty = False
                        self._last_epoch_persist_ts = time.time()
                        await self._persist_rule_epoch_async()
                    except asyncio.CancelledError:
                        raise
                    except Exception as e:
                        logger.warning(f"规则纪元持久化循环异常: {e}")
        except asyncio.CancelledError:
            pass

    # Retry queue processing loop.
    async def _retry_loop(self) -> None:
        try:
            while self._running:
                await asyncio.sleep(30)
                if not self._pending_retry:
                    continue
                # P0-1: per-iteration exception isolation; a single task retry failure does not kill the loop.
                try:
                    retry_tasks = self._pending_retry[:]
                    self._pending_retry.clear()
                    now = time.time()
                    for task in retry_tasks:
                        # P1-21 (audit §5.4): backoff not yet due -> back to the queue, skip this round (no immediate
                        # re-dispatch).
                        if getattr(task, "next_retry_at", 0.0) > now:
                            self._pending_retry.append(task)
                            continue
                        # P1-21: retry_loop's independent budget exhausted -> FAILED (no more infinite retry).
                        loop_retries = getattr(task, "_retry_count", 0)
                        if loop_retries >= self._max_retry_loop_attempts:
                            task.status = TaskStatus.FAILED
                            task.error = f"重试队列次数超限 ({self._max_retry_loop_attempts})"
                            logger.error(f"重试队列放弃: {task.name} ({task.task_id})")
                            self._emit_task_event(task, "failed", error=task.error)
                            continue
                        ok = await self.assign_task(task)
                        if not ok:
                            self._enqueue_retry(task)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.warning(f"重试循环异常: {e}")
        except asyncio.CancelledError:
            pass

    # P0-8: periodically collect node metrics + alert rules (called inside health_loop).
    #
    # nodes-domain snapshot (dict view taken under lock) -> record_metric/check_alert_rules outside the lock,
    # avoiding record_metric's deque enqueue holding the lock across await. check_alert_rules dedups internally.
    #
    async def _collect_observability_locked(self) -> None:
        async with self._nodes_lock:
            node_view: dict[str, dict[str, Any]] = {
                nid: {
                    "status": n.status.value,
                    "hostname": n.hostname,
                    "available_memory_gb": n.available_memory_gb,
                    "total_memory_gb": n.total_memory_gb,
                }
                for nid, n in self.nodes.items()
            }
        obs = self._observability
        if obs is None:
            return
        for nid, view in node_view.items():
            if view["total_memory_gb"] > 0:
                obs.record_metric(nid, "mem_used_gb", view["total_memory_gb"] - view["available_memory_gb"])
        running = sum(1 for t in self.tasks.values() if t.status == TaskStatus.RUNNING)
        obs.record_metric("cluster", "active_tasks", float(running))
        try:
            await obs.check_alert_rules(node_view)
        except Exception as e:
            logger.warning(f"P0-8 告警规则检查失败: {e}")

    # Background health check loop.
    async def _health_check_loop(self) -> None:
        try:
            while self._running:
                await asyncio.sleep(10)
                # P0-1: per-iteration exception isolation; a single health-check failure does not kill the loop
                # (otherwise timeouts/cleanup silently stall).
                try:
                    await self.check_timeouts()
                    await self._refresh_node_statuses()
                    await self._cleanup_completed_tasks()
                    await self._cleanup_offline_nodes()
                    online = len(await self.get_online_nodes())
                    active = sum(1 for t in self.tasks.values() if t.status == TaskStatus.RUNNING)
                    logger.debug(f"集群状态: {online} 在线, {active} 活跃任务")
                    # P0-8: periodically collect node metrics + alert rules (wired to _observability; routes no longer
                    # 503).
                    if self._observability:
                        await self._collect_observability_locked()
                    # P2-5 (audit §5.9): proactive health probing of expired-ban nodes - the old implementation only
                    # unbanned passively
                    # (lazily cleared on the next select_nodes call via _is_node_banned); continuously banned bad nodes
                    # could miss the recovery window. Here expiry triggers a GET /api/health probe: OK -> unban, failure
                    # -> re-ban.
                    await self._probe_banned_nodes()
                    # #176: pending-queue self-healing redrive — a select-fail requeued task has no
                    # other trigger once nodes recover; the health loop is the safety net.
                    await self._redrive_pending_if_online()
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.warning(f"健康检查循环异常: {e}")
        except asyncio.CancelledError:
            pass

    # Prune old completed tasks, preventing unbounded tasks growth.
    async def _cleanup_completed_tasks(self) -> None:
        async with self._tasks_lock:
            terminal = [
                tid
                for tid, t in self.tasks.items()
                if t.status
                in (
                    TaskStatus.COMPLETED,
                    TaskStatus.FAILED,
                    TaskStatus.TIMEOUT,
                    TaskStatus.MIGRATED,
                    TaskStatus.PARTIAL,
                )
            ]
            if len(terminal) > self._max_completed_tasks:
                remove = terminal[: len(terminal) - self._max_completed_tasks]
                for tid in remove:
                    del self.tasks[tid]
                logger.debug(f"清理旧任务: {len(remove)} 个")

    # Prune long-offline nodes, preventing unbounded nodes growth.
    async def _cleanup_offline_nodes(self) -> None:
        now = time.time()
        async with self._nodes_lock:
            stale = [
                nid for nid, n in self.nodes.items() if n.status == NodeStatus.OFFLINE and now - n.last_heartbeat > 3600
            ]
            for nid in stale:
                del self.nodes[nid]
            if stale:
                logger.debug(f"清理离线节点: {len(stale)} 个")

    # ── Statistics ──

    # Node-table snapshot (nodes-domain read-only) - for external iteration (master_server), avoiding bare reads of
    # self.nodes.
    async def snapshot_nodes(self) -> list[NodeInfo]:
        async with self._nodes_lock:
            return list(self.nodes.values())

    # #72: this master's member-view authority decision - /api/nodes attaches cluster_view/partitioned from it.
    #
    # - Single Master (_election is None, _is_leader True): cluster_view=True, partitioned=False (authoritative).
    # - Active-Active (_ha_mode active-active, no election): cluster_view=True (both masters accept dispatch,
    # owner-wins),
    # partitioned=False (not an arbitration mode, no split-brain concept).
    # - Standby HA leader (_election configured + _is_leader): cluster_view=True (leader authoritative),
    # partitioned=False.
    # - Standby HA follower with leader_known (received leader heartbeat/sync): cluster_view=True
    # (view synced from the leader, authoritative within the _aa_sync_interval*3 window), partitioned=False.
    # - Standby HA follower without leader_known (election gap / split-brain minority): cluster_view=False,
    # partitioned=True (no quorum reachable; /api/nodes is local view only, clients should disable global writes).
    #
    def membership_view(self) -> dict[str, Any]:
        # Single Master / active-active: always authoritative, no split brain.
        if self._election is None:
            return {"cluster_view": True, "partitioned": False}
        # HA standby mode
        if self._is_leader:
            return {"cluster_view": True, "partitioned": False}
        # follower: leader determined + recently within the sync window -> view authoritative
        if self._election.leader_known:
            sync_fresh = (time.time() - self._last_leader_sync) <= max(self._aa_sync_interval * 3, 10.0)
            return {"cluster_view": sync_fresh, "partitioned": not sync_fresh}
        # follower with unknown leader (election gap / minority split brain) -> not authoritative, marked partitioned
        return {"cluster_view": False, "partitioned": True}

    # #76: current leader epoch (monotonically increasing, Raft term).
    #
    # - HA standby: self._election.current_term (increments on each new leader's election).
    # - Single Master / active-active: 0 (no election, deterministic; clients seeing 0 make no split-brain judgement).
    #
    def leader_epoch(self) -> int:
        if self._election is None:
            return 0
        return int(self._election.current_term)

    # #76: current leader identity.
    #
    # - HA standby: election._leader_id (elected) or _ha_node_id (this node's configured id, fallback).
    # - active-active: _ha_node_id (each master's own id, owner-wins, no split-brain concept).
    # - Single Master: "" (no HA node id; clients seeing empty + epoch 0 treat it as single authority, no rejection).
    #
    def current_leader_id(self) -> str:
        if self._election is not None:
            lid = getattr(self._election, "_leader_id", None)
            if lid:
                return lid
        return self._ha_node_id or ""

    # #77: per-leader token - HMAC(epoch:leader_id, cluster key).
    #
    # Under the same cluster key (FUSION_CLUSTER_TOKEN / .cluster_token, shared by all masters),
    # the same epoch+leader_id derives the same token; a different epoch (after failover) derives a different token.
    # Clients fetch the current token via /api/leader/credentials and refresh after failover; old-token submits -> 409.
    # Single Master / active-active: epoch=0, leader_id="" -> constant token (enforce only effective under HA, never
    # rejects).
    #
    def leader_token(self) -> str:
        secret = self._get_dispatch_token()
        msg = f"{self.leader_epoch()}:{self.current_leader_id()}".encode()
        return hmac.new(secret.encode(), msg, "sha256").hexdigest()[:32]

    # #77: whether per-leader token verification is enforced.
    #
    # Only HA standby mode (_election configured) + env FUSION_LEADER_TOKEN_ENFORCE=1 enables it.
    # Single Master / active-active never enforce (offline default unchanged, transparent clients unbroken).
    #
    def leader_token_enforce(self) -> bool:
        if self._election is None:
            return False
        return os.environ.get("FUSION_LEADER_TOKEN_ENFORCE", "").strip() == "1"

    # Task-table snapshot (tasks-domain read-only) - for external iteration, avoiding bare reads of self.tasks.
    async def snapshot_tasks(self) -> list[ClusterTask]:
        async with self._tasks_lock:
            return list(self.tasks.values())

    # ── P1-18 (audit §5.5): task-status SSE push channel ──

    # Subscribe to task status events - returns a Queue; the SSE endpoint awaits get() to stream to clients.
    # On full queue _emit_task_event drops the oldest event (put_nowait raises QueueFull -> pop), never blocking the
    # scheduling path.
    #
    def subscribe_task_events(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=256)
        self._event_subscribers.append(q)
        logger.info(f"P1-18 新增 SSE 订阅者 (共 {len(self._event_subscribers)})")
        return q

    # Unsubscribed when the SSE endpoint disconnects, avoiding leaks + pushing events to dead queues.
    def unsubscribe_task_events(self, q: asyncio.Queue) -> None:
        if q in self._event_subscribers:
            self._event_subscribers.remove(q)
            logger.info(f"P1-18 SSE 订阅者注销 (剩 {len(self._event_subscribers)})")

    # Non-blocking push of task status events to all SSE subscribers. Callable under or outside the lock (pure memory,
    # no await).
    # On full queue drops the oldest entry to make room (put_nowait QueueFull -> get_nowait drops one then put), never
    # blocking scheduling.
    #
    def _emit_task_event(self, task: ClusterTask, event: str, error: str = "") -> None:
        if not self._event_subscribers:
            return
        payload = {
            "task_id": task.task_id,
            "name": task.name,
            "status": task.status.value,
            "event": event,
            "error": error,
            "model_name": task.model_name,
            "retry_count": getattr(task, "_retry_count", 0),
        }
        # P2-7 (audit §5.5): full-queue dropped-event counter - the old implementation silently dropped the oldest with
        # no alert, ops blind to slow SSE consumers losing events.
        # Here logger.warning + an event_dropped metric (wired to P0-8 Observability / P0-5 webhook for alerting).
        dropped = 0
        for q in list(self._event_subscribers):
            try:
                q.put_nowait(payload)
            except asyncio.QueueFull:
                try:
                    q.get_nowait()
                    q.put_nowait(payload)
                    dropped += 1
                except asyncio.QueueEmpty:
                    pass
                except Exception:
                    logger.debug("P1-18 丢 SSE 事件 (订阅者队列异常)")
                    dropped += 1
        if dropped > 0:
            logger.warning(f"P2-7 丢 {dropped} 个 SSE 任务事件 (订阅者队列满, 慢消费)")
            obs = self._observability
            if obs is not None:
                try:
                    obs.record_metric("cluster", "event_dropped", float(dropped))
                except Exception:
                    pass

    # Get a single-node snapshot reference (nodes-domain read-only).
    async def get_node(self, node_id: str) -> NodeInfo | None:
        async with self._nodes_lock:
            return self.nodes.get(node_id)

    # Get a single-task snapshot reference (tasks-domain read-only).
    async def get_task(self, task_id: str) -> ClusterTask | None:
        async with self._tasks_lock:
            return self.tasks.get(task_id)

    # Get cluster statistics.
    async def get_stats(self) -> dict[str, Any]:
        online_nodes = await self.get_online_nodes()
        async with self._nodes_lock:
            total_nodes = len(self.nodes)
        async with self._tasks_lock:
            total_tasks = len(self.tasks)
            active_tasks = sum(1 for t in self.tasks.values() if t.status == TaskStatus.RUNNING)
            completed_tasks = sum(1 for t in self.tasks.values() if t.status == TaskStatus.COMPLETED)
            # P3-29: PARTIAL counted separately, not merged into failed (has partial results, not a total failure)
            partial_tasks = sum(1 for t in self.tasks.values() if t.status == TaskStatus.PARTIAL)
            failed_tasks = sum(1 for t in self.tasks.values() if t.status in (TaskStatus.FAILED, TaskStatus.TIMEOUT))
        async with self._kv_lock:
            kv_cache_entries = len(self.kv_cache)
        stats = {
            "total_nodes": total_nodes,
            "online_nodes": len(online_nodes),
            "total_tasks": total_tasks,
            "active_tasks": active_tasks,
            "completed_tasks": completed_tasks,
            "partial_tasks": partial_tasks,
            "failed_tasks": failed_tasks,
            "kv_cache_entries": kv_cache_entries,
            "total_memory_gb": sum(n.total_memory_gb for n in online_nodes),
            "available_memory_gb": sum(n.available_memory_gb for n in online_nodes),
            # #76: leader epoch + leader_id + is_leader (clients deterministically reject stale-leader responses with
            # these, replacing vote-counting heuristics).
            "epoch": self.leader_epoch(),
            "leader_id": self.current_leader_id(),
            "is_leader": self._is_leader,
            # #77: per-leader token (refreshed after failover; old-token submits -> 409, opt-in enforce).
            "leader_token": self.leader_token(),
        }
        stats["resident_nodes"] = sum(1 for n in online_nodes if getattr(n, "resident", False))
        stats["load_summary"] = self.load_router.get_cluster_load_summary()
        return stats

    # S2 Prometheus exposition format - cluster-level aggregated metrics for /api/v1/metrics scraping.
    #
    # Reuses get_stats (nodes/tasks/KV/memory) + dispatch latency (completed_at - started_at)
    # + retry counts (_retry_count). Plain-text 0.0.4 exposition, no external dependencies.
    #
    async def get_prometheus_metrics(self) -> str:
        stats = await self.get_stats()
        latencies: list[float] = []
        retries = 0
        pending = 0
        running = 0
        async with self._tasks_lock:
            for t in self.tasks.values():
                retries += getattr(t, "_retry_count", 0)
                if t.status == TaskStatus.PENDING:
                    pending += 1
                elif t.status == TaskStatus.RUNNING:
                    running += 1
                if t.status == TaskStatus.COMPLETED and t.started_at > 0 and t.completed_at > t.started_at:
                    latencies.append(t.completed_at - t.started_at)
        lat_sorted = sorted(latencies)
        n = len(lat_sorted)

        def _pctl(q: float) -> float:
            if n == 0:
                return 0.0
            idx = min(n - 1, max(0, int(q * n)))
            return lat_sorted[idx]

        # P1-24: node-level metric snapshot - takes _nodes_lock separately (not nested with _tasks_lock; sequential
        # release avoids deadlock).
        # Fetches registered nodes' mem/active + the currently banned node set, for Prometheus node-level gauges.
        async with self._nodes_lock:
            node_snapshot = [
                (nd.node_id, nd.total_memory_gb, nd.available_memory_gb, nd.active_tasks) for nd in self.nodes.values()
            ]
            now = time.time()
            banned_ids = {nid for nid, unban_at in self._banned_nodes.items() if now < unban_at}

        lines = [
            "# HELP fusion_cluster_nodes_total 集群注册节点总数",
            "# TYPE fusion_cluster_nodes_total gauge",
            f"fusion_cluster_nodes_total {stats['total_nodes']}",
            "# HELP fusion_cluster_nodes_online 在线节点数",
            "# TYPE fusion_cluster_nodes_online gauge",
            f"fusion_cluster_nodes_online {stats['online_nodes']}",
            "# HELP fusion_cluster_tasks_total 任务总数",
            "# TYPE fusion_cluster_tasks_total gauge",
            f"fusion_cluster_tasks_total {stats['total_tasks']}",
            "# HELP fusion_cluster_tasks_running 运行中任务数",
            "# TYPE fusion_cluster_tasks_running gauge",
            f"fusion_cluster_tasks_running {running}",
            "# HELP fusion_cluster_tasks_pending 待派发任务数",
            "# TYPE fusion_cluster_tasks_pending gauge",
            f"fusion_cluster_tasks_pending {pending}",
            "# HELP fusion_cluster_tasks_completed 已完成任务数",
            "# TYPE fusion_cluster_tasks_completed gauge",
            f"fusion_cluster_tasks_completed {stats['completed_tasks']}",
            "# HELP fusion_cluster_tasks_failed 失败/超时任务数",
            "# TYPE fusion_cluster_tasks_failed gauge",
            f"fusion_cluster_tasks_failed {stats['failed_tasks']}",
            "# HELP fusion_cluster_tasks_partial 部分成功任务数 (DATA 并行部分节点成功)",
            "# TYPE fusion_cluster_tasks_partial gauge",
            f"fusion_cluster_tasks_partial {stats['partial_tasks']}",
            "# HELP fusion_cluster_task_retries_total 任务重试总次数",
            "# TYPE fusion_cluster_task_retries_total counter",
            f"fusion_cluster_task_retries_total {retries}",
            "# HELP fusion_cluster_kv_cache_entries KV 缓存条目数",
            "# TYPE fusion_cluster_kv_cache_entries gauge",
            f"fusion_cluster_kv_cache_entries {stats['kv_cache_entries']}",
            "# HELP fusion_cluster_memory_total_gb 集群总内存 GB",
            "# TYPE fusion_cluster_memory_total_gb gauge",
            f"fusion_cluster_memory_total_gb {stats['total_memory_gb']:.2f}",
            "# HELP fusion_cluster_memory_available_gb 集群可用内存 GB",
            "# TYPE fusion_cluster_memory_available_gb gauge",
            f"fusion_cluster_memory_available_gb {stats['available_memory_gb']:.2f}",
            "# HELP fusion_cluster_dispatch_latency_seconds 派发延迟秒 (已完成任务)",
            "# TYPE fusion_cluster_dispatch_latency_seconds summary",
            f'fusion_cluster_dispatch_latency_seconds{{quantile="0.5"}} {_pctl(0.5):.4f}',
            f'fusion_cluster_dispatch_latency_seconds{{quantile="0.9"}} {_pctl(0.9):.4f}',
            f'fusion_cluster_dispatch_latency_seconds{{quantile="0.99"}} {_pctl(0.99):.4f}',
            f"fusion_cluster_dispatch_latency_seconds_sum {sum(latencies):.4f}",
            f"fusion_cluster_dispatch_latency_seconds_count {n}",
            # P1-24: breaker/rate-limit/node-level metrics - ops must see per-node overload and rate-limit counters.
            "# HELP fusion_cluster_banned_nodes 当前 ban 期节点数",
            "# TYPE fusion_cluster_banned_nodes gauge",
            f"fusion_cluster_banned_nodes {len(banned_ids)}",
            "# HELP fusion_cluster_rate_limited_total 限流派发累计计数 (rate_limited 分类)",
            "# TYPE fusion_cluster_rate_limited_total counter",
            f"fusion_cluster_rate_limited_total {self._rate_limited_total}",
            "# HELP fusion_node_memory_total_gb 节点总内存 GB",
            "# TYPE fusion_node_memory_total_gb gauge",
            "# HELP fusion_node_memory_available_gb 节点可用内存 GB",
            "# TYPE fusion_node_memory_available_gb gauge",
            "# HELP fusion_node_active_tasks 节点运行中任务数",
            "# TYPE fusion_node_active_tasks gauge",
            "# HELP fusion_node_banned 节点是否 ban 中 (1=ban, 0=正常)",
            "# TYPE fusion_node_banned gauge",
        ]
        for nid, total_mem, avail_mem, active in node_snapshot:
            banned_flag = 1 if nid in banned_ids else 0
            lines.append(f'fusion_node_memory_total_gb{{node_id="{nid}"}} {total_mem:.2f}')
            lines.append(f'fusion_node_memory_available_gb{{node_id="{nid}"}} {avail_mem:.2f}')
            lines.append(f'fusion_node_active_tasks{{node_id="{nid}"}} {active}')
            lines.append(f'fusion_node_banned{{node_id="{nid}"}} {banned_flag}')
        lines.append("")
        return "\n".join(lines)
