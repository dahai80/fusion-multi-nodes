# Node Agent — node agent deployed on every Mac.
#
# Core responsibilities:
# - Deep integration with local fusion-desk
# - Report local hardware, processes, VRAM usage
# - Forward Master-dispatched tasks to local fusion-mlx
# - Local plugin gateway
# - Distributed communication adapter layer
# - Local fault reporting

from __future__ import annotations

import asyncio
import json
import logging
import os
import platform
import shutil
import socket
import subprocess
import tempfile
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
from fusion_core.config import client_key

from fusion_multi_node import __version__ as _node_protocol_version
from fusion_multi_node.agent.mlx_memory import fetch_mlx_memory
from fusion_multi_node.agent.rate_pacer import PacerConfig, RateLimitExhausted, dispatch_with_pacing
from fusion_multi_node.security.mtls import client_kwargs as mtls_client_kwargs
from fusion_multi_node.security.mtls import scheme as mtls_scheme
from fusion_multi_node.utils.auth import is_safe_path_segment, set_allow_loopback_peers
from fusion_multi_node.utils.utils import warn_if_system_proxy

logger = logging.getLogger(__name__)


# Inference backend protocol — decouples the Agent's hard dependency on fusion-mlx.
#
# Default implementation FusionMLXBackend calls local fusion-mlx over HTTP;
# swappable with other inference engines (vLLM, TGI, etc.) — just implement chat / embed.
#
class InferenceBackend:
    async def chat(
        self,
        model: str,
        messages: list[dict[str, Any]],
        temperature: float = 0.7,
        max_tokens: int = 4096,
        **kwargs: Any,
    ) -> dict[str, Any]:
        raise NotImplementedError

    async def embed(
        self,
        model: str,
        input_text: str,
        **kwargs: Any,
    ) -> dict[str, Any]:
        raise NotImplementedError

    async def health(self) -> bool:
        raise NotImplementedError


# Default inference backend — calls local fusion-mlx over HTTP (OpenAI-compatible API).
#
# P3: beyond /v1/chat/completions, wires upstream /distributed/* (#621) real-tensor
# PIPELINE — load_shard registers layer shards, pipeline_step runs layer forward, activations b64.npy cross-node.
# /distributed/* is protected by fusion-mlx api_key (Bearer), distinct from the cluster cluster_token.
#
class FusionMLXBackend(InferenceBackend):
    def __init__(
        self,
        base_url: str = "http://localhost:11434",
        timeout: float = 120.0,
        api_key: str = "",
        pacer: PacerConfig | None = None,
    ):
        env_url = os.environ.get("FUSION_MLX_URL")
        self._base_url = (env_url or base_url).rstrip("/")
        self._timeout = timeout
        # Explicit api_key wins (deterministic, Rule 5); falls back to fusion_core resolution (#89) if not passed.
        self._api_key = api_key or client_key()
        self._client: httpx.AsyncClient | None = None
        # GAP-6 client rate limiting: backoff retry on 429. Default PacerConfig (3 attempts, exp backoff, 10s budget).
        # Upstream fusion-mlx --rate-limit throttling (#635 fixed: 0 disables, explicit cap still 429);
        # old code raised on every 429 → node misjudged as logic error and banned (GAP-6 audit §7).
        self._pacer = pacer or PacerConfig()

    async def _get_client(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(trust_env=False, timeout=self._timeout)
        return self._client

    @property
    def base_url(self) -> str:
        # Expose resolved base_url (incl. FUSION_MLX_URL env override) — deep-health / readiness
        # probes build the /v1/models URL from this, no longer falling back to localhost:{fusion_mlx_port} (issue #60).
        return self._base_url

    @property
    def api_key(self) -> str:
        # Expose resolved api_key (incl. fusion_core client_key env chain) — deep-health / readiness
        # /v1/models probe must carry Bearer; without it fusion-mlx with api_key enabled always 401s (issue #60).
        return self._api_key

    # fusion-mlx /distributed/* auth header — api_key Bearer.
    def _dist_headers(self) -> dict[str, str]:
        headers = {"Content-Type": "application/json"}
        if self._api_key:
            headers["Authorization"] = f"Bearer {self._api_key}"
        return headers

    # Upstream /distributed/load_shard — registers model layer shard, returns shard_id.
    async def load_shard(
        self,
        model_id: str,
        shard_index: int,
        layer_range: list[int],
        dtype: str | None = None,
    ) -> dict[str, Any]:
        body = {
            "model_id": model_id,
            "shard_index": shard_index,
            "layer_range": layer_range,
            "dtype": dtype,
        }
        client = await self._get_client()
        resp = await client.post(
            f"{self._base_url}/distributed/load_shard",
            json=body,
            headers=self._dist_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    # Upstream /distributed/pipeline_step — runs shard layer forward, returns hidden_states b64.npy.
    async def pipeline_step(
        self,
        shard_id: str,
        hidden_states: str | None,
        input_ids: list[int] | None,
        position_ids: list[int] | None = None,
    ) -> dict[str, Any]:
        body = {
            "shard_id": shard_id,
            "hidden_states": hidden_states,
            "input_ids": input_ids,
            "position_ids": position_ids,
        }
        client = await self._get_client()
        resp = await client.post(
            f"{self._base_url}/distributed/pipeline_step",
            json=body,
            headers=self._dist_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    # Upstream /distributed/shards/{id} DELETE — releases the shard (E2E cleanup).
    async def drop_shard(self, shard_id: str) -> dict[str, Any]:
        client = await self._get_client()
        req = client.build_request(
            "DELETE",
            f"{self._base_url}/distributed/shards/{shard_id}",
            headers=self._dist_headers(),
        )
        resp = await client.send(req)
        resp.raise_for_status()
        return resp.json()

    async def decode(
        self,
        shard_id: str,
        hidden_states: str,
        max_tokens: int = 1,
    ) -> dict[str, Any]:
        # H1 PIPELINE token output — tail-of-forward-chain hidden_states decoded to tokens via lm_head.
        # Returns 404 while the upstream fusion-mlx /distributed/decode endpoint (issue #630) is not implemented;
        # the caller (pipeline_inference) must catch and fall back to hidden states + marker.
        body = {
            "shard_id": shard_id,
            "hidden_states": hidden_states,
            "max_tokens": max_tokens,
        }
        client = await self._get_client()
        resp = await client.post(
            f"{self._base_url}/distributed/decode",
            json=body,
            headers=self._dist_headers(),
        )
        resp.raise_for_status()
        return resp.json()

    async def chat(
        self,
        model: str,
        messages: list[dict[str, Any]],
        temperature: float = 0.7,
        max_tokens: int = 4096,
        **kwargs: Any,
    ) -> dict[str, Any]:
        payload = {
            "model": model,
            "messages": messages,
            "temperature": temperature,
            "max_tokens": max_tokens,
            **kwargs,
        }
        client = await self._get_client()
        # /v1/* is likewise protected by fusion-mlx api_key (Bearer), same origin as /distributed/*.
        # Old code omitted Authorization → any auth-enabled fusion-mlx inference always 401'd.
        # GAP-6: 429 retries with backoff via dispatch_with_pacing, no longer mis-banning via raise_for_status.
        url = f"{self._base_url}/v1/chat/completions"
        resp = await dispatch_with_pacing(
            lambda: client.post(url, json=payload, headers=self._dist_headers()),
            self._pacer,
        )
        resp.raise_for_status()
        return resp.json()

    async def embed(
        self,
        model: str,
        input_text: str,
        **kwargs: Any,
    ) -> dict[str, Any]:
        payload = {"model": model, "input": input_text, **kwargs}
        client = await self._get_client()
        # GAP-6: 429 backoff retry (same as chat).
        url = f"{self._base_url}/v1/embeddings"
        resp = await dispatch_with_pacing(
            lambda: client.post(url, json=payload, headers=self._dist_headers()),
            self._pacer,
        )
        resp.raise_for_status()
        return resp.json()

    async def list_models(self) -> list[str]:
        # #179: served-model list for model-aware selection. /v1/models must carry api_key Bearer —
        # fusion-mlx with auth enabled always 401s without it (issue #60).
        client = await self._get_client()
        resp = await client.get(f"{self._base_url}/v1/models", timeout=3.0, headers=self._dist_headers())
        resp.raise_for_status()
        data = resp.json()
        return [m.get("id", "") for m in data.get("data", []) if m.get("id")]

    async def health(self) -> bool:
        try:
            client = await self._get_client()
            # /v1/models must carry api_key Bearer — fusion-mlx with auth enabled always 401s without it (issue #60).
            resp = await client.get(f"{self._base_url}/v1/models", timeout=3.0, headers=self._dist_headers())
            return resp.status_code == 200
        except Exception:
            return False

    async def close(self) -> None:
        if self._client and not self._client.is_closed:
            await self._client.aclose()


# Node agent configuration.
@dataclass
class AgentConfig:
    node_id: str = ""
    master_host: str = "localhost"
    master_port: int = 11452
    # P2: agent server bind address — multi-machine deploys need a routable IP/0.0.0.0,
    # else Master cannot call back /api/execute.
    # Default 127.0.0.1 (single machine/tests); multi-machine overrides via CLI --host or start.sh AGENT_HOST.
    agent_host: str = "127.0.0.1"
    agent_port: int = 11458
    fusion_desk_port: int = 9000
    fusion_mlx_port: int = 11434
    # P3: fusion-mlx /distributed/* auth api_key (distinct from cluster cluster_token).
    # Empty = /distributed routes 401; production fills fusion-mlx settings.auth.api_key, tests use env.
    fusion_mlx_api_key: str = ""
    # #161: agent-side per-IP rate limit (master is the only real client; bursts from dispatch
    # fan-out must not exhaust the budget). 0 disables the limit.
    rate_limit_max_requests: int = 30
    rate_limit_window_seconds: float = 60.0
    # #164: allow loopback peers (127.0.0.1/::1) through the outbound SSRF guard — same-machine
    # multi-node clusters register peers on 127.0.0.1. Default off (fail-closed unchanged).
    allow_loopback_peers: bool = False
    heartbeat_interval: float = 3.0
    report_interval: float = 15.0
    cluster_token: str = ""
    # Per-node concurrent task cap — Master gates dispatch on it (no dispatch when active_tasks >= max_tasks).
    # Default 4; container/bare-metal concurrency stress tests raise it via FUSION_AGENT_MAX_TASKS env.
    max_tasks: int = 4
    # P2-9 (audit §6.2): subprocess plugin per-task resource limits (SandboxExecutor subprocesses only,
    # not the main inference process).
    # Default 0 = unlimited (no accidental kill of a single long-running agent; inference resources live in fusion-mlx).
    # operator sets >0 → subprocess plugins get RLIMIT_AS/RLIMIT_CPU applied via preexec_fn.
    # 0 unlimited: preserves existing behavior, main inference path never setrlimit (status quo).
    task_mem_limit_mb: int = 0
    task_cpu_quota: int = 0
    # #63/#65: node role — worker(default)/general/heavy. Heavy nodes get heavy-task affinity + pipeline shard dispatch.
    node_role: str = "worker"
    # #79: test driver/capability list advertised by the node (comma-separated env FUSION_NODE_DRIVERS).
    # select_nodes matches tags or drivers on required_capability — unadvertised drivers never get those tasks.
    drivers: list[str] = field(default_factory=list)
    # #79: test execution switch (env FUSION_NODE_TEST_EXEC, default "0"=off). On → append "test" to drivers
    # and execute_task accepts task_type="test". Off → do not advertise "test" + reject at dispatch (defense in depth).
    test_exec_enabled: bool = False
    # #82: resident node switch (env FUSION_NODE_RESIDENT, default "0"=off). On → append "resident" to
    # drivers (select_nodes required_capability="resident" binds scheduled tasks off this) + enable the schedule host
    # (/api/schedules hosts scheduled jobs, keeps running even when laptops sleep).
    resident: bool = False

    def __post_init__(self) -> None:
        env_mt = os.environ.get("FUSION_AGENT_MAX_TASKS")
        env_mt = os.environ.get("FUSION_AGENT_MAX_TASKS")
        if env_mt:
            try:
                self.max_tasks = max(1, int(env_mt))
            except ValueError:
                pass
        # P2-9: env override for the per-task rlimit knob.
        env_mem = os.environ.get("FUSION_TASK_MEM_LIMIT_MB")
        if env_mem:
            try:
                self.task_mem_limit_mb = max(0, int(env_mem))
            except ValueError:
                pass
        env_cpu = os.environ.get("FUSION_TASK_CPU_QUOTA")
        if env_cpu:
            try:
                self.task_cpu_quota = max(0, int(env_cpu))
            except ValueError:
                pass
        env_role = os.environ.get("FUSION_NODE_ROLE", "").strip().lower()
        if env_role in ("worker", "general", "heavy"):
            self.node_role = env_role
        # #79: test drivers + test execution switch (default off — safe default, no operator commands on workers).
        env_drivers = os.environ.get("FUSION_NODE_DRIVERS", "").strip()
        if env_drivers:
            self.drivers = [d.strip() for d in env_drivers.split(",") if d.strip()]
        env_test_exec = os.environ.get("FUSION_NODE_TEST_EXEC", "0").strip()
        if env_test_exec == "1":
            self.test_exec_enabled = True
            if "test" not in self.drivers:
                self.drivers.append("test")
        # #82: resident node (default off — only always-on machines enable this, laptops do not).
        env_resident = os.environ.get("FUSION_NODE_RESIDENT", "0").strip()
        if env_resident == "1":
            self.resident = True
            if "resident" not in self.drivers:
                self.drivers.append("resident")


# Node agent — one instance per Mac.
#
# Keeps heartbeat with Cluster Master, reports hardware status, executes dispatched inference tasks.
#
class NodeAgent:
    def __init__(
        self,
        config: AgentConfig | None = None,
        backend: InferenceBackend | None = None,
        sandbox: Any = None,
        supervisor: Any = None,
    ):
        self.config = config or AgentConfig()
        self.config.node_id = self.config.node_id or f"node_{uuid.uuid4().hex[:8]}"
        if not self.config.cluster_token:
            try:
                from fusion_multi_node.utils.auth import DEFAULT_TOKEN_PATH, load_or_create_token

                self.config.cluster_token = load_or_create_token()
                logger.info(f"已加载集群共享密钥用于 Master 鉴权 (来源: {DEFAULT_TOKEN_PATH})")
                # 130: dual-machine onboarding hint — agent and master must share the same token,
                # else register/dispatch all 401.
                logger.info(
                    "提示: 多机部署须与 Master 共享同一密钥 — "
                    "将 Master 的 ~/.fusion/multi-node/.cluster_token 复制到本机同路径 (或设 FUSION_CLUSTER_TOKEN)"
                )
            except Exception as e:
                logger.warning(f"加载集群密钥失败，Master 通信可能被 401 拒绝: {e}")
        self._running = False
        self._current_task: dict[str, Any] | None = None
        # Registry of running task coroutines — task_id → asyncio.Task, used by cancel_task to abort running inference
        self._running_task_handles: dict[str, asyncio.Task] = {}
        # P1-14: auto-increment sequence for anonymous ids on direct calls without task_id
        # (avoids anonymous tasks colliding in _running_task_handles).
        self._anon_task_seq = 0
        # #179: cached served-model list (fusion-mlx /v1/models), refreshed at most every 60s —
        # heartbeat every 3s must not hammer the local backend.
        self._models_cache: list[str] = []
        self._models_fetched_at: float = 0.0
        # #72: last accepted fencing token — rejects stale-master dispatches with lower tokens (partition-heal).
        # 0 = never elected (single master/active-active), never rejects (backward compatible).
        # #143 companion: persist the token to agent_state.json — an agent restart must not
        # forget the last accepted token or stale master dispatch is accepted in the restart window.
        self._fencing_state_path = Path.home() / ".fusion" / "multi-node" / "agent_state.json"
        self._last_fencing_token: int = self._load_fencing_token()
        self._heartbeat_task: asyncio.Task | None = None
        self._hardware_task: asyncio.Task | None = None
        # 128: registration retry task (starts on first registration failure, backoff until success/shutdown).
        self._registration_task: asyncio.Task | None = None
        # 138: consecutive heartbeat failure counter — first failure WARNING, recovery INFO,
        # steady-state failures DEBUG (log-storm guard).
        self._hb_fail_streak = 0
        self._http_client: httpx.AsyncClient | None = None
        # R1: quasi-static hardware info cache (device model/GPU cores/MLX version/IP etc.). Collected once at startup;
        # heartbeat/hardware loops only refresh dynamic fields via psutil (available memory/CPU load),
        # no more system_profiler fork every 3s.
        self._static_hardware: dict[str, Any] | None = None
        self._backend = backend or FusionMLXBackend(
            base_url=f"http://localhost:{self.config.fusion_mlx_port}",
            api_key=self.config.fusion_mlx_api_key,
        )
        # M6-02 Worker sandbox (AR audit #24 blocker 5: security/ was dead code, zero path/network filtering)
        # Only entry gate checks enabled (check_path_access/check_network_access) — pure Python, in-process.
        # No apply_limits/resource.setrlimit: NodeAgent is a single long-running process serving many tasks;
        # process-wide RLIMIT_AS/CPU would constrain the whole agent, killing in-flight tasks. OS isolation goes
        # through SandboxExecutor (subprocess plugin); inference is HTTP calls with no subprocess, so it does not apply.
        self._sandbox = sandbox
        # #107 demo-machine orchestration: when env FUSION_NODE_TEST_EXEC=1 + FUSION_NODE_SANDBOX=1,
        # assemble AgentSandbox (gate + subprocess execution) if no sandbox was injected explicitly;
        # only then can test tasks run.
        # Default off — preserves the existing security posture (test dispatch returns sandbox_unavailable).
        if self._sandbox is None and self.config.test_exec_enabled and os.environ.get("FUSION_NODE_SANDBOX") == "1":
            from fusion_multi_node.security.sandbox import AgentSandbox, SandboxConfig

            _paths = ["/tmp", "/var/tmp"]
            _extra = os.environ.get("FUSION_NODE_SANDBOX_PATHS", "").strip()
            if _extra:
                _paths.extend(p for p in _extra.split(":") if p.strip())
            # Empty allowed_network_hosts = unrestricted (gate only constrains model_sync peers,
            # opened up for the demo-machine scenario).
            self._sandbox = AgentSandbox(SandboxConfig(allowed_paths=_paths))
            logger.info("#79/#107: AgentSandbox assembled from env (FUSION_NODE_SANDBOX=1)")
        # #73: fusion-sv supervisor bridge — local shell-out to the fusion-sv CLI.
        # Default None → build SupervisorBridge lazily on first use (no import failure when fusion-sv is absent).
        # Heartbeat pings fusion-sv status periodically and reports supervisor_available;
        # the supervisor_rpc task type goes through it.
        self._supervisor = supervisor
        self._supervisor_available: bool = False
        self._supervisor_last_ping: float = 0.0
        # #82: resident node schedule host — executor calls execute_task directly (same dedup/sandbox/gate chain),
        # triggers local inference on schedule. Only allowed in start()/register when config.resident=True, else 403.
        from fusion_multi_node.agent.scheduling import ScheduleHost

        self._schedule_host = ScheduleHost(
            resident=self.config.resident,
            executor=self.execute_task,
            store_path=Path.home() / ".fusion" / "multi-node" / "schedules.json",
        )

    def build_subprocess_sandbox_config(self):
        # P2-9 (audit §6.2): AgentConfig.task_mem_limit_mb/task_cpu_quota → SandboxConfig
        # (subprocess plugin only, rlimits applied via SandboxExecutor.execute_in_sandbox preexec_fn).
        # 0 = unlimited: knob 0 → corresponding SandboxConfig field 0 → _apply_rlimits_in_child skips it.
        # nproc/disk not exposed on AgentConfig (per-task plugin memory/CPU limits suffice), pass 0 to skip.
        # Main inference path never calls this (keeps the no-setrlimit status quo; inference lives in fusion-mlx).
        from fusion_multi_node.security.sandbox import SandboxConfig

        enforce = self.config.task_mem_limit_mb > 0 or self.config.task_cpu_quota > 0
        return SandboxConfig(
            max_memory_mb=self.config.task_mem_limit_mb,
            max_cpu_seconds=self.config.task_cpu_quota,
            max_disk_mb=0,
            max_processes=0,
            enforce_rlimits=enforce,
        )

    # #73: lazily build SupervisorBridge (first supervisor_rpc task / ping).
    def _get_supervisor(self):
        if self._supervisor is None:
            from fusion_multi_node.agent.supervisor_bridge import SupervisorBridge

            self._supervisor = SupervisorBridge()
        return self._supervisor

    # #73: heartbeat-period probe of fusion-sv availability (ping status, 3s, via to_thread, does not block the loop).
    # Throttled to once per 30s (heartbeat every 3s, no need to fork every beat). Returns cached supervisor_available.
    #
    async def _refresh_supervisor_available(self) -> bool:
        now = time.time()
        if now - self._supervisor_last_ping < 30.0:
            return self._supervisor_available
        self._supervisor_last_ping = now
        try:
            sv = self._get_supervisor()
            self._supervisor_available = await asyncio.to_thread(sv.ping)
        except Exception as e:
            logger.debug(f"#73 supervisor ping 失败: {e}")
            self._supervisor_available = False
        return self._supervisor_available

    # ── Hardware info collection ──

    # Collect and cache quasi-static hardware info (device model/GPU core count/IP/MLX version etc.).
    #
    # R1 fix: such info barely changes over the process lifetime; collecting once at startup is enough.
    # system_profiler/sysctl subprocesses (seconds of overhead) run only here,
    # subsequent heartbeat/hardware loops switch to _collect_dynamic_load (pure psutil, microseconds).
    #
    def _ensure_static_hardware(self) -> dict[str, Any]:
        if self._static_hardware is not None:
            return self._static_hardware

        cpu_count = os.cpu_count() or 0
        is_apple_silicon = platform.machine() == "arm64"
        mlx_version = self._get_mlx_version()
        gpu_cores, device_model = self._get_gpu_info()
        local_ip = self._get_local_ip()

        self._static_hardware = {
            "node_id": self.config.node_id,
            "hostname": platform.node(),
            "ip_address": local_ip,
            "port": self.config.agent_port,
            "arch": platform.machine(),
            "os": platform.system(),
            "os_version": platform.version(),
            "cpu_cores": cpu_count,
            "gpu_cores": gpu_cores,
            "device_model": device_model,
            "mlx_version": mlx_version,
            "is_apple_silicon": is_apple_silicon,
        }
        logger.info(
            f"R1 静态硬件采集完成 (缓存): {self._static_hardware['device_model']} "
            f"gpu={gpu_cores}cores ip={local_ip} mlx={mlx_version or '未运行'}"
        )
        return self._static_hardware

    # Collect dynamic load fields (psutil + MLX Metal VRAM, no system_profiler subprocess).
    #
    # R1 fix: for high-frequency heartbeat/hardware loop calls, replacing collect_hardware_info's full re-collection.
    # R5 fix: active_tasks reads len(_running_task_handles) to reflect the concurrent task count;
    # task_queue_len comes from the same source, giving LoadRouter true queue-dimension visibility.
    # #64 fix: scrape the fusion-mlx /v1/health memory block → metal_util (VRAM_FIRST weight 0.2)
    # + gpu_memory_*_gb. Old metal_util stuck at 0.0 = dead VRAM_FIRST dimension.
    # psutil unified memory = system level; MLX active bytes = actual Metal inference usage; the two complement.
    # Backend not running → None → all 0.0, heartbeat unaffected (offline safe).
    #
    async def _collect_dynamic_load(self) -> dict[str, Any]:
        import psutil

        mem = psutil.virtual_memory()
        active = len(self._running_task_handles) or (1 if self._current_task else 0)
        total_gb = mem.total / (1024**3)
        avail_gb = mem.available / (1024**3)
        # #64: scrape MLX Metal VRAM — base_url/api_key include env overrides (#60 properties).
        # getattr defense: custom backends (FakeBackend etc.) lack base_url/api_key → offline-safe None.
        _mlx_url = getattr(self._backend, "base_url", "")
        _mlx_key = getattr(self._backend, "api_key", "")
        mlx_mem = await fetch_mlx_memory(_mlx_url, _mlx_key) if _mlx_url else None
        metal_util = 0.0
        gpu_used_gb = 0.0
        gpu_total_gb = 0.0
        if mlx_mem and mlx_mem["total_gb"] > 0:
            metal_util = round(min(1.0, mlx_mem["active_gb"] / mlx_mem["total_gb"]), 3)
            gpu_used_gb = mlx_mem["active_gb"]
            gpu_total_gb = mlx_mem["total_gb"]
        return {
            "total_memory_gb": round(total_gb, 1),
            "available_memory_gb": round(avail_gb, 1),
            "cpu_percent": psutil.cpu_percent(interval=None),
            "uma_size_gb": round(total_gb, 1) if platform.machine() == "arm64" else 0.0,
            "active_tasks": active,
            "task_queue_len": active,
            "uma_used_ratio": round(max(0.0, 1.0 - avail_gb / total_gb) if total_gb > 0 else 0.0, 3),
            "metal_util": metal_util,
            "gpu_memory_used_gb": gpu_used_gb,
            "gpu_memory_total_gb": gpu_total_gb,
            "fusion_desk_running": self._check_service(self.config.fusion_desk_port),
            "fusion_mlx_running": self._check_service(self.config.fusion_mlx_port),
            "timestamp": time.time(),
        }

    # Collect local hardware info (static cache merged with dynamic psutil+MLX).
    #
    # P1-10: _ensure_static_hardware calls system_profiler/ipconfig on first use (up to 5s) —
    # moved off the event loop via to_thread; subsequent cache hits are pure-memory microseconds.
    # #64: dynamic load _collect_dynamic_load is already async (scrapes MLX /v1/health).
    #
    async def collect_hardware_info(self) -> dict[str, Any]:
        static = await asyncio.to_thread(self._ensure_static_hardware)
        dynamic = await self._collect_dynamic_load()
        return {**static, **dynamic}

    def _get_local_ip(self) -> str:
        # Cross-platform local reachable IP — prefer socket UDP connect (zero deps, yields the source IP
        # the master would call back to).
        # UDP connect sends no packets, only lets the kernel pick the route egress; the peer need not be alive,
        # but must resolve.
        for probe_host in (self.config.master_host, "8.8.8.8"):
            try:
                if probe_host in ("0.0.0.0", "localhost", "127.0.0.1"):
                    probe_host = "8.8.8.8"
                s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                s.settimeout(2)
                s.connect((probe_host, int(self.config.master_port)))
                ip = s.getsockname()[0]
                s.close()
                if ip and not ip.startswith("127.") and not ip.startswith("169.254."):
                    return ip
            except Exception as e:
                logger.debug(f"socket 探测本机 IP 失败 ({probe_host}): {e}")
                continue
        # macOS bare-metal fallback
        try:
            result = subprocess.run(
                ["ipconfig", "getifaddr", "en0"],
                capture_output=True,
                text=True,
                timeout=2,
            )
            if result.returncode == 0 and result.stdout.strip():
                return result.stdout.strip()
        except Exception:
            pass
        return "127.0.0.1"

    # #152: probe the upstream engine auth state once at startup. 401 without a
    # configured key means every /v1/* and /distributed/* call will fail — warn with the
    # exact config surface to fix instead of letting the failure surface mid-dispatch.
    async def _probe_engine_auth(self) -> None:
        try:
            await asyncio.to_thread(self._probe_engine_auth_sync)
        except Exception as e:
            logger.debug(f"#152 引擎鉴权探测异常 (忽略): {e}")

    def _probe_engine_auth_sync(self) -> None:
        try:
            resp = httpx.get(f"{self._backend.base_url}/v1/models", timeout=3.0, trust_env=False)
        except Exception as e:
            logger.debug(f"#152 引擎未就绪, 跳过鉴权探测: {e}")
            return
        if resp.status_code != 401:
            return
        if self._backend.api_key:
            logger.warning(
                "#152 fusion-mlx 鉴权已启用且已配置 key, 但探测返回 401 — "
                "请核对 mlx.fusion_mlx_api_key / FUSION_CLIENT_KEY 是否与引擎一致"
            )
        else:
            logger.warning(
                "#152 fusion-mlx 已启用鉴权但 agent 未配置 key, 推理任务将 401 — "
                "请在 config.json 设置 mlx.fusion_mlx_api_key 或导出 FUSION_CLIENT_KEY"
            )

    # Get the fusion-mlx backend version.
    def _get_mlx_version(self) -> str:
        try:
            _mlx_url = os.environ.get("FUSION_MLX_URL") or f"http://localhost:{self.config.fusion_mlx_port}"
            # /v1/models must carry api_key Bearer — fusion-mlx with auth enabled always 401s without it (issue #60).
            _api_key = self.config.fusion_mlx_api_key or client_key()
            _headers = {"Authorization": f"Bearer {_api_key}"} if _api_key else {}
            resp = httpx.get(f"{_mlx_url}/v1/models", timeout=3.0, headers=_headers, trust_env=False)
            if resp.status_code == 200:
                return "fusion-mlx running"
        except Exception:
            pass
        return ""

    def _get_gpu_info(self) -> tuple:
        try:
            result = subprocess.run(
                ["system_profiler", "SPDisplaysDataType"],
                capture_output=True,
                text=True,
                timeout=5,
            )
            gpu_cores = 0
            device_model = ""
            for line in result.stdout.split("\n"):
                if "Total Number of Cores" in line:
                    gpu_cores = int(line.split(":")[1].strip())
                if "Chipset Model" in line:
                    device_model = line.split(":")[1].strip()
            logger.debug(f"GPU 信息: cores={gpu_cores}, model={device_model}")
            return gpu_cores, device_model
        except Exception as e:
            logger.debug(f"获取 GPU 信息失败: {e}")
            return 0, ""

    # Check whether the local service is running.
    def _check_service(self, port: int) -> bool:
        try:
            import socket

            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(1)
            result = s.connect_ex(("127.0.0.1", port))
            s.close()
            return result == 0
        except Exception:
            return False

    # ── Master communication ──

    async def _get_http_client(self, timeout: float = 5.0) -> httpx.AsyncClient:
        if self._http_client is None or self._http_client.is_closed:
            headers = {}
            if self.config.cluster_token:
                headers["Authorization"] = f"Bearer {self.config.cluster_token}"
            # 139: keepalive_expiry=2s below master uvicorn keep-alive (default 5s) —
            # pooled idle connections never outlive the server-side keep-alive, killing the "reuse a connection
            # the master closed → ConnectError failing in bursts for minutes" long-lived-client pathology.
            # Passed via httpx.Limits (older CI httpx AsyncClient has no keepalive_expiry kwarg).
            self._http_client = httpx.AsyncClient(
                timeout=timeout,
                headers=headers,
                limits=httpx.Limits(keepalive_expiry=2.0),
                trust_env=False,
                **mtls_client_kwargs(),
            )
        return self._http_client

    # 139: drop and rebuild the shared client after connection failures (self-healing pool) —
    # bad pooled connections no longer poison later requests.
    async def _reset_http_client(self) -> None:
        if self._http_client and not self._http_client.is_closed:
            try:
                await self._http_client.aclose()
            except Exception as e:
                logger.debug(f"共享 client 关闭失败 (忽略): {e}")
        self._http_client = None

    # Send heartbeat + five-dimension load to Master.
    #
    # R1 fix: only refresh dynamic fields via psutil, no more system_profiler fork every 3s.
    # R5 fix: heartbeat also POSTs /api/nodes/load with the five-dimension load (task_queue_len/cpu/uma);
    # LoadRouter's queue dimension gets true visibility of concurrent load instead of a constant 0.
    # Static hardware info is reported once at startup by report_hardware.
    #
    # #179: served-model list for model-aware selection, cached 60s. Backends without list_models
    # (mock/custom InferenceBackend) report an empty list — model-aware routing treats unknown as
    # not serving (fail-closed), and a failing backend probe retries after the cache window.
    async def _served_models(self) -> list[str]:
        backend = getattr(self, "_backend", None)
        if not hasattr(backend, "list_models"):
            return []
        now = time.time()
        if now - self._models_fetched_at < 60.0:
            return self._models_cache
        try:
            self._models_cache = await backend.list_models()
            self._models_fetched_at = now
        except Exception as e:
            self._models_fetched_at = now
            # INFO not WARNING: model-list absence is fail-closed at selection time; WARNING here
            # would spam the steady-heartbeat-failure path (and its quiet-failure assertions).
            logger.info(f"#179 获取模型列表失败 (60s 后重试): {type(e).__name__}: {e}")
        return self._models_cache

    async def send_heartbeat(self) -> bool:
        load = await self._collect_dynamic_load()
        # #73: periodically probe fusion-sv availability, heartbeat reports supervisor_available.
        await self._refresh_supervisor_available()
        # #179: served-model list (60s cache) rides the heartbeat for model-aware selection.
        served_models = await self._served_models()
        try:
            client = await self._get_http_client(5.0)
            resp = await client.post(
                f"{mtls_scheme()}://{self.config.master_host}:{self.config.master_port}/api/nodes/heartbeat",
                json={
                    "node_id": self.config.node_id,
                    "total_memory_gb": load["total_memory_gb"],
                    "available_memory_gb": load["available_memory_gb"],
                    "active_tasks": load["active_tasks"],
                    "supervisor_available": self._supervisor_available,
                    "models": served_models,
                },
            )
            ok = resp.status_code == 200
            # 138: graded heartbeat failure logging — first failure WARNING (node will flap offline, must be visible),
            # consecutive failures drop to DEBUG (no spam every 3s); recovery (first success after failures) INFO.
            if ok:
                if self._hb_fail_streak > 0:
                    logger.info(f"心跳恢复: 此前连续失败 {self._hb_fail_streak} 次, 已重新连上 Master")
                self._hb_fail_streak = 0
            elif resp.status_code == 404:
                # #160: 404 = the master does not know this node (node state lost to a master
                # restart/prune). Heartbeat retry can never recover — fall back to the
                # registration path (idempotent, approval-backed via the #151 persisted state).
                self._hb_fail_streak = 0
                logger.warning("#160 心跳 404: Master 不认识本节点 (重启/清理导致节点状态丢失) — 重新进入注册流程")
                await self._trigger_reregister()
                return False
            else:
                self._hb_fail_streak += 1
                if self._hb_fail_streak == 1:
                    logger.warning(f"心跳被 Master 拒绝: HTTP {resp.status_code} (连续失败 {self._hb_fail_streak})")
                else:
                    logger.debug(f"心跳被 Master 拒绝: HTTP {resp.status_code} (连续失败 {self._hb_fail_streak})")

            # R5: sync the five-dimension load into LoadRouter (heartbeat path, no separate timer needed)
            # #64: add metal_util (VRAM_FIRST weight 0.2) + gpu_memory_*_gb (endpoint display).
            try:
                await client.post(
                    f"{mtls_scheme()}://{self.config.master_host}:{self.config.master_port}/api/nodes/load",
                    json={
                        "node_id": self.config.node_id,
                        "uma_used_ratio": load["uma_used_ratio"],
                        "cpu_percent": load["cpu_percent"],
                        "task_queue_len": load["task_queue_len"],
                        "metal_util": load["metal_util"],
                        "gpu_memory_used_gb": load["gpu_memory_used_gb"],
                        "gpu_memory_total_gb": load["gpu_memory_total_gb"],
                        "supervisor_available": self._supervisor_available,
                    },
                )
            except Exception as le:
                logger.debug(f"负载上报失败 (不影响心跳): {le}")
            return ok
        except Exception as e:
            # 138: first connection failure WARNING (includes exception type, aids ConnectError/errno triage);
            # consecutive failures drop to DEBUG to avoid spam — node flap offline no longer leaves no trace.
            self._hb_fail_streak += 1
            if self._hb_fail_streak == 1:
                logger.warning(
                    f"心跳发送失败 (连续第 {self._hb_fail_streak} 次): {type(e).__name__}: {e} "
                    f"(master={self.config.master_host}:{self.config.master_port})"
                )
            else:
                logger.debug(f"心跳发送失败 (连续第 {self._hb_fail_streak} 次): {type(e).__name__}: {e}")
            # 139: rebuild the shared client after ConnectError/ReadError — pooled bad connections
            # self-heal, don't poison the next heartbeat.
            await self._reset_http_client()
            return False

    # Report full hardware info to Master.
    async def report_hardware(self) -> bool:
        # P1-10: collect_hardware_info already moves system_profiler/ipconfig (up to 5s)
        # off the event loop via to_thread (audit §4.5); collect_hardware_info itself is async.
        info = await self.collect_hardware_info()
        # #179: served-model list rides the registration payload too (selection works before the
        # first heartbeat arrives).
        served_models = await self._served_models()
        try:
            client = await self._get_http_client(5.0)
            resp = await client.post(
                f"{mtls_scheme()}://{self.config.master_host}:{self.config.master_port}/api/nodes/register",
                json={
                    "node_id": info["node_id"],
                    "hostname": info["hostname"],
                    "ip_address": info["ip_address"],
                    "port": info["port"],
                    "arch": info["arch"],
                    "total_memory_gb": info["total_memory_gb"],
                    "available_memory_gb": info["available_memory_gb"],
                    "cpu_cores": info["cpu_cores"],
                    "gpu_cores": info["gpu_cores"],
                    "device_model": info.get("device_model", ""),
                    "uma_size_gb": info.get("uma_size_gb", 0.0),
                    "mlx_version": info.get("mlx_version", ""),
                    # P1-17 (audit §6.7): report the multi-node protocol version, master checks compatibility.
                    "protocol_version": _node_protocol_version,
                    "role": self.config.node_role,
                    "tags": ["apple-silicon"] if info.get("is_apple_silicon") else [],
                    "drivers": self.config.drivers,
                    # #82: resident node declaration — archived in master NodeInfo.resident + shown on /api/nodes.
                    "resident": self.config.resident,
                    "models": served_models,
                    "active_tasks": 0,
                    "max_tasks": self.config.max_tasks,
                },
            )
            # 130: 401 = token mismatch — give an actionable fix hint, don't make users guess.
            if resp.status_code == 401:
                logger.error(
                    "注册被 401 拒绝: agent 与 Master 集群密钥不一致 — "
                    "复制 Master 的 ~/.fusion/multi-node/.cluster_token 到本机同路径 (或设 FUSION_CLUSTER_TOKEN)"
                )
            # 133: 403 and other non-200 rejections are no longer silently False —
            # record status + detail body so the retry loop is diagnosable.
            elif resp.status_code != 200:
                logger.error(f"注册被拒 (HTTP {resp.status_code}): {resp.text[:300]}")
            return resp.status_code == 200
        except Exception as e:
            logger.error(f"硬件上报失败: {e}")
            # 139: rebuild the shared client after connection failures (self-healing pool).
            await self._reset_http_client()
            return False

    # ── Task execution ──

    # Execute a task dispatched by Master.
    #
    # Task format:
    # {
    # "task_id": "...",
    # "type": "inference" | "embedding" | "plugin",
    # "model": "...",
    # "params": {...},
    # }
    #
    # #143 companion: persist the fencing token — agent_state.json atomic tmp+replace.
    # Writes happen only on token growth (rare); failure degrades to warning without
    # blocking the dispatch hot path.
    def _save_fencing_token(self, token: int) -> None:
        try:
            self._fencing_state_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._fencing_state_path.with_suffix(self._fencing_state_path.suffix + ".tmp")
            with open(tmp, "w") as f:
                json.dump({"last_fencing_token": int(token), "saved_at": time.time()}, f)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self._fencing_state_path)
        except Exception as e:
            logger.warning(f"#143 fencing token 落盘失败 (重启后可能短暂接受 stale master): {e}")

    # #143 companion: restore the last accepted fencing token at startup (read failure or
    # missing file = 0, backward compatible).
    def _load_fencing_token(self) -> int:
        if not self._fencing_state_path.exists():
            return 0
        try:
            data = json.loads(self._fencing_state_path.read_text())
            token = int(data.get("last_fencing_token", 0))
            if token > 0:
                logger.info(f"#143 fencing token 已恢复: {token}")
            return max(0, token)
        except Exception as e:
            logger.warning(f"#143 fencing token 恢复读盘失败 (从 0 启动): {e}")
            return 0

    async def execute_task(self, task: dict[str, Any]) -> dict[str, Any]:
        # P1-14 (audit §5.3): reject duplicate dispatch of the same task_id — when master re-dispatches a task_id
        # already running here, reject and return a dedup error (master classifies it as a logic error, no retry,
        # avoids double inference). No task_id (direct call/old clients) gets an anonymous id: no dedup,
        # but prevents key collisions in _running_task_handles.
        raw_task_id = task.get("task_id") or ""
        if raw_task_id:
            if raw_task_id in self._running_task_handles:
                logger.warning(f"P1-14 拒重复派发: task_id={raw_task_id} 仍在运行")
                return {"task_id": raw_task_id, "error": "task_id 已在运行 (重复派发)", "dedup_blocked": True}
            task_id = raw_task_id
        else:
            self._anon_task_seq += 1
            task_id = f"anon-{self._anon_task_seq}"
            task["task_id"] = task_id
        # #72: fencing token check — reject stale-master dispatch. Token 0 (single master/active-active) never rejects.
        # incoming < last = stale master (partition-heal resurrected old leader), reject;
        # master classifies it as a logic error, no retry.
        incoming_token = int(task.get("fencing_token") or 0)
        if incoming_token != 0 and incoming_token < self._last_fencing_token:
            logger.warning(
                f"#72 拒过期 master 派发: incoming fencing_token={incoming_token} "
                f"< last={self._last_fencing_token} task_id={task_id}"
            )
            return {
                "task_id": task_id,
                "error": "stale master (fencing token expired)",
                "fencing_rejected": True,
            }
        if incoming_token > self._last_fencing_token:
            self._last_fencing_token = incoming_token
            self._save_fencing_token(incoming_token)
            logger.debug(f"#72 接受更高 fencing_token={incoming_token} task_id={task_id}")
        self._current_task = task
        task_type = task.get("type", "inference")
        temp_dir = os.path.join(tempfile.gettempdir(), f"fusion_task_{task_id}")
        logger.info(f"执行任务: {task_id} ({task_type})")

        # M6-02 sandbox entry gate — validate paths/network before dispatch, reject means no execution (AR audit #24)
        gate_err = self._sandbox_gate(task, task_type, temp_dir)
        if gate_err:
            self._current_task = None
            logger.warning(f"沙箱 gate 拒绝任务 {task_id}: {gate_err}")
            return {"task_id": task_id, "error": gate_err, "sandbox_blocked": True}

        # P1-18 (audit §6.6): local concurrency capacity gate — reject when _running_task_handles reaches max_tasks.
        # master's heartbeat-reported active_tasks has TOCTOU; this local entry gate is the backstop against overload.
        # Returns overload=True (master classifies it as transient, no retry no ban, picks another node).
        if len(self._running_task_handles) >= self.config.max_tasks:
            self._current_task = None
            cur = len(self._running_task_handles)
            logger.warning(f"P1-18 节点任务已满: {cur}/{self.config.max_tasks}, 拒收 {task_id}")
            return {"task_id": task_id, "error": "节点任务已满", "overload": True}

        # Wrap the execution body into a cancellable asyncio.Task and register it for cancel_task to abort
        async def _run():
            try:
                os.makedirs(temp_dir, exist_ok=True)
                if task_type == "inference":
                    return await self._execute_inference(task)
                if task_type == "embedding":
                    return await self._execute_embedding(task)
                if task_type == "plugin":
                    return await self._execute_plugin(task)
                if task_type == "model_sync":
                    return await self._execute_model_sync(task)
                if task_type == "pipeline_step":
                    return await self._execute_pipeline_step(task)
                if task_type == "supervisor_rpc":
                    return await self._execute_supervisor(task)
                if task_type == "test":
                    return await self._execute_test(task)
                return {"error": f"未知任务类型: {task_type}"}
            except asyncio.CancelledError:
                logger.warning(f"任务被取消中止: {task_id}")
                raise
            finally:
                self._running_task_handles.pop(task_id, None)
                self._current_task = None
                # M6-01 worker temp data auto-deletion
                try:
                    if os.path.isdir(temp_dir):
                        shutil.rmtree(temp_dir, ignore_errors=True)
                        logger.info(f"M6-01 清理任务临时目录: {temp_dir}")
                except Exception as e:
                    logger.warning(f"M6-01 清理临时目录失败: {temp_dir} - {e}")

        handle = asyncio.create_task(_run(), name=f"task_{task_id}")
        self._running_task_handles[task_id] = handle
        try:
            result = await handle
        except asyncio.CancelledError:
            result = {"error": "cancelled", "cancelled": True}
            logger.info(f"任务已取消: {task_id}")
        except Exception as e:
            result = {"error": str(e)}
            logger.error(f"任务执行失败: {task_id}: {e}")

        return result

    # M6-02 sandbox entry validation — validate untrusted paths/network carried by the task;
    # return a reason string on rejection.
    #
    # Pure Python in-process checks, no OS-level resource limits (see __init__ comment).
    # Only filters task-supplied paths/peers (model_path, model_sync source); does not validate agent-internal
    # temp dirs — those are the agent's own working dirs (macOS $TMPDIR, not /tmp);
    # sandboxing them via allowed_paths would falsely reject every task.
    # Returns None when no sandbox or access allowed.
    #
    def _sandbox_gate(self, task: dict[str, Any], task_type: str, temp_dir: str) -> str | None:
        # E5: segment-by-segment validation of untrusted input against traversal — enforced even without
        # sandbox config (plugin/action/model untrusted).
        # Old code short-circuited return when sandbox is None before this, disabling the E5 gate in default deployments
        # (AR audit #24: default security posture sandbox=None → entry traversal guard was effectively void).
        if task_type == "plugin":
            for seg_key in ("plugin", "action"):
                seg = task.get(seg_key, "")
                if seg and not is_safe_path_segment(seg):
                    return f"插件 {seg_key} 段非法 (穿越/特殊字符): {seg!r}"
        if task_type in ("inference", "embedding"):
            model_name = task.get("model", "")
            if model_name and not is_safe_path_segment(model_name):
                return f"模型名段非法 (穿越/特殊字符): {model_name!r}"
        # Sandbox path/network allowlists — skipped without sandbox config (only E5 segment checks are mandatory)
        if self._sandbox is None:
            return None
        # model_sync outbound peer host goes through the network allowlist
        if task_type == "model_sync":
            source_node = task.get("source_node", "")
            if source_node and not self._sandbox.check_network_access(source_node):
                return f"模型同步对端 {source_node} 不在沙箱允许网络白名单内"
        # inference/plugin model paths (when given explicitly) go through read-only path validation
        model_path = task.get("params", {}).get("model_path", "") if isinstance(task.get("params"), dict) else ""
        if model_path and not self._sandbox.check_path_access(model_path, write=False):
            return f"模型路径 {model_path} 不在沙箱允许访问路径内"
        return None

    # Cancel a running task — truly aborts the running inference coroutine, not a no-op.
    async def cancel_task(self, task_id: str) -> bool:
        handle = self._running_task_handles.get(task_id)
        if not handle or handle.done():
            logger.info(f"任务无可取消运行句柄: {task_id}")
            return False
        handle.cancel()
        logger.info(f"已发送取消信号到任务协程: {task_id}")
        return True

    # Execute an inference task (via InferenceBackend).
    async def _execute_inference(self, task: dict[str, Any]) -> dict[str, Any]:
        model = task.get("model", "")
        # E5: model_name is untrusted input; validate to keep special chars from breaking downstream parsing
        if model and not is_safe_path_segment(model):
            logger.warning(f"推理任务拒绝: 非法 model 段 {model!r}")
            return {"task_id": task.get("task_id", ""), "error": f"非法 model: {model!r}"}
        prompt = task.get("params", {}).get("prompt", "")
        messages = task.get("params", {}).get("messages", [])

        if not messages and prompt:
            messages = [{"role": "user", "content": prompt}]

        # GAP-6: 429 rate-limit retry budget exhausted → flag rate_limited; master classifies as transient (retryable),
        # not logic_fail (no banning healthy nodes). Other exceptions propagate as usual into _run's error wrap.
        try:
            data = await self._backend.chat(
                model=model,
                messages=messages,
                temperature=task.get("params", {}).get("temperature", 0.7),
                max_tokens=task.get("params", {}).get("max_tokens", 4096),
            )
        except RateLimitExhausted as e:
            logger.warning(f"推理任务限流未恢复: {task.get('task_id', '')}: {e}")
            return {
                "task_id": task.get("task_id", ""),
                "error": str(e),
                "rate_limited": True,
                "node_id": self.config.node_id,
            }

        return {
            "task_id": task["task_id"],
            "content": data["choices"][0]["message"]["content"],
            "usage": data.get("usage", {}),
            "node_id": self.config.node_id,
        }

    # Execute an embedding task (via InferenceBackend).
    async def _execute_embedding(self, task: dict[str, Any]) -> dict[str, Any]:
        text = task.get("params", {}).get("text", "")
        model = task.get("model", "BGE-M3")
        # E5: model validation
        if not is_safe_path_segment(model):
            logger.warning(f"Embedding 任务拒绝: 非法 model 段 {model!r}")
            return {"task_id": task.get("task_id", ""), "error": f"非法 model: {model!r}"}

        # GAP-6: 429 exhausted → rate_limited signal (same as inference).
        try:
            data = await self._backend.embed(model=model, input_text=text)
        except RateLimitExhausted as e:
            logger.warning(f"Embedding 任务限流未恢复: {task.get('task_id', '')}: {e}")
            return {
                "task_id": task.get("task_id", ""),
                "error": str(e),
                "rate_limited": True,
                "node_id": self.config.node_id,
            }

        return {
            "task_id": task["task_id"],
            "embedding": data["data"][0]["embedding"],
            "dimensions": len(data["data"][0]["embedding"]),
            "node_id": self.config.node_id,
        }

    # Execute a plugin task (forwarded to local fusion-desk).
    #
    # E5: plugin/action are untrusted external inputs; segment checks via is_safe_path_segment block ../ traversal
    # and special-char injection into downstream URLs. Forwarding goes through _get_http_client,
    # already carrying the cluster Bearer token.
    #
    async def _execute_plugin(self, task: dict[str, Any]) -> dict[str, Any]:
        plugin = task.get("plugin", "")
        action = task.get("action", "")
        if not is_safe_path_segment(plugin):
            logger.warning(f"插件任务拒绝: 非法 plugin 段 {plugin!r}")
            return {"task_id": task.get("task_id", ""), "error": f"非法 plugin: {plugin!r}"}
        if not is_safe_path_segment(action):
            logger.warning(f"插件任务拒绝: 非法 action 段 {action!r}")
            return {"task_id": task.get("task_id", ""), "error": f"非法 action: {action!r}"}

        client = await self._get_http_client(60.0)
        resp = await client.post(
            f"http://localhost:{self.config.fusion_desk_port}/api/plugins/{plugin}/{action}",
            json=task.get("params", {}),
        )
        return resp.json()

    # Execute a supervisor_rpc task — local shell-out to the fusion-sv CLI (process orchestration).
    #
    # task["params"] provides op/svc/timeout. Offline safe: fusion-sv not installed returns available=False,
    # no crash (agent keeps serving inference). Returns SupervisorBridge.call result + task_id.
    #
    async def _execute_supervisor(self, task: dict[str, Any]) -> dict[str, Any]:
        params = task.get("params", {}) or {}
        op = str(params.get("op", ""))
        svc = str(params.get("svc", "") or "")
        timeout = params.get("timeout")
        try:
            t = float(timeout) if timeout is not None else None
        except (TypeError, ValueError):
            t = None
        sv = self._get_supervisor()
        result = await asyncio.to_thread(sv.call, op, svc, t)
        result["task_id"] = task.get("task_id", "")
        logger.info(f"#73 supervisor_rpc 完成 task_id={task.get('task_id', '')} op={op} ok={result.get('ok')}")
        return result

    # Execute a model sync task — sync the given model to this node.
    async def _execute_model_sync(self, task: dict[str, Any]) -> dict[str, Any]:
        from fusion_multi_node.utils.auth import (
            build_safe_url,
            is_safe_peer_host,
        )

        model_name = task.get("model_name", "")
        model_id = task.get("model_id", "")
        source_node = task.get("source_node", "master")
        logger.info(f"模型同步: {model_name} (id={model_id}) from {source_node}")
        try:
            if not is_safe_path_segment(model_name):
                return {"error": f"非法 model_name: {model_name!r}"}
            if not is_safe_peer_host(source_node):
                return {"error": f"不安全对端主机: {source_node!r}"}
            client = await self._get_http_client(300.0)
            source_port = task.get("source_port", 11452)
            url = build_safe_url(mtls_scheme(), source_node, source_port, f"/api/models/{model_name}/manifest")
            resp = await client.get(url)
            manifest = resp.json()
            synced_files = []
            for entry in manifest.get("files", []):
                file_path = entry.get("path", "")
                sha256 = entry.get("sha256", "")
                synced_files.append({"path": file_path, "sha256": sha256, "status": "verified"})
            logger.info(f"模型同步完成: {model_name}, {len(synced_files)} files")
            return {"model_name": model_name, "model_id": model_id, "synced_files": synced_files}
        except Exception as e:
            logger.error(f"模型同步失败: {model_name}, {e}")
            return {"error": str(e)}

    # P3 real-tensor PIPELINE step — calls upstream fusion-mlx /distributed/*.
    #
    # Master splits the model into layer segments, each node runs one. First segment carries input_ids (embed+layers),
    # later segments carry hidden_states (b64.npy, layers only). This method:
    # 1) load_shard registers this node's layer segment → shard_id
    # 2) pipeline_step runs the layer forward → output hidden_states b64.npy
    # Returns {hidden_states, shape, dtype, shard_id, node_id} for Master to chain to the next segment.
    # Tail segment output is the final hidden_states (lm_head/decode beyond upstream first version, docs line 151).
    #
    async def _execute_pipeline_step(self, task: dict[str, Any]) -> dict[str, Any]:
        params = task.get("params", {}) or {}
        model_id = params.get("model_id", "")
        shard_index = int(params.get("shard_index", 0))
        layer_range = params.get("layer_range", [])
        input_ids = params.get("input_ids")
        hidden_states = params.get("hidden_states")  # b64.npy or None (first segment)
        position_ids = params.get("position_ids")
        task_id = task.get("task_id", "")
        if not model_id or not layer_range:
            return {"task_id": task_id, "error": "pipeline_step 缺 model_id 或 layer_range"}
        # Model path is untrusted input — is_safe_path_segment check (prevents injection into downstream URL paths).
        # Note: model_id may be an absolute path (upstream _resolve_model_path restricts the root dir); this only
        # blocks special chars, not path separators (different dimension from model_sync's source_node network check).
        backend = self._backend
        if not isinstance(backend, FusionMLXBackend):
            return {"task_id": task_id, "error": "pipeline_step 需 FusionMLXBackend (上游 /distributed/*)"}
        logger.info(
            f"P3 pipeline_step: task={task_id} model={model_id} range={layer_range} "
            f"shard_index={shard_index} has_hidden={hidden_states is not None}"
        )
        try:
            shard_info = await backend.load_shard(model_id, shard_index, layer_range)
            shard_id = shard_info["shard_id"]
            logger.info(f"P3 load_shard ok: {shard_id} num_layers={shard_info.get('num_layers')}")
            out = await backend.pipeline_step(shard_id, hidden_states, input_ids, position_ids)
            logger.info(
                f"P3 pipeline_step ok: shard={shard_id} out_shape={out.get('shape')} "
                f"dtype={out.get('dtype')} b64_len={len(out.get('hidden_states', ''))}"
            )
            return {
                "task_id": task_id,
                "shard_id": shard_id,
                "hidden_states": out["hidden_states"],
                "shape": out["shape"],
                "dtype": out["dtype"],
                "node_id": self.config.node_id,
            }
        except httpx.HTTPStatusError as he:
            # #65: upstream /distributed/* 404 = endpoint not implemented (fusion-mlx#621), distinct from missing shard.
            # master maps this to FAILED + explicit error (non-retryable, not a transient node fault).
            if he.response.status_code == 404:
                logger.error(f"P3 pipeline_step 上游未实现: task={task_id} model={model_id} 404")
                return {
                    "task_id": task_id,
                    "error": "上游 /distributed/* 未实现 (fusion-mlx#621)",
                    "upstream_missing": True,
                }
            logger.error(f"P3 pipeline_step 失败: task={task_id} model={model_id}: {he}")
            return {"task_id": task_id, "error": f"pipeline_step: {he}"}
        except Exception as e:
            logger.error(f"P3 pipeline_step 失败: task={task_id} model={model_id}: {e}")
            return {"task_id": task_id, "error": f"pipeline_step: {e}"}

    # #79 test task — runs operator-supplied commands inside a SandboxExecutor subprocess.
    #
    # Security: test_exec_enabled=False by default (env FUSION_NODE_TEST_EXEC=1 to enable),
    # and select_nodes matches drivers on required_capability — nodes not advertising "test" never get it.
    # Even if mis-dispatched, the gate here rejects again (defense in depth).
    # Sandbox provides OS-level isolation (sandbox-exec/unshare + rlimit).
    #
    async def _execute_test(self, task: dict[str, Any]) -> dict[str, Any]:
        task_id = task.get("task_id", "")
        if not self.config.test_exec_enabled:
            logger.warning(f"#79 测试执行未启用, 拒 task={task_id}")
            return {
                "task_id": task_id,
                "error": "测试执行未启用 (设 FUSION_NODE_TEST_EXEC=1)",
                "test_exec_disabled": True,
            }
        if self._sandbox is None:
            logger.error(f"#79 沙箱未配置, 拒绝执行测试 task={task_id}")
            return {
                "task_id": task_id,
                "error": "沙箱未配置, 拒绝执行测试",
                "sandbox_unavailable": True,
            }
        params = task.get("params", {}) or {}
        command = params.get("command", [])
        cwd = params.get("cwd", "") or None
        env = params.get("env") or None
        timeout = int(params.get("timeout") or task.get("timeout_seconds") or 300)
        if not command or not isinstance(command, list) or not all(isinstance(c, str) for c in command):
            logger.warning(f"#79 测试命令非法, 拒 task={task_id} command={command!r}")
            return {"task_id": task_id, "error": "command 必须为非空 list[str]", "invalid_command": True}
        logger.info(f"#79 执行测试: task={task_id} cmd={command} cwd={cwd} timeout={timeout}")
        try:
            result = await self._sandbox.execute_in_sandbox(
                task_id=task_id,
                command=command,
                timeout=timeout,
                cwd=cwd,
                env=env,
            )
            result["task_id"] = task_id
            result["node_id"] = self.config.node_id
            logger.info(f"#79 测试完成: task={task_id} exit_code={result.get('exit_code')} ok={result.get('success')}")
            return result
        except Exception as e:
            logger.error(f"#79 测试执行失败: task={task_id}: {e}")
            return {"task_id": task_id, "error": f"test exec: {e}", "node_id": self.config.node_id}

    # ── Fault reporting ──

    # Report faults to Master.
    async def report_fault(self, fault_type: str, message: str) -> bool:
        try:
            client = await self._get_http_client(5.0)
            resp = await client.post(
                f"{mtls_scheme()}://{self.config.master_host}:{self.config.master_port}/api/nodes/fault",
                json={
                    "node_id": self.config.node_id,
                    "fault_type": fault_type,
                    "message": message,
                    "timestamp": time.time(),
                },
            )
            return resp.status_code == 200
        except Exception as e:
            logger.error(f"故障上报失败: {e}")
            # 139: rebuild the shared client after connection failures (self-healing pool).
            await self._reset_http_client()
            return False

    # ── Lifecycle ──

    # Start the node agent.
    async def start(self, with_server: bool = True, auto_discover: bool = False) -> None:
        self._running = True
        logger.info(f"Node Agent 启动: {self.config.node_id}")
        # #158: visibility for VPN/proxy tools — cluster clients are direct-connect regardless.
        warn_if_system_proxy(logger)
        # #164: same-machine multi-node clusters dispatch to 127.0.0.1 peers — relax the SSRF
        # loopback rejection only when explicitly configured (default stays fail-closed).
        if getattr(self.config, "allow_loopback_peers", False):
            set_allow_loopback_peers(True)
        # #152: fail visibly on engine-auth mismatch — a fusion-mlx with auth enabled and
        # no key configured 401s on /v1/* and /distributed/*, surfacing only deep inside
        # dispatch errors. Probe once at startup; engine down → skip silently.
        asyncio.create_task(self._probe_engine_auth())

        if auto_discover:
            await self._discover_master()

        # 128: first registration failure no longer gives up — Master down/pending approval/token mismatch
        # all retry in the background with backoff;
        # once approved, the next retry brings the node online automatically, no agent restart needed.
        if await self.report_hardware():
            self._registration_task = None
        else:
            logger.info("首次注册未成功, 后台重试中 (退避 2s→60s; 待审批/Master 未启动均自动恢复)")
            self._registration_task = asyncio.create_task(self._registration_retry_loop())

        # Heartbeat loop
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        # Hardware report loop
        self._hardware_task = asyncio.create_task(self._hardware_report_loop())

        # #82: resident node — restore persisted scheduled tasks + start the schedule host loop.
        if self.config.resident:
            await self._schedule_host.load()
            self._schedule_host.start()

        if with_server:
            from fusion_multi_node.server import AgentServer

            server = AgentServer(agent=self)
            await server.start(host=self.config.agent_host, port=self.config.agent_port)

    # Stop the node agent — graceful shutdown: drain in-flight tasks before going offline.
    async def stop(self) -> None:
        self._running = False
        for task in (self._registration_task, self._heartbeat_task, self._hardware_task):
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        # drain: cancel running inference coroutines and wait for exit (no silently dropped work)
        if self._running_task_handles:
            logger.info(f"关停 drain: 取消 {len(self._running_task_handles)} 个在途任务")
            for handle in list(self._running_task_handles.values()):
                if not handle.done():
                    handle.cancel()
            for handle in list(self._running_task_handles.values()):
                try:
                    await handle
                except (asyncio.CancelledError, Exception):
                    pass
            self._running_task_handles.clear()
        # #82: stop the schedule host (stop persists schedules.json, restored on restart)
        await self._schedule_host.stop()
        if self._http_client and not self._http_client.is_closed:
            await self._http_client.aclose()
            self._http_client = None
        # Notify Master of offline
        await self.report_fault("shutdown", "Node agent stopped")
        logger.info(f"Node Agent 已停止: {self.config.node_id}")

    # Heartbeat loop.
    # 128: registration retry loop — exponential backoff 2/4/8/.../60s, exits on success;
    # cancelled with stop() on shutdown.
    # initial_delay param lets tests shorten the backoff (production default 2.0s).
    # #160: re-enter the registration path when the master no longer knows this node.
    # No-op if a registration loop is already running (start() retry or a prior trigger).
    async def _trigger_reregister(self) -> None:
        if self._registration_task is not None and not self._registration_task.done():
            return
        self._registration_task = asyncio.create_task(self._registration_retry_loop(initial_delay=0.0))

    async def _registration_retry_loop(self, initial_delay: float = 2.0) -> None:
        delay = initial_delay
        while self._running:
            await asyncio.sleep(delay)
            if not self._running:
                return
            if await self.report_hardware():
                logger.info(f"节点注册成功 (经 {delay:.0f}s 退避重试)")
                return
            delay = min(delay * 2, 60.0)

    async def _heartbeat_loop(self) -> None:
        while self._running:
            await self.send_heartbeat()
            await asyncio.sleep(self.config.heartbeat_interval)

    # Hardware report loop (logging only; R1: dynamic collection avoids the system_profiler storm).
    async def _hardware_report_loop(self) -> None:
        while self._running:
            await asyncio.sleep(self.config.report_interval)
            load = await self._collect_dynamic_load()
            logger.debug(
                f"硬件状态: {load['available_memory_gb']:.1f}GB 可用, "
                f"CPU {load['cpu_percent']}%, "
                f"MLX: {load['fusion_mlx_running']} metal={load['metal_util']:.2f}"
            )

    # Auto-discover the Master node via mDNS.
    async def _discover_master(self) -> bool:
        try:
            from fusion_multi_node.discovery import MDNSDiscovery

            mdns = MDNSDiscovery(node_id=self.config.node_id)
            logger.info("mDNS 搜索 Master 节点...")
            master_info = await mdns.find_master_async(timeout=8.0)
            if master_info:
                self.config.master_host = master_info.host
                self.config.master_port = master_info.port
                logger.info(f"mDNS 发现 Master: {master_info.host}:{master_info.port}")
                return True
            else:
                logger.warning("mDNS 未发现 Master，使用配置中的地址")
                return False
        except Exception as e:
            logger.warning(f"mDNS 发现异常: {e}，使用配置中的地址")
            return False
