# Fusion-Multi-Node config management.

from __future__ import annotations

import copy
import json
import logging
import os
from pathlib import Path
from typing import Any

from ..agent import AgentConfig

logger = logging.getLogger(__name__)


# Config key type/range validation failure.
class ConfigValidationError(ValueError):
    pass


# Known config keys → validator functions. set() enforces type/range on known keys, stays lenient on unknown keys
# (tests/extensions).
def _validate_port(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigValidationError(f"端口须为整数, 得到 {type(value).__name__}: {value!r}")
    if not 1 <= value <= 65535:
        raise ConfigValidationError(f"端口须在 1-65535, 得到 {value}")
    return value


def _validate_positive_float(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigValidationError(f"须为数值, 得到 {type(value).__name__}: {value!r}")
    if not value > 0:
        raise ConfigValidationError(f"须为正数, 得到 {value}")
    return float(value)


def _validate_nonneg_float(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigValidationError(f"须为数值, 得到 {type(value).__name__}: {value!r}")
    if not value >= 0:
        raise ConfigValidationError(f"须为非负, 得到 {value}")
    return float(value)


def _validate_bool(value: Any) -> bool:
    if not isinstance(value, bool):
        raise ConfigValidationError(f"须为布尔, 得到 {type(value).__name__}: {value!r}")
    return value


def _validate_str(value: Any) -> str:
    if not isinstance(value, str):
        raise ConfigValidationError(f"须为字符串, 得到 {type(value).__name__}: {value!r}")
    return value


def _validate_nonneg_int(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigValidationError(f"须为整数, 得到 {type(value).__name__}: {value!r}")
    if value < 0:
        raise ConfigValidationError(f"须为非负整数, 得到 {value!r}")
    return value


_FIELD_VALIDATORS: dict[str, Any] = {
    "cluster.master_port": _validate_port,
    "cluster.discovery_port": _validate_port,
    "cluster.agent_port": _validate_port,
    "cluster.mcp_port": _validate_port,
    "cluster.heartbeat_timeout": _validate_positive_float,
    "cluster.heartbeat_interval": _validate_positive_float,
    "cluster.report_interval": _validate_positive_float,
    "cluster.master_host": _validate_str,
    #137: master listen bind address (empty = 127.0.0.1 fallback; 0.0.0.0 = LAN reachable).
    "cluster.bind_host": _validate_str,
    "cluster.name": _validate_str,
    "parallel.pipeline_timeout": _validate_positive_float,
    "parallel.data_parallel_timeout": _validate_positive_float,
    "parallel.caveman_compress": _validate_bool,
    "parallel.communication": _validate_str,
    "scheduling.tenant_max_concurrent": _validate_nonneg_int,
    "scheduling.max_pending_queue": _validate_nonneg_int,
    "scheduling.idempotency_ttl_seconds": _validate_nonneg_float,
    "drain.long_task_threshold_seconds": _validate_nonneg_float,
    "security.http_pii_scrub": _validate_bool,
    # #153: master rate-limit knobs (max 0 = disabled)
    "security.rate_limit_max_requests": _validate_nonneg_int,
    "security.rate_limit_window_seconds": _validate_nonneg_float,
    # #161: agent-side rate-limit knobs (max 0 = disabled)
    "security.agent_rate_limit_max_requests": _validate_nonneg_int,
    "security.agent_rate_limit_window_seconds": _validate_nonneg_float,
    # #164: loopback-peer allowance for same-machine clusters (see utils.auth)
    "security.allow_loopback_peers": _validate_bool,
    # #180: trusted identity headers for internal callers (gateway quota attribution)
    "security.trusted_identity_headers": _validate_bool,
    "security.mtls.enabled": _validate_bool,
    "security.mtls.ca_cert": _validate_str,
    "security.mtls.node_cert": _validate_str,
    "security.mtls.node_key": _validate_str,
    "security.mtls.node_id": _validate_str,
    "security.mtls.node_role": _validate_str,
    "network.http_limits.max_connections": _validate_nonneg_int,
    "network.http_limits.max_keepalive_connections": _validate_nonneg_int,
    "mlx.fusion_mlx_port": _validate_port,
    "mlx.fusion_kb_port": _validate_port,
    "mlx.fusion_desk_port": _validate_port,
    "mlx.model_hub_port": _validate_port,
    "mcp.token_budget": _validate_nonneg_float,
    "mcp.tool_timeout": _validate_positive_float,
    "mcp.enabled": _validate_bool,
    "observability.retention_hours": _validate_positive_float,
    "observability.alert_enabled": _validate_bool,
    "observability.log_level": _validate_str,
    "observability.persist": _validate_bool,
    "observability.alerts.webhook_url": _validate_str,
    "observability.alerts.webhook_timeout": _validate_positive_float,
}

SCHEMA_VERSION = 1


# Cluster-wide config management.
class ClusterConfig:
    DEFAULT_CONFIG = {
        "schema_version": SCHEMA_VERSION,
        "cluster": {
            "name": "fusion-cluster",
            "master_host": "127.0.0.1",
            #137: master listen bind address — empty = keep 127.0.0.1; multi-machine deployments set 0.0.0.0.
            # start.sh reads this key, so restart/supervisor hosting no longer depends on exporting
            # FUSION_MULTINODE_HOST each time.
            "bind_host": "",
            "master_port": 11452,
            "discovery_port": 11450,
            "agent_port": 11458,
            "mcp_port": 11446,
            "heartbeat_timeout": 15.0,
            "heartbeat_interval": 3.0,
            "report_interval": 15.0,
        },
        # #63/#65: node role config — agent registers with a role; master scheduling uses it for affinity.
        # worker (default, no special role) / general (general-purpose inference) / heavy (large-model/pipeline shard
        # affinity).
        "node": {
            "role": "general",
            #125: fixed node_id — empty = random node_{uuid8} at startup; set it for stability across restarts
            # (approvals/audits traceable).
            "node_id": "",
        },
        # P4 HA election — off by default (single Master, backward compatible); enable for multi-Master deployments.
        # peers = candidate Master node_id list; node_id = this Master's identity in the election cluster.
        # Note: the election vote transport (in-cluster /api/vote endpoint) is not implemented; live single-Master has
        # no HA.
        "ha": {
            "enabled": False,
            "node_id": "",
            "priority": 0,
            "peers": [],
            # P1-17: leader→standby full-state sync interval (seconds). 5s→2s reduces lag, balances load.
            "state_sync_interval": 2.0,
            # #63: HA mode — "standby" (default, elected single leader dispatches; standby returns 503) |
            # "active-active"
            # (both masters dispatch, bidirectional peer sync + owner-wins convergence, no election). Default standby
            # for backward compat.
            "mode": "standby",
        },
        "parallel": {
            "default_mode": "pipeline",
            "pipeline_timeout": 300.0,
            "data_parallel_timeout": 120.0,
            "caveman_compress": True,
            "communication": "auto",
            # #65: pipeline parallelism switch. Default False — upstream fusion-mlx /distributed/* is unimplemented
            # (#621); enabling requires upstream to land. With False, submit mode=pipeline is rejected early with 400
            # (explicit error, no downstream 404).
            "pipeline_enabled": False,
            # #65: pipeline shards are only dispatched to nodes carrying these roles (reuses #63 node.role).
            "pipeline_shard_roles": ["heavy"],
        },
        # P1-H multi-tenant scheduling — max concurrent running tasks per tenant (excess enters the priority queue, not
        # rejected).
        # 0 = unlimited. High-priority tasks (larger priority value) claim idle nodes first while queued.
        "scheduling": {
            "tenant_max_concurrent": 4,
            # P1-19: priority queue length cap — when full, submit refuses to enqueue (503 cluster queue full).
            # 0 = unlimited (backward compatible); default 1000 prevents overload pile-up.
            "max_pending_queue": 1000,
            # #71: X-Idempotency-Key TTL seconds — an expired key re-used creates a new task. Default 86400 (1 day).
            "idempotency_ttl_seconds": 86400,
        },
        # #69: cluster drain — long-task threshold (seconds); in-flight tasks exceeding it are flagged long_task_active,
        # and --wait times out based on it (MVP refuse-long, no checkpoint migration).
        "drain": {
            "long_task_threshold_seconds": 300,
        },
        # P1-13: httpx connection pool limits — explicit max_connections/max_keepalive for the Master dispatch/sync HTTP
        # client.
        # 0 = unlimited (httpx default). Defaults sized for the cluster: max_connections=100, max_keepalive=20.
        "network": {
            "http_limits": {
                "max_connections": 100,
                "max_keepalive_connections": 20,
            },
        },
        "mlx": {
            #130: fusion-mlx actually defaults to port 11434 (monorepo fixed core port); 11432 is fusion-gateway.
            "fusion_mlx_port": 11434,
            "fusion_mlx_api_key": "",
            "fusion_kb_port": 11434,
            "fusion_desk_port": 9000,
            "model_hub_port": 11435,
        },
        # P1-3 (audit §3.7): optional PII scrubbing on HTTP dispatch/chat proxy/warm_cache paths.
        # Default False — trusted LAN keeps plain text (zero performance cost); cross-untrusted-network segments require
        # it + mTLS.
        # When on, DataScrubber.scrub applies to dispatch payload prompt/messages + chat proxy + warm_cache prompt.
        "security": {
            "http_pii_scrub": False,
            # #153: master global per-IP rate limit (InMemoryRateLimiter) — 120 req/60s sized for
            # cluster-internal traffic; benchmark/batch clients via /v1/chat/completions trip 429
            # at that default, so expose the knob (0 disables the limit entirely).
            "rate_limit_max_requests": 120,
            "rate_limit_window_seconds": 60.0,
            # #161: agent-side mirror of the master knob — all master-dispatched traffic arrives
            # from a single client IP (the master), so bursty fan-out/load tests exhaust 30/min.
            # 0 disables the limit entirely.
            "agent_rate_limit_max_requests": 30,
            "agent_rate_limit_window_seconds": 60.0,
            # #164: allow loopback peers (127.0.0.0/8, ::1, "localhost") through the outbound SSRF
            # guard — needed for same-machine multi-node clusters where all nodes register on
            # 127.0.0.1. Default off (fail-closed unchanged).
            "allow_loopback_peers": False,
            # #180: trust the X-Fusion-Tenant identity header on cluster-token calls to
            # /v1/chat/completions for per-tenant quota attribution. Default off — cluster-token
            # calls keep unlimited quota (backward compat). ON = strict: internal chat calls must
            # carry a valid X-Fusion-Tenant or are rejected 403 (no accidental quota bypass).
            "trusted_identity_headers": False,
            # v0.14.0 item 4: mTLS node mutual-trust config section (default off; enterprise production must enable
            # explicitly).
            # At startup mtls.configure_from_config() writes this section back to env (env-first for backward compat
            # with old deployments).
            # enabled=True but incomplete cert paths → fail-closed raise (no plain-text fallback, GAP-2 unchanged).
            "mtls": {
                "enabled": False,
                "ca_cert": "",
                "node_cert": "",
                "node_key": "",
                "node_id": "",
                "node_role": "master",
            },
        },
        "mcp": {
            "enabled": True,
            "token_budget": 10_000_000,
            "tool_timeout": 60.0,
        },
        # #84 Cluster-side shared session store — on-disk directory for agent-studio cross-node resume
        # transcripts/checkpoints.
        # Empty = default ~/.fusion/multi-node/session-store (env FUSION_MULTINODE_SESSION_STORE_DIR overrides).
        "session_store": {
            "dir": "",
        },
        "observability": {
            "retention_hours": 24.0,
            "alert_enabled": True,
            "log_level": "info",
            # v0.14.0 item 2: observability deque persistence (default on — enterprise production needs
            # metrics/alerts/logs to survive restarts).
            # save()/load() persist to ~/.fusion/multi-node/observability.jsonl, capped at the most recent N entries.
            # _cleanup_loop saves periodically (300s) to prevent a crash from losing data after stop.
            "persist": True,
            # v0.14.0 item 3: alert outbound webhook config section (default empty = off, in-memory deque only).
            # Non-empty → _register_alert_webhook registers a fire-and-forget POST (env-first for backward compat with
            # old deployments).
            "alerts": {
                "webhook_url": "",
                "webhook_timeout": 10.0,
            },
        },
    }

    def __init__(self, config_path: str = ""):
        self.config_path = config_path or str(Path.home() / ".fusion" / "multi-node" / "config.json")
        self._data: dict[str, Any] = {}
        self.load()
        #130: declare the config source at startup — first step in diagnosing
        # "config edits not applied / two machines disagree".
        logger.info(f"配置已加载: {self.config_path}")

    # Old port → current default port map (auto migration)
    _STALE_PORT_MAP = {
        9753: 11452,  # master
        9754: 11450,  # discovery
        9755: 11458,  # agent (pre-v0.6.5)
        9756: 11446,  # mcp
        8000: 11432,  # fusion_mlx (old misused value)
        11445: 11458,  # agent (pre-v0.8.0 default, collided with fusion-comfyui, moved out via issue #19)
        11432: 11434,  # fusion_mlx (#130: 11432 is the fusion-gateway port, fusion-mlx is actually 11434)
    }
    # Port keys → expected defaults (used to verify migration results)
    _PORT_KEYS = {
        "cluster.master_port": 11452,
        "cluster.discovery_port": 11450,
        "cluster.agent_port": 11458,
        "cluster.mcp_port": 11446,
        "mlx.fusion_mlx_port": 11434,
    }

    # Load config.
    def load(self) -> None:
        path = Path(self.config_path)
        if path.exists():
            try:
                with open(path) as f:
                    user_config = json.load(f)
                # Merge over defaults (deep copy, prevents set() polluting the class-level DEFAULT_CONFIG)
                self._data = self._merge(self.DEFAULT_CONFIG, user_config)
            except Exception as e:
                logger.error(f"加载配置失败: {e}")
                self._data = copy.deepcopy(self.DEFAULT_CONFIG)
        else:
            self._data = copy.deepcopy(self.DEFAULT_CONFIG)
            self.save()
        # E4: validate persisted known keys, revert dirty values to defaults (intercept at the config layer so dirty
        # config
        # never survives to a downstream startup crash point)
        if self._validate_and_repair():
            self.save()
            logger.warning("配置含非法已知键, 已回退默认并落盘 (%s)", self.config_path)
        # Auto-migrate pre-v0.6.5 ports + clean up test-residue fields
        if self._migrate_stale_ports():
            self.save()
            logger.warning("配置已自动迁移 v0.6.5 旧端口到当前默认（%s）", self.config_path)

    # E4: validate all known keys, revert dirty values to the matching DEFAULT_CONFIG default. Returns whether a repair
    # happened.
    def _validate_and_repair(self) -> bool:
        repaired = False
        for key, validator in _FIELD_VALIDATORS.items():
            cur = self.get(key)
            if cur is None:
                continue
            try:
                validator(cur)
            except ConfigValidationError as e:
                default_val = self._default_value(key)
                logger.error(f"配置 {key} 非法 ({e}), 回退默认 {default_val!r}")
                self._write_nested(key, default_val)
                repaired = True
        return repaired

    def _default_value(self, key: str) -> Any:
        parts = key.split(".")
        cur = self.DEFAULT_CONFIG
        for part in parts:
            cur = cur.get(part) if isinstance(cur, dict) else None
        return cur

    def _write_nested(self, key: str, value: Any) -> None:
        parts = key.split(".")
        data = self._data
        for part in parts[:-1]:
            if part not in data:
                data[part] = {}
            data = data[part]
        data[parts[-1]] = value

    # Detect and migrate old ports; clean up test-residue fields under cluster. Returns whether anything changed.
    def _migrate_stale_ports(self) -> bool:
        changed = False
        cluster = self._data.get("cluster")
        if isinstance(cluster, dict):
            for key, default_val in self._PORT_KEYS.items():
                parts = key.split(".")
                cur = self._data
                for p in parts[:-1]:
                    cur = cur.get(p) if isinstance(cur, dict) else None
                if isinstance(cur, dict):
                    val = cur.get(parts[-1])
                    if val in self._STALE_PORT_MAP:
                        cur[parts[-1]] = self._STALE_PORT_MAP[val]
                        changed = True
            # master_host 0.0.0.0 → 127.0.0.1 (default to binding localhost, avoid external exposure)
            host = cluster.get("master_host")
            if host == "0.0.0.0":
                cluster["master_host"] = "127.0.0.1"
                changed = True
            # Clean up test-residue fields (custom_field / nested etc.)
            for stale_key in list(cluster.keys()):
                if stale_key not in self.DEFAULT_CONFIG["cluster"] and stale_key in ("custom_field", "nested"):
                    del cluster[stale_key]
                    changed = True
        return changed

    # Save config — atomic write: temp + os.replace, prevents truncation on mid-write crashes.
    def save(self) -> None:
        path = Path(self.config_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(path.parent, 0o700)
        except OSError:
            pass
        tmp = path.with_suffix(path.suffix + ".tmp")
        with open(tmp, "w") as f:
            json.dump(self._data, f, indent=2, ensure_ascii=False)
            f.flush()
            os.fsync(f.fileno())
        try:
            os.chmod(tmp, 0o600)
        except OSError:
            pass
        os.replace(tmp, path)

    # Get a config value.
    def get(self, key: str, default: Any = None) -> Any:
        parts = key.split(".")
        data = self._data
        for part in parts:
            if isinstance(data, dict):
                data = data.get(part)
            else:
                return default
        return data if data is not None else default

    # E4: enforce type/range validation on known keys; unknown keys pass through leniently (extensions/tests). Returns
    # the validated value.
    def _validate_field(self, key: str, value: Any) -> Any:
        validator = _FIELD_VALIDATORS.get(key)
        if validator is None:
            return value
        return validator(value)

    # Set a config value (single key, persisted immediately after write).
    #
    # Known keys are validated via _FIELD_VALIDATORS; dirty values raise ConfigValidationError and are not persisted.
    # Unknown keys pass through leniently. Use set_many for batch updates (single persist, avoids write amplification).
    #
    def set(self, key: str, value: Any) -> None:
        value = self._validate_field(key, value)
        parts = key.split(".")
        data = self._data
        for part in parts[:-1]:
            if part not in data:
                data[part] = {}
            data = data[part]
        data[parts[-1]] = value
        self.save()

    # E4: batch set (validate all keys, then a single persist — avoids the write amplification and tmp-file races of
    # frequent set calls).
    def set_many(self, items: dict[str, Any]) -> None:
        validated: dict[str, Any] = {}
        for key, value in items.items():
            validated[key] = self._validate_field(key, value)
        for key, value in validated.items():
            parts = key.split(".")
            data = self._data
            for part in parts[:-1]:
                if part not in data:
                    data[part] = {}
                data = data[part]
            data[parts[-1]] = value
        self.save()

    # Recursively merge dicts (deep-copies base, preventing shared nested references from polluting DEFAULT_CONFIG).
    def _merge(self, base: dict, override: dict) -> dict:
        result = copy.deepcopy(base)
        for key, value in override.items():
            if key in result and isinstance(result[key], dict) and isinstance(value, dict):
                result[key] = self._merge(result[key], value)
            else:
                result[key] = value
        return result

    # Convert to NodeAgent config.
    def to_node_agent_config(self) -> AgentConfig:
        return AgentConfig(
            master_host=self.get("cluster.master_host"),
            master_port=self.get("cluster.master_port"),
            agent_port=self.get("cluster.agent_port"),
            fusion_desk_port=self.get("mlx.fusion_desk_port"),
            fusion_mlx_port=self.get("mlx.fusion_mlx_port"),
            fusion_mlx_api_key=self.get("mlx.fusion_mlx_api_key", ""),
            # #161: agent-side rate-limit knobs (config.json security section)
            rate_limit_max_requests=int(self.get("security.agent_rate_limit_max_requests", 30)),
            rate_limit_window_seconds=float(self.get("security.agent_rate_limit_window_seconds", 60.0)),
            # #164: loopback-peer allowance propagated to the agent process (same-machine clusters)
            allow_loopback_peers=bool(self.get("security.allow_loopback_peers", False)),
            heartbeat_interval=float(self.get("cluster.heartbeat_interval", 3.0)),
            report_interval=float(self.get("cluster.report_interval", 15.0)),
            node_role=self.get("node.role", "general"),
            # 125: map config.json node.node_id into AgentConfig (was always empty → a random id per startup).
            node_id=self.get("node.node_id", ""),
        )

    # P4 HA election config — consumed by ClusterMaster.start(ha_config=...).
    #
    # #63: ha.mode — "standby" (elected single leader) | "active-active" (both masters dispatch, no election).
    #
    def get_ha_config(self) -> dict[str, Any]:
        return {
            "enabled": bool(self.get("ha.enabled", False)),
            "node_id": self.get("ha.node_id", ""),
            "priority": int(self.get("ha.priority", 0)),
            "peers": self.get("ha.peers", []) or [],
            "mode": self.get("ha.mode", "standby"),
            "state_sync_interval": float(self.get("ha.state_sync_interval", 2.0)),
        }

    # v0.14.0 item 4: mTLS config section — consumed by mtls.configure_from_config().
    def get_mtls_config(self) -> dict[str, Any]:
        return {
            "enabled": bool(self.get("security.mtls.enabled", False)),
            "ca_cert": self.get("security.mtls.ca_cert", ""),
            "node_cert": self.get("security.mtls.node_cert", ""),
            "node_key": self.get("security.mtls.node_key", ""),
            "node_id": self.get("security.mtls.node_id", ""),
            "node_role": self.get("security.mtls.node_role", "master"),
        }

    # v0.14.0 item 3: alert webhook config section — consumed by _register_alert_webhook.
    def get_alert_webhook_config(self) -> dict[str, Any]:
        return {
            "webhook_url": self.get("observability.alerts.webhook_url", ""),
            "webhook_timeout": float(self.get("observability.alerts.webhook_timeout", 10.0)),
        }
