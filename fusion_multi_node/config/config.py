# Fusion-Multi-Node 配置管理。

from __future__ import annotations

import copy
import json
import logging
import os
from pathlib import Path
from typing import Any

from ..agent import AgentConfig

logger = logging.getLogger(__name__)


# 配置项类型/范围校验失败。
class ConfigValidationError(ValueError):
    pass


# 已知配置键 → 校验函数。set() 对已知键强制类型/范围, 对未知键保持宽松 (兼容测试/扩展)。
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
    #137: master 监听绑定地址 (空=127.0.0.1 回退; 0.0.0.0 = LAN 可连)。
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


# 集群全局配置管理。
class ClusterConfig:
    DEFAULT_CONFIG = {
        "schema_version": SCHEMA_VERSION,
        "cluster": {
            "name": "fusion-cluster",
            "master_host": "127.0.0.1",
            #137: master 监听绑定地址 — 空串 = 沿用 127.0.0.1; 多机部署设 0.0.0.0,
            # start.sh 读此键, 重启/supervisor 托管不再依赖每次导 FUSION_MULTINODE_HOST。
            "bind_host": "",
            "master_port": 11452,
            "discovery_port": 11450,
            "agent_port": 11458,
            "mcp_port": 11446,
            "heartbeat_timeout": 15.0,
            "heartbeat_interval": 3.0,
            "report_interval": 15.0,
        },
        # #63/#65: 节点角色配置 — agent 注册时带 role, master 调度据此亲和。
        # worker(默认, 无特殊角色) / general(通用推理) / heavy(大模型/pipeline shard 亲和)。
        "node": {
            "role": "general",
            #125: 固定 node_id — 留空 = 启动时随机 node_{uuid8}; 填写则跨重启稳定 (审批/审计可追踪)。
            "node_id": "",
        },
        # P4 HA 选举 — 默认关闭 (单 Master, 向后兼容); 多 Master 部署开启。
        # peers = 候选 Master node_id 列表; node_id = 本 Master 在选举集群中的标识。
        # 注意: 选举投票传输层 (集群内 /api/vote 端点) 尚未实现, 现网单 Master 无 HA。
        "ha": {
            "enabled": False,
            "node_id": "",
            "priority": 0,
            "peers": [],
            # P1-17: leader→standby 全状态同步周期 (秒)。5s→2s 减滞后, 平衡负载。
            "state_sync_interval": 2.0,
            # #63: HA 模式 — "standby"(默认, 选举单 leader 派发 standby 503) | "active-active"
            # (双主均派发, 双向 peer 同步 + owner-wins 收敛, 无选举)。默认 standby 向后兼容。
            "mode": "standby",
        },
        "parallel": {
            "default_mode": "pipeline",
            "pipeline_timeout": 300.0,
            "data_parallel_timeout": 120.0,
            "caveman_compress": True,
            "communication": "auto",
            # #65: pipeline 并行开关。默认 False — 上游 fusion-mlx /distributed/* 未实现
            # (#621), 启用须上游落地。False 时 submit mode=pipeline 早拒 400 (明确报错,
            # 不走下游 404)。
            "pipeline_enabled": False,
            # #65: pipeline shard 只派发到具备这些角色的节点 (复用 #63 node.role)。
            "pipeline_shard_roles": ["heavy"],
        },
        # P1-H 多租户调度 — 每租户最大并发运行任务数 (超额入优先级队列, 非拒绝)。
        # 0 = 不限。高优先级任务 (priority 数值大) 排队时优先获得空闲节点。
        "scheduling": {
            "tenant_max_concurrent": 4,
            # P1-19: 优先级队列长度上限 — 满则 submit 拒入队 (503 集群队列已满)。
            # 0 = 不限 (向后兼容旧行为); 默认 1000 防过载堆积。
            "max_pending_queue": 1000,
            # #71: X-Idempotency-Key 幂等键存活秒 — 过期键复用即新建任务。默认 86400 (1 天)。
            "idempotency_ttl_seconds": 86400,
        },
        # #69: cluster drain — 长任务阈值 (秒), timeout 超此的在途任务标记 long_task_active,
        # --wait 据此超时 (MVP refuse-long, 不做 checkpoint 迁移)。
        "drain": {
            "long_task_threshold_seconds": 300,
        },
        # P1-13: httpx 连接池限制 — Master 派发/同步 HTTP client 显式 max_connections/max_keepalive。
        # 0 = 不限 (httpx 默认)。默认按集群规模: max_connections=100, max_keepalive=20。
        "network": {
            "http_limits": {
                "max_connections": 100,
                "max_keepalive_connections": 20,
            },
        },
        "mlx": {
            #130: fusion-mlx 实际默认端口 11434 (monorepo 固定核心端口); 11432 是 fusion-gateway。
            "fusion_mlx_port": 11434,
            "fusion_mlx_api_key": "",
            "fusion_kb_port": 11434,
            "fusion_desk_port": 9000,
            "model_hub_port": 11435,
        },
        # P1-3 (审计 §3.7): HTTP 派发/chat 代理/warm_cache 路径 PII 可选脱敏。
        # 默认 False — LAN 可信保留明文 (零性能损耗); 跨不可信网络段须开 + mTLS。
        # 开启时 DataScrubber.scrub 应用于 dispatch payload prompt/messages + chat 代理 + warm_cache prompt。
        "security": {
            "http_pii_scrub": False,
            # v0.14.0 item 4: mTLS 节点互信配置段 (默认关, 企业生产须显式开)。
            # 启动时 mtls.configure_from_config() 把本段写回 env (env 优先兼容旧部署)。
            # enabled=True 但证书路径不全 → fail-closed raise (不回退明文, GAP-2 不变)。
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
        # #84 集群侧共享会话存储 — agent-studio 跨节点 resume 的 transcript/checkpoint 落盘目录。
        # 空 = 默认 ~/.fusion/multi-node/session-store (env FUSION_MULTINODE_SESSION_STORE_DIR 覆盖)。
        "session_store": {
            "dir": "",
        },
        "observability": {
            "retention_hours": 24.0,
            "alert_enabled": True,
            "log_level": "info",
            # v0.14.0 item 2: 可观测 deque 持久化 (默认开 — 企业生产需跨重启保留指标/告警/日志)。
            # save()/load() 落盘 ~/.fusion/multi-node/observability.jsonl, 限最近 N 条。
            # _cleanup_loop 周期 save (300s) 防崩溃丢 stop 后数据。
            "persist": True,
            # v0.14.0 item 3: 告警出站 webhook 配置段 (默认空串 = 关, 仅留内存 deque)。
            # 非空则 _register_alert_webhook 注册 fire-and-forget POST (env 优先兼容旧部署)。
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
        #130: 启动即声明配置来源 — 排查 "改了 config 不生效/两机配置不一致" 第一步。
        logger.info(f"配置已加载: {self.config_path}")

    # 旧端口 → 当前默认端口映射（自动迁移）
    _STALE_PORT_MAP = {
        9753: 11452,  # master
        9754: 11450,  # discovery
        9755: 11458,  # agent (v0.6.5 旧)
        9756: 11446,  # mcp
        8000: 11432,  # fusion_mlx（旧误用值）
        11445: 11458,  # agent (v0.8.0 前默认, 与 fusion-comfyui 撞, issue #19 迁出)
        11432: 11434,  # fusion_mlx (#130: 11432 是 fusion-gateway 端口, fusion-mlx 实际 11434)
    }
    # 端口键 → 期望默认值（用于校验迁移结果）
    _PORT_KEYS = {
        "cluster.master_port": 11452,
        "cluster.discovery_port": 11450,
        "cluster.agent_port": 11458,
        "cluster.mcp_port": 11446,
        "mlx.fusion_mlx_port": 11434,
    }

    # 加载配置。
    def load(self) -> None:
        path = Path(self.config_path)
        if path.exists():
            try:
                with open(path) as f:
                    user_config = json.load(f)
                # 合并默认配置（深拷贝，避免 set() 污染类级 DEFAULT_CONFIG）
                self._data = self._merge(self.DEFAULT_CONFIG, user_config)
            except Exception as e:
                logger.error(f"加载配置失败: {e}")
                self._data = copy.deepcopy(self.DEFAULT_CONFIG)
        else:
            self._data = copy.deepcopy(self.DEFAULT_CONFIG)
            self.save()
        # E4: 校验落盘的已知键, 脏值回退默认 (在配置层拦, 不让脏配置活到下游启动崩溃点)
        if self._validate_and_repair():
            self.save()
            logger.warning("配置含非法已知键, 已回退默认并落盘 (%s)", self.config_path)
        # 自动迁移 v0.6.5 旧端口 + 清理测试残留字段
        if self._migrate_stale_ports():
            self.save()
            logger.warning("配置已自动迁移 v0.6.5 旧端口到当前默认（%s）", self.config_path)

    # E4: 校验所有已知键, 脏值回退 DEFAULT_CONFIG 对应默认。返回是否发生修复。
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

    # 检测并迁移旧端口；清理 cluster 下的测试残留字段。返回是否发生变更。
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
            # master_host 0.0.0.0 → 127.0.0.1（默认绑定本机，避免外部暴露）
            host = cluster.get("master_host")
            if host == "0.0.0.0":
                cluster["master_host"] = "127.0.0.1"
                changed = True
            # 清理测试残留字段（custom_field / nested 等）
            for stale_key in list(cluster.keys()):
                if stale_key not in self.DEFAULT_CONFIG["cluster"] and stale_key in ("custom_field", "nested"):
                    del cluster[stale_key]
                    changed = True
        return changed

    # 保存配置 — 原子写: temp + os.replace, 防崩溃中途截断。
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

    # 获取配置项。
    def get(self, key: str, default: Any = None) -> Any:
        parts = key.split(".")
        data = self._data
        for part in parts:
            if isinstance(data, dict):
                data = data.get(part)
            else:
                return default
        return data if data is not None else default

    # E4: 已知键强制类型/范围校验; 未知键宽松放行 (兼容扩展/测试)。返回校验后值。
    def _validate_field(self, key: str, value: Any) -> Any:
        validator = _FIELD_VALIDATORS.get(key)
        if validator is None:
            return value
        return validator(value)

    # 设置配置项 (单键, 写后即落盘)。
    #
    # 已知键经 _FIELD_VALIDATORS 校验, 脏值抛 ConfigValidationError 不落盘;
    # 未知键宽松放行。批量更新用 set_many (单次落盘, 避免写放大)。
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

    # E4: 批量设置 (校验全部键后单次落盘, 避免高频 set 的写放大 + tmp 文件竞争)。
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

    # 递归合并字典（深拷贝 base，避免共享嵌套引用污染 DEFAULT_CONFIG）。
    def _merge(self, base: dict, override: dict) -> dict:
        result = copy.deepcopy(base)
        for key, value in override.items():
            if key in result and isinstance(result[key], dict) and isinstance(value, dict):
                result[key] = self._merge(result[key], value)
            else:
                result[key] = value
        return result

    # 转换为 NodeAgent 配置。
    def to_node_agent_config(self) -> AgentConfig:
        return AgentConfig(
            master_host=self.get("cluster.master_host"),
            master_port=self.get("cluster.master_port"),
            agent_port=self.get("cluster.agent_port"),
            fusion_desk_port=self.get("mlx.fusion_desk_port"),
            fusion_mlx_port=self.get("mlx.fusion_mlx_port"),
            fusion_mlx_api_key=self.get("mlx.fusion_mlx_api_key", ""),
            heartbeat_interval=float(self.get("cluster.heartbeat_interval", 3.0)),
            report_interval=float(self.get("cluster.report_interval", 15.0)),
            node_role=self.get("node.role", "general"),
            #125: config.json node.node_id 映射到 AgentConfig (原恒空 → 每次启动随机 id)。
            node_id=self.get("node.node_id", ""),
        )

    # P4 HA 选举配置 — 供 ClusterMaster.start(ha_config=...) 消费。
    #
    # #63: ha.mode — "standby"(选举单 leader) | "active-active"(双主均派发, 无选举)。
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

    # v0.14.0 item 4: mTLS 配置段 — 供 mtls.configure_from_config() 消费。
    def get_mtls_config(self) -> dict[str, Any]:
        return {
            "enabled": bool(self.get("security.mtls.enabled", False)),
            "ca_cert": self.get("security.mtls.ca_cert", ""),
            "node_cert": self.get("security.mtls.node_cert", ""),
            "node_key": self.get("security.mtls.node_key", ""),
            "node_id": self.get("security.mtls.node_id", ""),
            "node_role": self.get("security.mtls.node_role", "master"),
        }

    # v0.14.0 item 3: 告警 webhook 配置段 — 供 _register_alert_webhook 消费。
    def get_alert_webhook_config(self) -> dict[str, Any]:
        return {
            "webhook_url": self.get("observability.alerts.webhook_url", ""),
            "webhook_timeout": float(self.get("observability.alerts.webhook_timeout", 10.0)),
        }
