# P2-13 docker-compose resource limit validation — parse YAML and assert both services carry mem_limit/cpus +
# deploy.resources.limits.
#
# Does not need a docker daemon (CI has no docker); pure YAML parsing. yaml is a transitive dependency; skips if
# missing.

from __future__ import annotations

from pathlib import Path

import pytest

_COMPOSE = Path(__file__).resolve().parent.parent / "docker-compose.yml"


def _load_compose():
    yaml = pytest.importorskip("yaml")
    with open(_COMPOSE) as f:
        return yaml.safe_load(f)


def _assert_resource_limits(svc: dict, name: str) -> None:
    # P2-13: compose v2 fields — mem_limit + cpus must exist (env overrides the 4g/4 default).
    assert "mem_limit" in svc, f"{name} 缺 mem_limit (P2-13 资源上限)"
    assert "cpus" in svc, f"{name} 缺 cpus (P2-13 资源上限)"
    assert "${" in str(svc["mem_limit"]), f"{name} mem_limit 须 env 可覆盖"
    assert "${" in str(svc["cpus"]), f"{name} cpus 须 env 可覆盖"
    # P2-13: compose v3 spec — deploy.resources.limits.memory + cpus。
    deploy = svc.get("deploy", {})
    limits = deploy.get("resources", {}).get("limits", {})
    assert "memory" in limits, f"{name} 缺 deploy.resources.limits.memory"
    assert "cpus" in limits, f"{name} 缺 deploy.resources.limits.cpus"


def test_master_has_resource_limits():
    compose = _load_compose()
    master = compose["services"]["master"]
    _assert_resource_limits(master, "master")


def test_agent_has_resource_limits():
    compose = _load_compose()
    agent = compose["services"]["agent"]
    _assert_resource_limits(agent, "agent")


def test_resource_limits_default_values():
    # P2-13: default 4g/4 when env is unset (Apple Silicon M-series), consistent with .env.example.
    compose = _load_compose()
    for name in ("master", "agent"):
        svc = compose["services"][name]
        assert ":-" in str(svc["mem_limit"]), f"{name} mem_limit 须带默认值 :-4g"
        assert "4g" in str(svc["mem_limit"]), f"{name} mem_limit 默认须为 4g"


def test_env_example_documents_resource_vars():
    # P2-13: .env.example must document the resource cap env vars for operator tuning.
    env = (_COMPOSE.parent / ".env.example").read_text()
    assert "FUSION_MASTER_MEM_LIMIT" in env, ".env.example 缺 FUSION_MASTER_MEM_LIMIT"
    assert "FUSION_AGENT_MEM_LIMIT" in env, ".env.example 缺 FUSION_AGENT_MEM_LIMIT"
    assert "FUSION_MASTER_CPUS" in env, ".env.example 缺 FUSION_MASTER_CPUS"
    assert "FUSION_AGENT_CPUS" in env, ".env.example 缺 FUSION_AGENT_CPUS"


# v0.14.0 enterprise production env passthrough — mTLS / alerting / multi-tenant bootstrap injected via compose env
# (empty default = off).
_MTLS_ENV = (
    "FUSION_MTLS_ENABLED",
    "FUSION_MTLS_CA_CERT",
    "FUSION_MTLS_NODE_CERT",
    "FUSION_MTLS_NODE_KEY",
    "FUSION_MTLS_NODE_ID",
    "FUSION_MTLS_NODE_ROLE",
)


def test_compose_master_mtls_env_passthrough():
    # v0.14.0: the master service must pass through mTLS env (empty default = off; set explicitly in production).
    compose = _load_compose()
    env = compose["services"]["master"]["environment"]
    for key in _MTLS_ENV:
        assert key in env, f"master environment 缺 {key} (v0.14.0 mTLS 透传)"
    assert "FUSION_ALERT_WEBHOOK_URL" in env, "master environment 缺 FUSION_ALERT_WEBHOOK_URL"
    assert "FUSION_BOOTSTRAP_ADMIN" in env, "master environment 缺 FUSION_BOOTSTRAP_ADMIN"


def test_compose_agent_mtls_env_passthrough():
    # v0.14.0: the agent must also pass through mTLS env (cluster mutual auth, same CA as master).
    compose = _load_compose()
    env = compose["services"]["agent"]["environment"]
    for key in _MTLS_ENV:
        assert key in env, f"agent environment 缺 {key} (v0.14.0 mTLS 透传)"


def test_compose_mtls_env_default_empty():
    # v0.14.0: mTLS env must use :- empty defaults (off), not weak hardcoded values (fail-closed is guaranteed by
    # mtls.py, not by compose defaulting on).
    compose = _load_compose()
    for name in ("master", "agent"):
        env = compose["services"][name]["environment"]
        val = env["FUSION_MTLS_ENABLED"]
        assert ":-" in str(val), f"{name} FUSION_MTLS_ENABLED 须带 :- 空默认 (关)"


def test_compose_mtls_volume_mount():
    # v0.14.0: enabling mTLS requires cert mounts — volumes must include a read-only tls directory.
    compose = _load_compose()
    for name in ("master", "agent"):
        svc = compose["services"][name]
        vols = svc.get("volumes", [])
        assert any("/tls" in str(v) for v in vols), f"{name} 缺 /tls 卷挂载 (v0.14.0 mTLS 证书)"


def test_env_example_documents_mtls_and_alert():
    # v0.14.0: .env.example must document mTLS + alerting + bootstrap env (with comments guiding required production
    # settings).
    env = (_COMPOSE.parent / ".env.example").read_text()
    for key in _MTLS_ENV + ("FUSION_ALERT_WEBHOOK_URL", "FUSION_BOOTSTRAP_ADMIN"):
        assert key in env, f".env.example 缺 {key} (v0.14.0 企业生产文档)"


def test_plist_mtls_env_placeholders():
    # v0.14.0: the launchd plist template must contain mTLS/alert/token/bootstrap placeholders (rendered by start.sh
    # install-launchd).
    plist = (_COMPOSE.parent / "deploy" / "com.dahai80.fusion-multi-node.plist").read_text()
    for ph in (
        "@@MTLS_ENABLED@@",
        "@@MTLS_CA_CERT@@",
        "@@MTLS_NODE_CERT@@",
        "@@MTLS_NODE_KEY@@",
        "@@MTLS_NODE_ID@@",
        "@@MTLS_NODE_ROLE@@",
        "@@ALERT_WEBHOOK_URL@@",
        "@@CLUSTER_TOKEN@@",
        "@@BOOTSTRAP_ADMIN@@",
        "@@USERS_FILE@@",
    ):
        assert ph in plist, f"plist 模板缺占位符 {ph} (v0.14.0 env 透传)"


def test_startsh_renders_mtls_placeholders():
    # v0.14.0: the start.sh install-launchd sed must replace the new placeholders (read from env, empty default).
    startsh = (_COMPOSE.parent / "start.sh").read_text()
    for ph in (
        "@@MTLS_ENABLED@@",
        "@@MTLS_CA_CERT@@",
        "@@MTLS_NODE_CERT@@",
        "@@MTLS_NODE_KEY@@",
        "@@MTLS_NODE_ID@@",
        "@@MTLS_NODE_ROLE@@",
        "@@ALERT_WEBHOOK_URL@@",
        "@@CLUSTER_TOKEN@@",
        "@@BOOTSTRAP_ADMIN@@",
        "@@USERS_FILE@@",
    ):
        assert ph in startsh, f"start.sh 缺 sed 替换 {ph} (v0.14.0 env 透传)"
