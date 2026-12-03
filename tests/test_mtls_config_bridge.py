# v0.14.0 item 4 — mTLS config section -> env bridge + lazy is_enabled tests.
#
# Covers:
# - configure_from_config writes the security.mtls section back to env (enabled + cert paths).
# - env precedence: already-set non-empty env is not overridden by config (compat with legacy env-only deployments).
# - is_enabled lazy: reflects env immediately after config writes it (no import-time caching issue).
# - fail-closed: enabled=True but incomplete cert paths -> server_ssl_kwargs raises (no plaintext fallback).
# - Empty config section / missing get_mtls_config -> no-op, no raise.

from __future__ import annotations

import os

import pytest

from fusion_multi_node.config import ClusterConfig
from fusion_multi_node.security import mtls

_MTLS_ENVS = (
    "FUSION_MTLS_ENABLED",
    "FUSION_MTLS_CA_CERT",
    "FUSION_MTLS_NODE_CERT",
    "FUSION_MTLS_NODE_KEY",
    "FUSION_MTLS_NODE_ID",
    "FUSION_MTLS_NODE_ROLE",
)


@pytest.fixture(autouse=True)
def _snapshot_mtls_env():
    # configure_from_config writes env via raw os.environ[...]= (not monkeypatch),
    # and monkeypatch can only roll back its own setenv/delenv, not raw writes inside the SUT -> cross-test leakage
    # (mTLS-on leakage -> later real-bind tests take https and fail to bind for missing certs).
    # So each test snapshots + restores the whole mTLS env key set as a backstop for SUT raw writes.
    saved = {k: os.environ.get(k) for k in _MTLS_ENVS}
    for k in _MTLS_ENVS:
        os.environ.pop(k, None)
    try:
        yield
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


# Build a ClusterConfig with a security.mtls override (written to a tmp config.json).
def _cfg(**mtls_overrides):
    cfg = ClusterConfig()
    for k, v in mtls_overrides.items():
        cfg.set(f"security.mtls.{k}", v)
    return cfg


class TestMtlsConfigBridge:
    def test_disabled_by_default(self):
        assert mtls.is_enabled() is False
        assert mtls.server_ssl_kwargs() == {}
        assert mtls.client_kwargs() == {}

    def test_configure_writes_enabled_to_env(self):
        cfg = _cfg(enabled=True, ca_cert="/tls/ca.crt", node_cert="/tls/n.crt", node_key="/tls/n.key")
        mtls.configure_from_config(cfg)
        assert os.environ.get("FUSION_MTLS_ENABLED") == "1"
        assert mtls.is_enabled() is True
        assert os.environ.get("FUSION_MTLS_CA_CERT") == "/tls/ca.crt"
        assert os.environ.get("FUSION_MTLS_NODE_CERT") == "/tls/n.crt"
        assert os.environ.get("FUSION_MTLS_NODE_KEY") == "/tls/n.key"

    def test_env_priority_over_config(self, monkeypatch):
        # env already set non-empty -> config does not override (compat with legacy env-only deployments)
        monkeypatch.setenv("FUSION_MTLS_ENABLED", "0")
        monkeypatch.setenv("FUSION_MTLS_CA_CERT", "/env/ca.crt")
        cfg = _cfg(enabled=True, ca_cert="/config/ca.crt", node_cert="/config/n.crt", node_key="/config/n.key")
        mtls.configure_from_config(cfg)
        # env precedence: enabled keeps the env "0" (config True does not override)
        assert os.environ.get("FUSION_MTLS_ENABLED") == "0"
        assert os.environ.get("FUSION_MTLS_CA_CERT") == "/env/ca.crt"
        # Fields without env set are still written by config
        assert os.environ.get("FUSION_MTLS_NODE_CERT") == "/config/n.crt"

    def test_fail_closed_enabled_but_certs_missing(self):
        cfg = _cfg(enabled=True)  # No cert paths
        mtls.configure_from_config(cfg)
        assert mtls.is_enabled() is True
        # fail-closed: on but incomplete certs -> raise, no plaintext fallback (GAP-2 unchanged)
        with pytest.raises(RuntimeError, match="证书路径不全"):
            mtls.server_ssl_kwargs()
        with pytest.raises(RuntimeError, match="证书路径不全"):
            mtls.client_kwargs()

    def test_empty_config_section_noop(self):
        # config without an mtls section (empty dict) -> no-op, no raise, is_enabled unchanged
        cfg = ClusterConfig()
        # Default section has enabled=False
        mtls.configure_from_config(cfg)
        assert mtls.is_enabled() is False

    def test_no_get_mtls_config_method(self):
        # Passing an object without get_mtls_config -> no-op, no raise (hasattr guard)
        mtls.configure_from_config(object())  # type: ignore[arg-type]
        assert mtls.is_enabled() is False

    def test_cert_path_only_written_when_nonempty(self):
        # config cert paths empty string -> env not written (keeps old value/empty)
        cfg = _cfg(enabled=True, ca_cert="", node_cert="", node_key="")
        mtls.configure_from_config(cfg)
        assert os.environ.get("FUSION_MTLS_ENABLED") == "1"
        # Empty string does not write env
        assert os.environ.get("FUSION_MTLS_CA_CERT") is None

    def test_scheme_reflects_lazy_state(self):
        assert mtls.scheme() == "http"
        cfg = _cfg(enabled=True, ca_cert="/tls/ca.crt", node_cert="/tls/n.crt", node_key="/tls/n.key")
        mtls.configure_from_config(cfg)
        assert mtls.scheme() == "https"
