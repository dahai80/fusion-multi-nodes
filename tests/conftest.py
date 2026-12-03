# Test isolation — redirect HOME so no test touches real ~/.fusion.
#
# ClusterMaster/ClusterConfig/AgentConfig resolve persistence paths via
# Path.home() / ".fusion" / "multi-node" (tasks.json, election_state.json,
# config.json, .cluster_token). Without isolation, a test that leaves a
# non-terminal task (e.g. test_cancel_running_drains_queue → next-1 RUNNING)
# persists it to the real store; the next test that starts a master restores
# it, polluting active_tasks and breaking state-empty assertions (Rule 9:
# test passing for wrong reason). This autouse fixture gives every test a
# fresh throwaway HOME under tmp_path_factory, so the full suite is order-
# independent and leaves the operator's ~/.fusion untouched.

from __future__ import annotations

import os
from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def _isolated_home(tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch) -> None:
    # Capture the real HOME BEFORE redirecting — docker compose plugin lives
    # in real ~/.docker/cli-plugins (OrbStack symlinks); we link it into the
    # throwaway HOME below so the container E2E keeps working.
    real_home = Path(os.environ["HOME"])
    real_docker = real_home / ".docker"

    home = tmp_path_factory.mktemp("fmn_home")
    monkeypatch.setenv("HOME", str(home))
    # XDG fallback in case any helper consults it.
    monkeypatch.setenv("XDG_CONFIG_HOME", str(home / ".config"))
    # GAP-8 (re-audit 2026-08-26): permission enforcement defaults on (FUSION_PERMISSION_ENFORCE=1, zero-trust prod).
    # Existing http tests use AUTH_HEADERS (no X-Node-Id) → enforce mode would 403. Tests isolate in compat mode,
    # matching the old mTLS-off behavior (missing header allowed). test_mtls / test_agent_server permission cases
    # set FUSION_PERMISSION_ENFORCE=1 explicitly to verify enforce mode.
    monkeypatch.setenv("FUSION_PERMISSION_ENFORCE", "0")
    # Audit log goes to audit.log under the isolated HOME — no pollution of real ~/.fusion (same as token/tasks).
    monkeypatch.setenv("FUSION_AUDIT_LOG", str(home / ".fusion" / "multi-node" / "audit.log"))
    # GAP-8 (Phase F1): user token store isolation — no users.json under isolated HOME, load_user_store() returns None
    # → middleware uses plain cluster_token (single-tenant zero-config backward compat, existing tests unaffected).
    # Tests needing user tokens set FUSION_USERS_FILE to tmp explicitly. Clear BOOTSTRAP_ADMIN to avoid accidental
    # bootstrap.
    monkeypatch.delenv("FUSION_USERS_FILE", raising=False)
    monkeypatch.delenv("FUSION_BOOTSTRAP_ADMIN", raising=False)
    # Audit logger is a module-level singleton (first get_audit_logger caches the path). HOME/env change requires reset,
    # otherwise later tests reuse the first test's path (its tmp already destroyed) → write failure. Rebuild per test →
    # writes to this test's tmp.
    from fusion_multi_node.security.audit_log import reset_audit_logger

    reset_audit_logger()
    # Preserve docker CLI plugin discovery — redirecting HOME hides the real
    # ~/.docker, breaking docker compose (test_real_network_e2e.py). Link the
    # real ~/.docker into the throwaway HOME so ~/.fusion stays fully isolated
    # while docker compose keeps working.
    if real_docker.is_dir():
        (home / ".docker").symlink_to(real_docker)
    yield
