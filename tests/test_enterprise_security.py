# GAP-2 / GAP-8 enterprise security fix tests (re-audit 2026-08-26).
#
# Covers:
# - GAP-2 mTLS fail-closed: enabled but incomplete certs -> raise, no silent plaintext fallback.
# - GAP-8 audit log: security actions (auth failure / permission denial / register / approve / task submit) are written
# as JSONL with complete fields.
# - GAP-8 permission enforcement defaults on: FUSION_PERMISSION_ENFORCE defaults to "1"; missing X-Node-Id -> 403.

from __future__ import annotations

import httpx
import pytest

from fusion_multi_node.security import mtls as mtls_mod
from fusion_multi_node.security.audit_log import AuditLogger
from fusion_multi_node.server.agent_server import AgentServer
from fusion_multi_node.server.master_server import MasterServer

# ── GAP-2: mTLS fail-closed ──


# Enabled but incomplete cert paths -> raise, no plaintext fallback.
class TestMTLSFailClosed:
    def _enable_no_certs(self, monkeypatch):
        monkeypatch.setenv("FUSION_MTLS_ENABLED", "1")
        monkeypatch.delenv("FUSION_MTLS_CA_CERT", raising=False)
        monkeypatch.delenv("FUSION_MTLS_NODE_CERT", raising=False)
        monkeypatch.delenv("FUSION_MTLS_NODE_KEY", raising=False)
        mtls_mod._ENABLED = True

    def _clear(self, monkeypatch):
        for k in ("FUSION_MTLS_ENABLED", "FUSION_MTLS_CA_CERT", "FUSION_MTLS_NODE_CERT", "FUSION_MTLS_NODE_KEY"):
            monkeypatch.delenv(k, raising=False)
        mtls_mod._ENABLED = False

    def test_server_ssl_context_raises_on_missing_certs(self, monkeypatch):
        self._enable_no_certs(monkeypatch)
        with pytest.raises(RuntimeError, match="证书路径不全"):
            mtls_mod.server_ssl_context()
        self._clear(monkeypatch)

    def test_client_ssl_context_raises_on_missing_certs(self, monkeypatch):
        self._enable_no_certs(monkeypatch)
        with pytest.raises(RuntimeError, match="证书路径不全"):
            mtls_mod.client_ssl_context()
        self._clear(monkeypatch)

    def test_server_ssl_kwargs_raises_on_missing_certs(self, monkeypatch):
        self._enable_no_certs(monkeypatch)
        with pytest.raises(RuntimeError, match="证书路径不全"):
            mtls_mod.server_ssl_kwargs()
        self._clear(monkeypatch)

    def test_client_kwargs_raises_on_missing_certs(self, monkeypatch):
        self._enable_no_certs(monkeypatch)
        with pytest.raises(RuntimeError, match="证书路径不全"):
            mtls_mod.client_kwargs()
        self._clear(monkeypatch)

    def test_certs_available_false_when_enabled_and_incomplete(self, monkeypatch):
        self._enable_no_certs(monkeypatch)
        assert mtls_mod.certs_available() is False
        self._clear(monkeypatch)

    def test_certs_available_true_when_disabled(self, monkeypatch):
        self._clear(monkeypatch)
        assert mtls_mod.certs_available() is True

    # mTLS off -> helpers return None/{} without raising (plaintext is legitimate).
    def test_disabled_returns_none_not_raise(self, monkeypatch):
        self._clear(monkeypatch)
        assert mtls_mod.server_ssl_context() is None
        assert mtls_mod.client_ssl_context() is None
        assert mtls_mod.server_ssl_kwargs() == {}
        assert mtls_mod.client_kwargs() == {}

    # Enabled + complete certs -> built normally without raising (regression: fail-closed must not break legitimate
    # configs).
    def test_full_certs_build_context_not_raise(self, monkeypatch, tmp_path):
        ca_dir = tmp_path / "ca"
        ca_cert, ca_key = mtls_mod.provision_cluster(str(ca_dir))
        cert, key = mtls_mod.provision_node("n1", "worker", ca_cert, ca_key, str(tmp_path / "n1"))
        monkeypatch.setenv("FUSION_MTLS_ENABLED", "1")
        monkeypatch.setenv("FUSION_MTLS_CA_CERT", ca_cert)
        monkeypatch.setenv("FUSION_MTLS_NODE_CERT", cert)
        monkeypatch.setenv("FUSION_MTLS_NODE_KEY", key)
        mtls_mod._ENABLED = True
        assert mtls_mod.certs_available() is True
        assert mtls_mod.server_ssl_context() is not None
        assert mtls_mod.client_ssl_context() is not None
        assert mtls_mod.server_ssl_kwargs()["ssl_certfile"] == cert
        self._clear(monkeypatch)


# ── GAP-8: audit log ──


# AuditLogger appends JSONL with complete fields, degrading on write failure.
class TestAuditLogger:
    def test_log_writes_jsonl_line(self, tmp_path):
        log_path = tmp_path / "audit.log"
        al = AuditLogger(log_path=str(log_path))
        al.log(actor="master", action="task_submit", path="/api/tasks/submit", method="POST", result="ok", detail="t1")
        lines = log_path.read_text().strip().split("\n")
        assert len(lines) == 1
        import json

        ev = json.loads(lines[0])
        assert ev["actor"] == "master"
        assert ev["action"] == "task_submit"
        assert ev["path"] == "/api/tasks/submit"
        assert ev["result"] == "ok"
        assert ev["detail"] == "t1"
        assert "ts" in ev

    def test_log_appends_multiple(self, tmp_path):
        log_path = tmp_path / "audit.log"
        al = AuditLogger(log_path=str(log_path))
        for i in range(5):
            al.log(action="register", detail=f"n{i}")
        lines = log_path.read_text().strip().split("\n")
        assert len(lines) == 5

    def test_read_returns_all_events(self, tmp_path):
        log_path = tmp_path / "audit.log"
        al = AuditLogger(log_path=str(log_path))
        al.log(action="a1")
        al.log(action="a2")
        events = al.read()
        assert len(events) == 2
        assert events[0]["action"] == "a1"
        assert events[1]["action"] == "a2"

    def test_read_empty_when_missing(self, tmp_path):
        al = AuditLogger(log_path=str(tmp_path / "nope.log"))
        assert al.read() == []

    # Write failure (unwritable path) -> degraded to warning, no raise (audit logging must not break the main path).
    def test_write_failure_does_not_raise(self, tmp_path):
        # Use an existing file as a directory -> open fails
        blocker = tmp_path / "blocker"
        blocker.write_text("x")
        al = AuditLogger(log_path=str(blocker / "audit.log"))
        # Must not raise
        al.log(action="should_not_raise")
        assert not (blocker / "audit.log").exists()

    def test_env_override_path(self, monkeypatch, tmp_path):
        env_path = tmp_path / "env_audit.log"
        monkeypatch.setenv("FUSION_AUDIT_LOG", str(env_path))
        al = AuditLogger()
        assert al.path == env_path
        al.log(action="x")
        assert env_path.exists()

    def test_write_failure_threshold_escalates_log_level(self, tmp_path, caplog):
        # P1-7 (audit §3.5): consecutive write failures reaching the threshold (3) escalate logging to error (first two
        # are warnings).
        import logging

        blocker = tmp_path / "blocker"
        blocker.write_text("x")
        al = AuditLogger(log_path=str(blocker / "audit.log"))
        al._WRITE_FAIL_ALERT_THRESHOLD = 3
        with caplog.at_level(logging.WARNING, logger="fusion_multi_node.security.audit_log"):
            for _ in range(3):
                al.log(action="fail")
        # First two warnings, third error
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        errors = [r for r in caplog.records if r.levelno == logging.ERROR]
        assert len(errors) >= 1, "第三次写失败应升级 error"
        assert any("审计日志写入连续失败" in r.message for r in errors)
        assert len(warnings) >= 2, "前两次应为 warning"

    def test_write_success_resets_fail_count(self, tmp_path, caplog):
        # P1-7: a successful write resets the counter — after two failures a success clears it (0); one more failure
        # stays warning (below threshold 3).
        import logging

        blocker = tmp_path / "blocker"
        blocker.write_text("x")
        good_path = tmp_path / "good.log"
        al = AuditLogger(log_path=str(blocker / "audit.log"))
        al._WRITE_FAIL_ALERT_THRESHOLD = 3
        # Two failures (counter at 2)
        al.log(action="f1")
        al.log(action="f2")
        # Switch to a writable path and write successfully (counter should reset to 0)
        al._path = good_path
        al.log(action="ok")
        assert good_path.exists()
        # Switch back to the blocked path and fail once more — counter starts from 0, should be warning not error
        al._path = blocker / "audit.log"
        with caplog.at_level(logging.WARNING, logger="fusion_multi_node.security.audit_log"):
            al.log(action="f3")
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        errors = [r for r in caplog.records if r.levelno == logging.ERROR]
        assert len(warnings) >= 1, "计数重置后单次失败应 warning"
        assert errors == [], "计数重置后单次失败不应升级 error"


# ── GAP-8: auth failures are audited (BearerAuthMiddleware) ──


# Missing token / token mismatch -> 401 + an auth_fail audit entry.
class TestAuthFailAudit:
    async def test_missing_token_writes_auth_fail(self, tmp_path, monkeypatch):
        from fusion_multi_node.security.audit_log import reset_audit_logger

        monkeypatch.setenv("FUSION_AUDIT_LOG", str(tmp_path / "audit.log"))
        reset_audit_logger()
        monkeypatch.setenv("FUSION_PERMISSION_ENFORCE", "0")
        server = AgentServer()
        transport = httpx.ASGITransport(app=server.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post("/api/execute", json={"task_type": "inference", "model_name": "m", "prompt": "p"})
        assert resp.status_code == 401
        al = AuditLogger(log_path=str(tmp_path / "audit.log"))
        events = al.read()
        fails = [e for e in events if e["action"] == "auth_fail"]
        assert len(fails) == 1
        assert fails[0]["result"] == "denied"
        assert "Bearer" in fails[0]["detail"]

    async def test_bad_token_writes_auth_fail(self, tmp_path, monkeypatch):
        from fusion_multi_node.security.audit_log import reset_audit_logger

        monkeypatch.setenv("FUSION_AUDIT_LOG", str(tmp_path / "audit.log"))
        reset_audit_logger()
        monkeypatch.setenv("FUSION_PERMISSION_ENFORCE", "0")
        server = AgentServer()
        transport = httpx.ASGITransport(app=server.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post(
                "/api/execute",
                json={"task_type": "inference", "model_name": "m", "prompt": "p"},
                headers={"Authorization": "Bearer wrong-token"},
            )
        assert resp.status_code == 401
        al = AuditLogger(log_path=str(tmp_path / "audit.log"))
        events = al.read()
        fails = [e for e in events if e["action"] == "auth_fail"]
        assert len(fails) == 1
        assert "不匹配" in fails[0]["detail"]


# ── GAP-8 (Phase F1): user-token dual-token routing ──


# fmu_ user tokens pass on master user-plane routes; bad tokens 401+audit; cluster tokens unchanged;
# agent routes reject the fmu_ prefix.
class TestUserTokenAuth:
    async def test_user_token_accepted_on_master(self, tmp_path, monkeypatch):
        from fusion_multi_node.security.audit_log import reset_audit_logger
        from fusion_multi_node.security.permission import UserRole

        monkeypatch.setenv("FUSION_USERS_FILE", str(tmp_path / "users.json"))
        monkeypatch.setenv("FUSION_AUDIT_LOG", str(tmp_path / "audit.log"))
        monkeypatch.setenv("FUSION_PERMISSION_ENFORCE", "0")
        reset_audit_logger()
        server = MasterServer(shared_token="cluster-tok")
        store = server._user_store
        assert store is not None
        store.create_user("alice", UserRole.USER)
        tok = store.issue_token("alice")
        transport = httpx.ASGITransport(app=server.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.get("/api/nodes", headers={"Authorization": f"Bearer {tok}"})
        assert resp.status_code == 200

    async def test_wrong_user_token_401_audit(self, tmp_path, monkeypatch):
        from fusion_multi_node.security.audit_log import reset_audit_logger
        from fusion_multi_node.security.permission import UserRole

        monkeypatch.setenv("FUSION_USERS_FILE", str(tmp_path / "users.json"))
        monkeypatch.setenv("FUSION_AUDIT_LOG", str(tmp_path / "audit.log"))
        monkeypatch.setenv("FUSION_PERMISSION_ENFORCE", "0")
        reset_audit_logger()
        server = MasterServer(shared_token="cluster-tok")
        server._user_store.create_user("alice", UserRole.USER)
        transport = httpx.ASGITransport(app=server.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.get("/api/nodes", headers={"Authorization": "Bearer fmu_alice_wrong"})
        assert resp.status_code == 401
        al = AuditLogger(log_path=str(tmp_path / "audit.log"))
        fails = [e for e in al.read() if e["action"] == "auth_fail"]
        assert len(fails) == 1
        assert "用户令牌校验失败" in fails[0]["detail"]

    async def test_cluster_token_still_accepted_with_user_store(self, tmp_path, monkeypatch):
        from fusion_multi_node.security.audit_log import reset_audit_logger
        from fusion_multi_node.security.permission import UserRole

        monkeypatch.setenv("FUSION_USERS_FILE", str(tmp_path / "users.json"))
        monkeypatch.setenv("FUSION_AUDIT_LOG", str(tmp_path / "audit.log"))
        monkeypatch.setenv("FUSION_PERMISSION_ENFORCE", "0")
        reset_audit_logger()
        server = MasterServer(shared_token="cluster-tok")
        server._user_store.create_user("alice", UserRole.USER)
        transport = httpx.ASGITransport(app=server.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.get("/api/nodes", headers={"Authorization": "Bearer cluster-tok"})
        assert resp.status_code == 200

    # Cluster-internal traffic never carries user tokens — agent routes reject the fmu_ prefix.
    async def test_user_token_rejected_on_agent(self, tmp_path, monkeypatch):
        from fusion_multi_node.security.audit_log import reset_audit_logger
        from fusion_multi_node.security.permission import UserRole
        from fusion_multi_node.security.user_store import UserStore

        # agent has no user_store (default); even if it did, agent routes must not accept user tokens
        monkeypatch.setenv("FUSION_USERS_FILE", str(tmp_path / "users.json"))
        monkeypatch.setenv("FUSION_AUDIT_LOG", str(tmp_path / "audit.log"))
        monkeypatch.setenv("FUSION_PERMISSION_ENFORCE", "0")
        reset_audit_logger()
        # Create a user and grab a token first (via a standalone store); the agent gets no user_store
        store = UserStore()
        store.create_user("alice", UserRole.USER)
        tok = store.issue_token("alice")
        server = AgentServer()
        transport = httpx.ASGITransport(app=server.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.get("/api/tasks", headers={"Authorization": f"Bearer {tok}"})
        assert resp.status_code == 401
        al = AuditLogger(log_path=str(tmp_path / "audit.log"))
        fails = [e for e in al.read() if e["action"] == "auth_fail"]
        assert any("节点路由" in e["detail"] for e in fails)

    # No FUSION_USERS_FILE / users.json -> load_user_store returns None -> pure cluster_token.
    async def test_no_user_store_cluster_token_unchanged(self, tmp_path, monkeypatch):
        from fusion_multi_node.security.audit_log import reset_audit_logger

        monkeypatch.delenv("FUSION_USERS_FILE", raising=False)
        monkeypatch.setenv("FUSION_AUDIT_LOG", str(tmp_path / "audit.log"))
        monkeypatch.setenv("FUSION_PERMISSION_ENFORCE", "0")
        reset_audit_logger()
        server = MasterServer(shared_token="cluster-tok")
        assert server._user_store is None
        transport = httpx.ASGITransport(app=server.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.get("/api/nodes", headers={"Authorization": "Bearer cluster-tok"})
            bad = await c.get("/api/nodes", headers={"Authorization": "Bearer fmu_alice_x"})
        assert resp.status_code == 200
        # fmu_ token with no user_store -> hits the explicit rejection branch (user tokens are not valid for node
        # routes)
        assert bad.status_code == 401

    async def test_bootstrap_admin_env(self, tmp_path, monkeypatch):
        from fusion_multi_node.security.audit_log import reset_audit_logger

        monkeypatch.setenv("FUSION_USERS_FILE", str(tmp_path / "users.json"))
        monkeypatch.setenv("FUSION_BOOTSTRAP_ADMIN", "rootadmin")
        monkeypatch.setenv("FUSION_AUDIT_LOG", str(tmp_path / "audit.log"))
        monkeypatch.setenv("FUSION_PERMISSION_ENFORCE", "0")
        reset_audit_logger()
        server = MasterServer(shared_token="cluster-tok")
        store = server._user_store
        assert store is not None
        assert not store.is_empty()
        assert store.get_user("rootadmin") is not None
        assert store.get_user("rootadmin").role.value == "admin"


# ── GAP-8: permission enforcement defaults on ──


# FUSION_PERMISSION_ENFORCE defaults to "1" -> missing X-Node-Id -> 403 + audit.
class TestPermissionEnforceDefault:
    async def test_enforce_default_on_rejects_missing_node_id(self, tmp_path, monkeypatch):
        from fusion_multi_node.security.audit_log import reset_audit_logger

        monkeypatch.setenv("FUSION_AUDIT_LOG", str(tmp_path / "audit.log"))
        reset_audit_logger()
        # FUSION_PERMISSION_ENFORCE unset -> defaults to "1" (enforced). Must clear the "0" set by conftest.
        monkeypatch.delenv("FUSION_PERMISSION_ENFORCE", raising=False)
        monkeypatch.delenv("FUSION_MTLS_ENABLED", raising=False)
        mtls_mod._ENABLED = False
        server = AgentServer()
        assert server._permission_enforce is True
        transport = httpx.ASGITransport(app=server.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post(
                "/api/execute",
                json={"task_type": "inference", "model_name": "m", "prompt": "p"},
                headers={"Authorization": f"Bearer {server._shared_token}"},
            )
        assert resp.status_code == 403
        al = AuditLogger(log_path=str(tmp_path / "audit.log"))
        events = al.read()
        denies = [e for e in events if e["action"] == "permission_deny"]
        assert len(denies) == 1
        assert "X-Node-Id" in denies[0]["detail"]

    async def test_enforce_off_passes_missing_node_id(self, tmp_path, monkeypatch):
        from fusion_multi_node.security.audit_log import reset_audit_logger

        monkeypatch.setenv("FUSION_AUDIT_LOG", str(tmp_path / "audit.log"))
        reset_audit_logger()
        monkeypatch.setenv("FUSION_PERMISSION_ENFORCE", "0")
        monkeypatch.delenv("FUSION_MTLS_ENABLED", raising=False)
        mtls_mod._ENABLED = False
        server = AgentServer()
        assert server._permission_enforce is False
        transport = httpx.ASGITransport(app=server.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post(
                "/api/execute",
                json={"task_type": "inference", "model_name": "m", "prompt": "p"},
                headers={"Authorization": f"Bearer {server._shared_token}"},
            )
        # Not 403 (compat mode allows missing header); may be 500 (no real inference) but not 403.
        assert resp.status_code != 403

    async def test_enforce_on_master_header_passes(self, tmp_path, monkeypatch):
        from fusion_multi_node.security.audit_log import reset_audit_logger

        monkeypatch.setenv("FUSION_AUDIT_LOG", str(tmp_path / "audit.log"))
        reset_audit_logger()
        monkeypatch.delenv("FUSION_PERMISSION_ENFORCE", raising=False)
        monkeypatch.delenv("FUSION_MTLS_ENABLED", raising=False)
        mtls_mod._ENABLED = False
        server = AgentServer()
        transport = httpx.ASGITransport(app=server.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post(
                "/api/execute",
                json={"task_type": "inference", "model_name": "m", "prompt": "p"},
                headers={
                    "Authorization": f"Bearer {server._shared_token}",
                    "X-Node-Id": "master",
                    "X-Node-Role": "master",
                },
            )
        # master role is authorized -> not 403 (may be 500 without real inference).
        assert resp.status_code != 403


# ── GAP-8: master route auditing (register/approve/reject/task_submit) ──


# Master security routes write audit entries.
class TestMasterRouteAudit:
    @pytest.fixture
    def _master(self, tmp_path, monkeypatch):
        from fusion_multi_node.security.audit_log import reset_audit_logger

        monkeypatch.setenv("FUSION_AUDIT_LOG", str(tmp_path / "audit.log"))
        reset_audit_logger()
        monkeypatch.setenv("FUSION_PERMISSION_ENFORCE", "0")
        monkeypatch.delenv("FUSION_MTLS_ENABLED", raising=False)
        mtls_mod._ENABLED = False
        server = MasterServer()
        server._approval_manager = None  # Test escape hatch
        return server, str(tmp_path / "audit.log")

    async def test_register_writes_audit(self, _master):
        server, log_path = _master
        transport = httpx.ASGITransport(app=server.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post(
                "/api/nodes/register",
                json={"node_id": "w1", "hostname": "h", "ip_address": "127.0.0.1", "port": 11458},
                headers={"Authorization": f"Bearer {server._shared_token}"},
            )
        assert resp.status_code == 200
        al = AuditLogger(log_path=log_path)
        events = al.read()
        regs = [e for e in events if e["action"] == "register" and e["result"] == "ok"]
        assert len(regs) == 1
        assert regs[0]["node_id"] == "w1"

    async def test_task_submit_writes_audit(self, _master):
        server, log_path = _master
        transport = httpx.ASGITransport(app=server.app)
        # Register a node first for dispatch
        await server.master.register_node(
            __import__("fusion_multi_node.master.cluster_master", fromlist=["NodeInfo", "NodeStatus"]).NodeInfo(
                node_id="n1",
                hostname="h",
                ip_address="127.0.0.1",
                port=11458,
                status=__import__("fusion_multi_node.master.cluster_master", fromlist=["NodeStatus"]).NodeStatus.ONLINE,
                last_heartbeat=0.0,
            )
        )
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            await c.post(
                "/api/tasks/submit",
                json={"name": "t", "mode": "data", "model_name": "m", "prompt": "p"},
                headers={"Authorization": f"Bearer {server._shared_token}"},
            )
        # May be 200 or 503 (dispatch failure), but the audit must record submit
        al = AuditLogger(log_path=log_path)
        events = al.read()
        subs = [e for e in events if e["action"] == "task_submit"]
        assert len(subs) == 1
        assert "task_id=" in subs[0]["detail"]
