# GAP-8 Phase F2 — per-user RBAC + anti-forgery audit.
#
# Covers:
# - USER token can submit/cancel tasks, cannot migrate/degrade/manage users.
# - VIEWER token read-only; submit/cancel → 403.
# - user-token submit → task.user=authenticated user_id (client req.user ignored, preventing forged audit actor).
# - cluster-token path unchanged (node-RBAC, req.user self-declared).
# - audit actor=authenticated user_id (not the forged req.user).

from __future__ import annotations

import httpx

from fusion_multi_node.security.audit_log import AuditLogger, reset_audit_logger
from fusion_multi_node.security.permission import UserRole
from fusion_multi_node.server.master_server import MasterServer


# builds a master with user_store + pre-created users, returns (server, {user_id: token}).
def _make_server(tmp_path, monkeypatch, *, users=None):
    monkeypatch.setenv("FUSION_USERS_FILE", str(tmp_path / "users.json"))
    monkeypatch.setenv("FUSION_AUDIT_LOG", str(tmp_path / "audit.log"))
    monkeypatch.setenv("FUSION_PERMISSION_ENFORCE", "0")
    reset_audit_logger()
    server = MasterServer(shared_token="cluster-tok")
    store = server._user_store
    assert store is not None
    tokens = {}
    for uid, role in (users or {}).items():
        store.create_user(uid, role)
        tokens[uid] = store.issue_token(uid)
    return server, tokens


def _client(server):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=server.app), base_url="http://test")


class TestUserRbacTaskSubmit:
    async def test_user_can_submit(self, tmp_path, monkeypatch):
        server, tok = _make_server(tmp_path, monkeypatch, users={"alice": UserRole.USER})
        async with _client(server) as c:
            resp = await c.post(
                "/api/tasks/submit",
                json={"name": "t1", "model_name": "m"},
                headers={"Authorization": f"Bearer {tok['alice']}"},
            )
        assert resp.status_code in (200, 202)
        assert "task_id" in resp.json()

    async def test_viewer_cannot_submit(self, tmp_path, monkeypatch):
        server, tok = _make_server(tmp_path, monkeypatch, users={"bob": UserRole.VIEWER})
        async with _client(server) as c:
            resp = await c.post(
                "/api/tasks/submit",
                json={"name": "t1"},
                headers={"Authorization": f"Bearer {tok['bob']}"},
            )
        assert resp.status_code == 403
        assert "权限不足" in resp.json()["detail"]

    async def test_viewer_cannot_cancel(self, tmp_path, monkeypatch):
        server, tok = _make_server(tmp_path, monkeypatch, users={"bob": UserRole.VIEWER})
        async with _client(server) as c:
            resp = await c.post(
                "/api/tasks/ghost/cancel",
                json={"reason": "x"},
                headers={"Authorization": f"Bearer {tok['bob']}"},
            )
        # VIEWER lacks task:cancel → 403 (before the 404 for a nonexistent task)
        assert resp.status_code == 403

    async def test_user_cannot_migrate(self, tmp_path, monkeypatch):
        server, tok = _make_server(tmp_path, monkeypatch, users={"alice": UserRole.USER})
        async with _client(server) as c:
            resp = await c.post(
                "/api/tasks/ghost/migrate",
                headers={"Authorization": f"Bearer {tok['alice']}"},
            )
        # USER lacks task:migrate → 403 (before node-RBAC)
        assert resp.status_code == 403

    async def test_admin_can_migrate(self, tmp_path, monkeypatch):
        server, tok = _make_server(tmp_path, monkeypatch, users={"root": UserRole.ADMIN})
        async with _client(server) as c:
            resp = await c.post(
                "/api/tasks/ghost/migrate",
                headers={"Authorization": f"Bearer {tok['root']}"},
            )
        # ADMIN has task:migrate → passes user-layer auth; task missing → 500 (migrate_task fails)
        assert resp.status_code in (500, 404)

    async def test_user_cannot_degrade(self, tmp_path, monkeypatch):
        server, tok = _make_server(tmp_path, monkeypatch, users={"alice": UserRole.USER})
        async with _client(server) as c:
            resp = await c.post(
                "/api/tasks/ghost/degrade",
                headers={"Authorization": f"Bearer {tok['alice']}"},
            )
        assert resp.status_code == 403

    async def test_admin_can_degrade(self, tmp_path, monkeypatch):
        server, tok = _make_server(tmp_path, monkeypatch, users={"root": UserRole.ADMIN})
        async with _client(server) as c:
            resp = await c.post(
                "/api/tasks/ghost/degrade",
                headers={"Authorization": f"Bearer {tok['root']}"},
            )
        # ADMIN has task:degrade → passes auth; task missing → 400
        assert resp.status_code in (400, 404)


class TestTamperProofAudit:
    # user-token submit → task.user=authenticated user_id, forged req.user ignored.
    async def test_task_user_is_authenticated(self, tmp_path, monkeypatch):
        server, tok = _make_server(tmp_path, monkeypatch, users={"alice": UserRole.USER})
        async with _client(server) as c:
            resp = await c.post(
                "/api/tasks/submit",
                # client forges user="rootadmin" — must be ignored; actual task.user=alice
                json={"name": "t1", "user": "rootadmin"},
                headers={"Authorization": f"Bearer {tok['alice']}"},
            )
        assert resp.status_code in (200, 202)
        task_id = resp.json()["task_id"]
        task = await server.master.get_task(task_id)
        assert task is not None
        assert task.user == "alice"  # authenticated identity, not "rootadmin"

    # audit log actor=authenticated user_id, not the forged req.user.
    async def test_audit_actor_is_authenticated(self, tmp_path, monkeypatch):
        server, tok = _make_server(tmp_path, monkeypatch, users={"alice": UserRole.USER})
        async with _client(server) as c:
            await c.post(
                "/api/tasks/submit",
                json={"name": "t1", "user": "evil"},
                headers={"Authorization": f"Bearer {tok['alice']}"},
            )
        al = AuditLogger(log_path=str(tmp_path / "audit.log"))
        submits = [e for e in al.read() if e["action"] == "task_submit"]
        assert len(submits) == 1
        assert submits[0]["actor"] == "alice"  # not "evil"

    # VIEWER submit rejected → audit permission_deny, actor=viewer.
    async def test_user_deny_audited(self, tmp_path, monkeypatch):
        server, tok = _make_server(tmp_path, monkeypatch, users={"bob": UserRole.VIEWER})
        async with _client(server) as c:
            await c.post(
                "/api/tasks/submit",
                json={"name": "t1"},
                headers={"Authorization": f"Bearer {tok['bob']}"},
            )
        al = AuditLogger(log_path=str(tmp_path / "audit.log"))
        denies = [e for e in al.read() if e["action"] == "permission_deny"]
        assert len(denies) == 1
        assert denies[0]["actor"] == "bob"
        assert "/api/tasks/submit" in denies[0]["detail"]


class TestClusterTokenBypass:
    # cluster token (internally trusted) → task.user=req.user (self-declared), user-layer auth does not block.
    async def test_cluster_token_submit_uses_req_user(self, tmp_path, monkeypatch):
        server, _ = _make_server(tmp_path, monkeypatch, users={"alice": UserRole.USER})
        async with _client(server) as c:
            resp = await c.post(
                "/api/tasks/submit",
                json={"name": "t1", "user": "internal-cli"},
                headers={"Authorization": "Bearer cluster-tok"},
            )
        assert resp.status_code in (200, 202)
        task_id = resp.json()["task_id"]
        task = await server.master.get_task(task_id)
        assert task.user == "internal-cli"  # cluster token keeps req.user

    async def test_cluster_token_list_nodes_ok(self, tmp_path, monkeypatch):
        server, _ = _make_server(tmp_path, monkeypatch, users={"alice": UserRole.USER})
        async with _client(server) as c:
            resp = await c.get("/api/nodes", headers={"Authorization": "Bearer cluster-tok"})
        assert resp.status_code == 200


# P1-5 (audit §3.4) RBAC fail-closed: unregistered paths reject user tokens.
# P1-6: cluster-internal routes (CLUSTER_INTERNAL) reject user tokens; only cluster_token reaches them;
# new user-facing routes (config/metrics/observability-export) registered with auth.
class TestP15P16RbacFailClosed:
    async def test_unregistered_path_denies_user_token(self, tmp_path, monkeypatch):
        # P1-5: unregistered route (/api/foobar) → user token rejected fail-closed (old fail-open let it through).
        from fusion_multi_node.security.permission import check_user_path_access

        assert check_user_path_access(UserRole.ADMIN, "/api/foobar-unknown", "GET") is False
        assert check_user_path_access(UserRole.VIEWER, "/api/foobar-unknown", "POST") is False

    async def test_exempt_paths_allowed(self, tmp_path, monkeypatch):
        from fusion_multi_node.security.permission import check_user_path_access

        assert check_user_path_access(UserRole.VIEWER, "/api/health", "GET") is True
        assert check_user_path_access(UserRole.VIEWER, "/docs", "GET") is True

    async def test_cluster_internal_route_denies_all_user_roles(self, tmp_path, monkeypatch):
        # P1-6: /api/ha/vote and other CLUSTER_INTERNAL — user tokens rejected for every role.
        from fusion_multi_node.security.permission import check_user_path_access

        for role in (UserRole.ADMIN, UserRole.USER, UserRole.VIEWER):
            assert check_user_path_access(role, "/api/ha/vote", "POST") is False
            assert check_user_path_access(role, "/api/ha/sync-state", "POST") is False
            assert check_user_path_access(role, "/api/nodes/register", "POST") is False

    async def test_admin_can_config_reload(self, tmp_path, monkeypatch):
        # P1-6: /api/v1/config/reload registered as user:manage — ADMIN passes auth (no ClusterConfig injected → 503,
        # not 403).
        server, toks = _make_server(tmp_path, monkeypatch, users={"root": UserRole.ADMIN})
        async with _client(server) as c:
            resp = await c.post(
                "/api/v1/config/reload",
                headers={"Authorization": f"Bearer {toks['root']}"},
            )
        assert resp.status_code != 403, "ADMIN 应过 config/reload 用户层鉴权"

    async def test_viewer_cannot_config_reload(self, tmp_path, monkeypatch):
        # P1-6: VIEWER lacks user:manage → config/reload rejected 403.
        server, toks = _make_server(tmp_path, monkeypatch, users={"bob": UserRole.VIEWER})
        async with _client(server) as c:
            resp = await c.post(
                "/api/v1/config/reload",
                headers={"Authorization": f"Bearer {toks['bob']}"},
            )
        assert resp.status_code == 403

    async def test_user_token_denied_ha_vote(self, tmp_path, monkeypatch):
        # P1-6: user token calling cluster-internal /api/ha/vote → 403 (CLUSTER_INTERNAL is cluster_token only).
        server, toks = _make_server(tmp_path, monkeypatch, users={"alice": UserRole.ADMIN})
        async with _client(server) as c:
            resp = await c.post(
                "/api/ha/vote",
                json={"term": 1, "candidate_id": "m1", "candidate_priority": 1},
                headers={"Authorization": f"Bearer {toks['alice']}"},
            )
        assert resp.status_code == 403

    async def test_viewer_can_read_metrics(self, tmp_path, monkeypatch):
        # P1-6: /api/v1/metrics registered as cluster:stats — VIEWER can read (not 403).
        server, toks = _make_server(tmp_path, monkeypatch, users={"bob": UserRole.VIEWER})
        async with _client(server) as c:
            resp = await c.get(
                "/api/v1/metrics",
                headers={"Authorization": f"Bearer {toks['bob']}"},
            )
        assert resp.status_code == 200


# P2-8 (audit §3.4): F2 dynamic sub-paths all ops — write ops have their own permission, read ops inherit parent
# task:list.
# Old F2 only covered cancel/migrate/degrade; GET read sub-paths (progress/timeline) were unregistered.
class TestP2_8DynamicSubpathAllOps:
    async def test_viewer_can_read_task_detail(self, tmp_path, monkeypatch):
        # GET /api/tasks/{id} detail → task:list (VIEWER readable) → not 403 (task missing → 404).
        server, toks = _make_server(tmp_path, monkeypatch, users={"bob": UserRole.VIEWER})
        async with _client(server) as c:
            resp = await c.get(
                "/api/tasks/ghost",
                headers={"Authorization": f"Bearer {toks['bob']}"},
            )
        assert resp.status_code != 403, "VIEWER 读任务详情被拒 (应 task:list 放行)"

    async def test_viewer_can_read_progress(self, tmp_path, monkeypatch):
        # GET /api/v1/tasks/{id}/progress → task:list (VIEWER readable) → not 403.
        server, toks = _make_server(tmp_path, monkeypatch, users={"bob": UserRole.VIEWER})
        async with _client(server) as c:
            resp = await c.get(
                "/api/v1/tasks/ghost/progress",
                headers={"Authorization": f"Bearer {toks['bob']}"},
            )
        assert resp.status_code != 403, "VIEWER 读 progress 被拒 (应 task:list 放行)"

    async def test_viewer_can_read_timeline(self, tmp_path, monkeypatch):
        # GET /api/v1/tasks/{id}/timeline → task:list (VIEWER readable) → not 403.
        server, toks = _make_server(tmp_path, monkeypatch, users={"bob": UserRole.VIEWER})
        async with _client(server) as c:
            resp = await c.get(
                "/api/v1/tasks/ghost/timeline",
                headers={"Authorization": f"Bearer {toks['bob']}"},
            )
        assert resp.status_code != 403, "VIEWER 读 timeline 被拒 (应 task:list 放行)"

    async def test_unknown_write_op_fail_closed(self, tmp_path, monkeypatch):
        # POST unknown tail op (/api/tasks/{id}/result) → fail-closed 403 (not on the allowlist, no inheritance).
        from fusion_multi_node.security.permission import check_user_path_access

        assert check_user_path_access(UserRole.ADMIN, "/api/tasks/ghost/result", "POST") is False
        assert check_user_path_access(UserRole.USER, "/api/tasks/ghost/retry", "POST") is False

    async def test_write_op_still_enforced(self, tmp_path, monkeypatch):
        # POST cancel still uses task:cancel — VIEWER lacks it → 403 (regression guard; P2-8 did not loosen write
        # permissions).
        server, toks = _make_server(tmp_path, monkeypatch, users={"bob": UserRole.VIEWER})
        async with _client(server) as c:
            resp = await c.post(
                "/api/tasks/ghost/cancel",
                json={"reason": "x"},
                headers={"Authorization": f"Bearer {toks['bob']}"},
            )
        assert resp.status_code == 403
