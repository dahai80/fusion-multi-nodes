# issue #52 primitive 3 — confirm relay + MAC + RBAC tests.
#
# 3 categories:
# - TestConfirmRelayMac — POST stores / bad MAC 401 / missing MAC 401 / idempotent overwrite / GET aggregation /
# GET filtered by epoch / GET empty.
# - TestConfirmRelayRbac — user token denied POST / denied GET / cluster token ok.
# - TestConfirmRelayHelper — post_confirm round-trip / bad MAC 401.

from __future__ import annotations

import httpx
import pytest

from fusion_multi_node.master import ClusterMaster
from fusion_multi_node.security.cluster_key import canonical_json, derive_confirm_relay_key, mac_payload, post_confirm
from fusion_multi_node.security.permission import UserRole
from fusion_multi_node.server.master_server import MasterServer

TEST_TOKEN = "test-confirm-token"
AUTH_HEADERS = {"Authorization": f"Bearer {TEST_TOKEN}"}


def _make_master(tmp_path, port=11452) -> ClusterMaster:
    m = ClusterMaster(host="127.0.0.1", port=port, heartbeat_timeout=60.0)
    m._task_store_path = tmp_path / f"tasks-{port}.json"
    m._election_state_path = tmp_path / f"election-{port}.json"
    m._dispatch_token = TEST_TOKEN
    return m


def _make_server(tmp_path, monkeypatch, *, users=None, token=TEST_TOKEN) -> tuple[MasterServer, dict]:
    monkeypatch.setenv("FUSION_USERS_FILE", str(tmp_path / "users.json"))
    monkeypatch.setenv("FUSION_AUDIT_LOG", str(tmp_path / "audit.log"))
    monkeypatch.setenv("FUSION_PERMISSION_ENFORCE", "0")
    from fusion_multi_node.security.audit_log import reset_audit_logger

    reset_audit_logger()
    server = MasterServer(shared_token=token)
    server._approval_manager = None
    # receive_confirm derives the MAC key from master._get_dispatch_token() — the same token must be injected,
    # otherwise it reads the token file (differing from shared_token) -> MAC mismatch 401.
    server.master._dispatch_token = token
    tokens = {}
    if users:
        store = server._user_store
        for uid, role in users.items():
            store.create_user(uid, role)
            tokens[uid] = store.issue_token(uid)
    return server, tokens


def _client(server):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=server.app), base_url="http://test")


# Build a valid MAC using a key derived from the same cluster_token (same source as master.receive_confirm).
def _good_mac(confirm_id, node_id, action, epoch, ts):
    key = derive_confirm_relay_key(TEST_TOKEN)
    payload = {"confirm_id": confirm_id, "node_id": node_id, "action": action, "epoch": epoch, "ts": ts}
    return mac_payload(key, canonical_json(payload))


def _confirm_payload(confirm_id="c1", node_id="n1", action="apply_rule", epoch=1, ts="2026-08-28T00:00:00Z"):
    return {
        "confirm_id": confirm_id,
        "node_id": node_id,
        "action": action,
        "epoch": epoch,
        "ts": ts,
        "mac": _good_mac(confirm_id, node_id, action, epoch, ts),
    }


class TestConfirmRelayMac:
    @pytest.mark.asyncio
    async def test_post_stores(self, tmp_path, monkeypatch):
        server, _ = _make_server(tmp_path, monkeypatch)
        async with _client(server) as c:
            resp = await c.post("/api/confirm", json=_confirm_payload(), headers=AUTH_HEADERS)
        assert resp.status_code == 200
        assert resp.json()["status"] == "ok"
        confirms = await server.master.get_confirms()
        assert len(confirms) == 1
        assert confirms[0]["confirm_id"] == "c1"
        await server.master.stop()

    @pytest.mark.asyncio
    async def test_bad_mac_401(self, tmp_path, monkeypatch):
        server, _ = _make_server(tmp_path, monkeypatch)
        payload = _confirm_payload()
        payload["mac"] = "0" * 64  # Bad MAC
        async with _client(server) as c:
            resp = await c.post("/api/confirm", json=payload, headers=AUTH_HEADERS)
        assert resp.status_code == 401
        assert await server.master.get_confirms() == [], "坏 MAC 不存"
        await server.master.stop()

    @pytest.mark.asyncio
    async def test_missing_mac_401(self, tmp_path, monkeypatch):
        server, _ = _make_server(tmp_path, monkeypatch)
        payload = _confirm_payload()
        del payload["mac"]
        async with _client(server) as c:
            resp = await c.post("/api/confirm", json=payload, headers=AUTH_HEADERS)
        assert resp.status_code == 422, "Pydantic mac:str 缺字段 → 422 (FastAPI 校验先于 handler)"
        await server.master.stop()

    @pytest.mark.asyncio
    async def test_idempotent_overwrites(self, tmp_path, monkeypatch):
        server, _ = _make_server(tmp_path, monkeypatch)
        async with _client(server) as c:
            await c.post("/api/confirm", json=_confirm_payload(action="v1"), headers=AUTH_HEADERS)
            await c.post("/api/confirm", json=_confirm_payload(action="v2"), headers=AUTH_HEADERS)
        confirms = await server.master.get_confirms()
        assert len(confirms) == 1, "同 (confirm_id, node_id) 覆盖不重复"
        assert confirms[0]["action"] == "v2"
        await server.master.stop()

    @pytest.mark.asyncio
    async def test_get_aggregates(self, tmp_path, monkeypatch):
        server, _ = _make_server(tmp_path, monkeypatch)
        async with _client(server) as c:
            await c.post("/api/confirm", json=_confirm_payload("c1", "n1"), headers=AUTH_HEADERS)
            await c.post("/api/confirm", json=_confirm_payload("c2", "n2"), headers=AUTH_HEADERS)
            resp = await c.get("/api/v1/confirms", headers=AUTH_HEADERS)
        assert resp.status_code == 200
        body = resp.json()
        assert body["count"] == 2
        await server.master.stop()

    @pytest.mark.asyncio
    async def test_get_filter_by_epoch(self, tmp_path, monkeypatch):
        server, _ = _make_server(tmp_path, monkeypatch)
        async with _client(server) as c:
            await c.post("/api/confirm", json=_confirm_payload("c1", "n1", epoch=1), headers=AUTH_HEADERS)
            await c.post("/api/confirm", json=_confirm_payload("c2", "n2", epoch=2), headers=AUTH_HEADERS)
            resp = await c.get("/api/v1/confirms?epoch=2", headers=AUTH_HEADERS)
        body = resp.json()
        assert body["count"] == 1
        assert body["confirms"][0]["epoch"] == 2
        await server.master.stop()

    @pytest.mark.asyncio
    async def test_get_empty(self, tmp_path, monkeypatch):
        server, _ = _make_server(tmp_path, monkeypatch)
        async with _client(server) as c:
            resp = await c.get("/api/v1/confirms", headers=AUTH_HEADERS)
        assert resp.status_code == 200
        assert resp.json()["count"] == 0
        assert resp.json()["confirms"] == []
        await server.master.stop()


class TestConfirmRelayRbac:
    @pytest.mark.asyncio
    async def test_user_token_denied_post(self, tmp_path, monkeypatch):
        server, tok = _make_server(tmp_path, monkeypatch, users={"alice": UserRole.ADMIN})
        async with _client(server) as c:
            resp = await c.post(
                "/api/confirm",
                json=_confirm_payload(),
                headers={"Authorization": f"Bearer {tok['alice']}"},
            )
        assert resp.status_code == 403, "/api/confirm = CLUSTER_INTERNAL → 用户令牌拒"
        await server.master.stop()

    @pytest.mark.asyncio
    async def test_user_token_denied_get(self, tmp_path, monkeypatch):
        server, tok = _make_server(tmp_path, monkeypatch, users={"alice": UserRole.ADMIN})
        async with _client(server) as c:
            resp = await c.get("/api/v1/confirms", headers={"Authorization": f"Bearer {tok['alice']}"})
        assert resp.status_code == 403, "/api/v1/confirms = CLUSTER_INTERNAL → 用户令牌拒"
        await server.master.stop()

    @pytest.mark.asyncio
    async def test_cluster_token_ok(self, tmp_path, monkeypatch):
        server, _ = _make_server(tmp_path, monkeypatch)
        async with _client(server) as c:
            r_post = await c.post("/api/confirm", json=_confirm_payload(), headers=AUTH_HEADERS)
            r_get = await c.get("/api/v1/confirms", headers=AUTH_HEADERS)
        assert r_post.status_code == 200 and r_get.status_code == 200
        await server.master.stop()


class TestConfirmRelayHelper:
    @pytest.mark.asyncio
    async def test_post_confirm_roundtrip(self, tmp_path, monkeypatch):
        # The post_confirm helper round-trips master /api/confirm over an ASGI transport.
        server, _ = _make_server(tmp_path, monkeypatch)
        # The helper uses a real httpx.AsyncClient — monkeypatched to route to the master app via a transport.
        # post_confirm lazily imports build_safe_url — the source module's auth attribute must be patched to intercept
        # it.
        monkeypatch.setattr(
            "fusion_multi_node.utils.auth.build_safe_url",
            lambda scheme, host, port, path: f"http://{host}:{port}{path}",
        )
        from httpx import ASGITransport

        # Bind the real AsyncClient before patching — otherwise _FakeAsyncClient.__init__ calls the patched name =
        # infinite recursion.
        real_async_client = httpx.AsyncClient
        routing = ASGITransport(app=server.app)

        class _FakeAsyncClient:
            def __init__(self, *a, **kw):
                self._c = real_async_client(transport=routing, base_url="http://test", timeout=5.0)

            async def __aenter__(self):
                await self._c.__aenter__()
                return self._c

            async def __aexit__(self, *a):
                await self._c.__aexit__(*a)

        monkeypatch.setattr(httpx, "AsyncClient", _FakeAsyncClient)
        result = await post_confirm(
            "127.0.0.1",
            11452,
            TEST_TOKEN,
            confirm_id="helper-c1",
            node_id="n1",
            action="apply_rule",
            epoch=3,
            ts="2026-08-28T01:00:00Z",
        )
        assert result["status"] == "ok"
        confirms = await server.master.get_confirms()
        assert any(c["confirm_id"] == "helper-c1" for c in confirms)
        await server.master.stop()

    @pytest.mark.asyncio
    async def test_post_confirm_bad_mac_rejected(self, tmp_path, monkeypatch):
        # Helper derives the key from the wrong token -> MAC mismatches master -> 401 -> status=error code=401.
        server, _ = _make_server(tmp_path, monkeypatch)
        # post_confirm lazily imports build_safe_url — patch the source module's auth attribute.
        monkeypatch.setattr(
            "fusion_multi_node.utils.auth.build_safe_url",
            lambda scheme, host, port, path: f"http://{host}:{port}{path}",
        )
        from httpx import ASGITransport

        real_async_client = httpx.AsyncClient
        routing = ASGITransport(app=server.app)

        class _FakeAsyncClient:
            def __init__(self, *a, **kw):
                self._c = real_async_client(transport=routing, base_url="http://test", timeout=5.0)

            async def __aenter__(self):
                await self._c.__aenter__()
                return self._c

            async def __aexit__(self, *a):
                await self._c.__aexit__(*a)

        monkeypatch.setattr(httpx, "AsyncClient", _FakeAsyncClient)
        result = await post_confirm(
            "127.0.0.1",
            11452,
            "wrong-token",  # Wrong token -> different derived key -> bad MAC
            confirm_id="bad-c1",
            node_id="n1",
            action="apply_rule",
            epoch=1,
            ts="2026-08-28T01:00:00Z",
        )
        assert result["status"] == "error"
        assert result["code"] == 401
        await server.master.stop()
