# #74 BearerAuthMiddleware JWT branch tests.
#
# With jwt_verifier injected: JWT tokens -> claims injected into scope; invalid/revoked -> 401 fail-closed;
# exceptions -> 401 fail-closed; fmu_ tokens still take the legacy path; cluster_token still passes (default when no
# verifier is injected).

from __future__ import annotations

from unittest.mock import MagicMock

from fusion_multi_node.utils.auth import BearerAuthMiddleware


class _CaptureApp:
    def __init__(self):
        self.scope = None

    async def __call__(self, scope, receive, send):
        self.scope = scope
        from starlette.responses import JSONResponse

        await JSONResponse(status_code=200, content={"ok": True})(scope, receive, send)


def _make_request(token: str, path: str = "/api/nodes"):
    async def app(scope, receive, send):
        pass

    app = BearerAuthMiddleware(app, shared_token="cluster-tok")
    capture = _CaptureApp()
    app.app = capture

    scope = {
        "type": "http",
        "method": "GET",
        "path": path,
        "headers": [(b"authorization", f"Bearer {token}".encode())],
        "client": ("127.0.0.1", 1234),
    }

    sent = {}

    async def receive():
        return {"type": "http.request", "body": b""}

    async def send(msg):
        if msg["type"] == "http.response.start":
            sent["status"] = msg["status"]
        elif msg["type"] == "http.response.body":
            sent["body"] = msg.get("body", b"")

    return app, capture, scope, receive, send, sent


async def _run(token: str, jwt_verifier=None, path: str = "/api/nodes"):
    app, capture, scope, receive, send, sent = _make_request(token, path)
    app._jwt_verifier = jwt_verifier
    await app(scope, receive, send)
    return capture, sent


class TestJwtAuth:
    async def test_jwt_claims_injected(self):
        verifier = MagicMock(return_value={"tid": "t1", "role": "admin", "quota": {"concurrent": 5}})
        capture, sent = await _run("a.b.c", jwt_verifier=verifier)
        assert sent["status"] == 200
        assert capture.scope["user_id"] == "t1"
        assert capture.scope["user_role"] == "admin"
        assert capture.scope["tenant_quota"] == {"concurrent": 5}

    async def test_invalid_jwt_returns_401(self):
        verifier = MagicMock(return_value=None)
        capture, sent = await _run("a.b.c", jwt_verifier=verifier)
        assert sent["status"] == 401

    async def test_verifier_exception_fail_closed_401(self):
        verifier = MagicMock(side_effect=ConnectionError("identity down"))
        capture, sent = await _run("a.b.c", jwt_verifier=verifier)
        assert sent["status"] == 401

    async def test_fmu_token_still_works_with_verifier_set(self):
        # fmu_ prefix -> not a JWT, verifier skipped, falls to the cluster_token path (no user_store -> explicit
        # rejection)
        # Here the fmu_ token is not the cluster_token -> 401, verifying the verifier was never called
        verifier = MagicMock(return_value={"tid": "t1"})
        capture, sent = await _run("fmu_alice_secret", jwt_verifier=verifier)
        assert sent["status"] == 401
        verifier.assert_not_called()

    async def test_cluster_token_works_with_verifier_set(self):
        verifier = MagicMock(return_value={"tid": "t1"})
        capture, sent = await _run("cluster-tok", jwt_verifier=verifier)
        assert sent["status"] == 200
        verifier.assert_not_called()

    async def test_no_verifier_jwt_token_falls_to_cluster_token(self):
        # No verifier injected -> JWT-shaped tokens fall to the cluster_token path; not the cluster_token -> 401
        capture, sent = await _run("a.b.c", jwt_verifier=None)
        assert sent["status"] == 401

    async def test_jwt_excluded_from_exempt_path(self):
        verifier = MagicMock()
        # Exempt path -> middleware allows directly, verifier not called
        app, capture, scope, receive, send, sent = _make_request("a.b.c", path="/api/health")
        app._jwt_verifier = verifier
        await app(scope, receive, send)
        assert sent["status"] == 200
        verifier.assert_not_called()
