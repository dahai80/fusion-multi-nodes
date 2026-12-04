# #74 OPTIONAL fusion-identity integration — enabled only on explicit operator opt-in; offline default unchanged.
#
# fusion-identity is the Fusion ecosystem's tenant/auth service (issues JWTs + per-tenant quotas + usage).
# This module is its OPTIONAL client:
#
# - Operator sets FUSION_IDENTITY_URL → enabled=True, JWT tokens verified via /verify, per-tenant quotas
# pulled from identity, usage reported on task completion. identity is authoritative (fail-closed after opt-in:
# unreachable means deny).
# - Unset → get_identity_provider() returns None; all behavior falls back to local config + fmu_ store (offline
# default).
#
# Design: the fmu_ store (UserStore) is not retired. JWT and fmu_ coexist — JWT tokens go through this path, fmu_
# through the legacy path.
# The 100% local/offline rule stays intact: identity is opt-in; the default is zero-config offline.

from __future__ import annotations

import logging
import os
import threading

logger = logging.getLogger(__name__)

_provider: IdentityProvider | None = None
_provider_lock = threading.Lock()


# Coarse JWT check — three dot-separated segments (header.payload.signature). No signature verification (delegated to
# identity /verify).
def _looks_like_jwt(token: str) -> bool:
    return token.count(".") == 2 and not token.startswith("fmu_")


# Optional fusion-identity client.
#
# enabled = bool(base_url). Env: FUSION_IDENTITY_URL, FUSION_IDENTITY_SERVICE_TOKEN.
#
class IdentityProvider:
    def __init__(self, base_url: str = "", service_token: str = "", timeout: float = 3.0):
        self._base_url = base_url.rstrip("/")
        self._service_token = service_token
        self._timeout = timeout
        self._quota_cache: dict[str, int] = {}

    @property
    def enabled(self) -> bool:
        return bool(self._base_url)

    def _headers(self) -> dict[str, str]:
        h = {"Content-Type": "application/json"}
        if self._service_token:
            h["Authorization"] = f"Bearer {self._service_token}"
        return h

    # POST /api/v1/auth/verify validates the JWT → claims {tid, role, scopes, quota, tenant_status, revoked}.
    #
    # Returns None = invalid token/revoked/non-200. enabled but network error → raise (fail-closed:
    # the operator already opted in, identity is authoritative, unreachable means deny, never silently allow).
    #
    def verify_jwt(self, token: str) -> dict | None:
        if not self.enabled:
            return None
        import httpx

        url = f"{self._base_url}/api/v1/auth/verify"
        logger.info(f"#74 identity verify JWT ({url})")
        try:
            resp = httpx.post(
                url, json={"token": token}, headers=self._headers(), timeout=self._timeout, trust_env=False
            )
        except Exception as e:
            logger.critical(f"#74 identity 不可达 (fail-closed 拒): {e}")
            raise
        if resp.status_code != 200:
            logger.warning(f"#74 identity verify 非 200: {resp.status_code}")
            return None
        try:
            claims = resp.json()
        except Exception as e:
            logger.warning(f"#74 identity verify 响应解析失败: {e}")
            return None
        if claims.get("revoked") or claims.get("tenant_status") == "revoked":
            logger.warning(f"#74 identity verify 令牌/租户已吊销: tid={claims.get('tid')}")
            return None
        return claims

    # Fetches the per-tenant concurrency quota. Prefers cached claims.quota.concurrent from verify, falls back to the
    # admin API.
    #
    # None → caller falls back to the local global quota. enabled off → None.
    #
    def get_tenant_quota(self, tid: str) -> int | None:
        if not self.enabled:
            return None
        if tid in self._quota_cache:
            return self._quota_cache[tid]
        import httpx

        url = f"{self._base_url}/api/v1/admin/tenants/{tid}/quota"
        try:
            resp = httpx.get(url, headers=self._headers(), timeout=self._timeout, trust_env=False)
        except Exception as e:
            logger.warning(f"#74 identity 取配额失败 (退回本地): tid={tid} {e}")
            return None
        if resp.status_code != 200:
            logger.warning(f"#74 identity 取配额非 200: {resp.status_code} tid={tid}")
            return None
        try:
            q = resp.json().get("concurrent")
        except Exception:
            return None
        if isinstance(q, int) and q > 0:
            self._quota_cache[tid] = q
            return q
        return None

    # POST /api/v1/tenants/{tid}/usage reports usage. Best-effort; failures are only logged, never block scheduling.
    def report_usage(
        self, tid: str, metric: str, value: int | float, model: str | None = None, user_id: str | None = None
    ) -> None:
        if not self.enabled:
            return
        import httpx

        url = f"{self._base_url}/api/v1/tenants/{tid}/usage"
        payload = {"metric": metric, "value": value}
        if model is not None:
            payload["model"] = model
        if user_id is not None:
            payload["user_id"] = user_id
        try:
            resp = httpx.post(url, json=payload, headers=self._headers(), timeout=self._timeout, trust_env=False)
        except Exception as e:
            logger.warning(f"#74 identity 上报用量失败 (best-effort, 忽略): tid={tid} {e}")
            return
        if resp.status_code >= 400:
            logger.warning(f"#74 identity 上报用量非 2xx: {resp.status_code} tid={tid}")


# Singleton — env FUSION_IDENTITY_URL unset → None (offline default).
#
# After explicit operator opt-in, the whole process shares one instance (including the quota cache).
#
def get_identity_provider() -> IdentityProvider | None:
    global _provider
    if _provider is not None:
        return _provider
    base_url = os.environ.get("FUSION_IDENTITY_URL", "").strip()
    if not base_url:
        return None
    service_token = os.environ.get("FUSION_IDENTITY_SERVICE_TOKEN", "").strip()
    with _provider_lock:
        if _provider is None:
            _provider = IdentityProvider(base_url=base_url, service_token=service_token)
            logger.info(f"#74 identity provider 启用 (opt-in): {base_url}")
    return _provider


# Test-only singleton reset.
def reset_identity_provider() -> None:
    global _provider
    with _provider_lock:
        _provider = None
