# Shared-secret Bearer token auth middleware + SSRF protection.

from __future__ import annotations

import ipaddress
import logging
import os
import re
import secrets
import socket
from pathlib import Path

logger = logging.getLogger(__name__)

DEFAULT_TOKEN_PATH = str(Path.home() / ".fusion" / "multi-node" / ".cluster_token")

SAFE_NODE_ID_PATTERN = re.compile(r"^[a-zA-Z0-9_][a-zA-Z0-9_\-]{0,63}$")

# SSRF-blocked hostnames (cloud metadata endpoints etc.), outbound requests forbidden
SSRF_BLOCKED_HOSTNAMES = frozenset(
    {
        "metadata.google.internal",
        "metadata",
        "169.254.169.254",
        "metadata.azure.com",
        "169.254.169.254.nip.io",
    }
)


def generate_cluster_token() -> str:
    token = secrets.token_urlsafe(32)
    logger.info("集群共享密钥已生成")
    return token


def load_or_create_token(token_path: str = DEFAULT_TOKEN_PATH) -> str:
    # Container/multi-node shared secret: prefer the FUSION_CLUSTER_TOKEN env var.
    # Multi-container deployments (docker compose) inject the same token via env, avoiding per-container self-generated
    # mismatch.
    env_token = os.environ.get("FUSION_CLUSTER_TOKEN", "").strip()
    if env_token:
        logger.info("集群共享密钥已从 FUSION_CLUSTER_TOKEN 环境变量加载")
        return env_token
    path = Path(token_path)
    if path.exists():
        try:
            token = path.read_text().strip()
            if token:
                return token
        except Exception as e:
            logger.warning(f"读取集群密钥失败: {e}")
    token = generate_cluster_token()
    save_token(token, token_path)
    return token


def save_token(token: str, token_path: str = DEFAULT_TOKEN_PATH) -> None:
    path = Path(token_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(token)
    os.chmod(path, 0o600)
    logger.debug(f"集群密钥已保存: {token_path}")


# Path segment safety check — prevents ../ traversal and illegal characters.
#
# Allows only alphanumerics, _ - and dot; separators and traversal sequences are forbidden.
#
def is_safe_path_segment(value: str) -> bool:
    if not value or len(value) > 128:
        return False
    if "/" in value or "\\" in value or "\x00" in value:
        return False
    if value in (".", ".."):
        return False
    if value.startswith(".") and value not in (".",):
        # Leading dot allowed but not bare ../ sequences; double-check
        if ".." in value:
            return False
    return bool(re.match(r"^[a-zA-Z0-9_.\-]+$", value))


# #164: loopback peers are rejected unconditionally by default (fail-closed). Same-machine
# multi-node clusters (all nodes on 127.0.0.1) are a legitimate deployment, so the rejection
# can be relaxed per deployment via security.allow_loopback_peers (config.json) — wired to
# this module flag at server/agent startup. Only loopback is relaxed; link-local, multicast,
# unspecified, reserved IPs and metadata hostnames stay blocked in every mode.
_allow_loopback_peers = False


def set_allow_loopback_peers(value: bool) -> None:
    global _allow_loopback_peers
    _allow_loopback_peers = bool(value)
    if _allow_loopback_peers:
        logger.info("#164 允许回环对端 (127.0.0.0/8, ::1) — 同机多节点部署模式")
    else:
        logger.info("#164 回环对端保持默认拒绝 (fail-closed)")


def allow_loopback_peers() -> bool:
    return _allow_loopback_peers


# Outbound peer-host SSRF guard — rejects loopback/link-local/unspecified/multicast + metadata hostnames.
#
# Note: private networks (RFC1918) are allowed; cluster nodes run on a LAN.
# #164: loopback rejection is gated on _allow_loopback_peers (see set_allow_loopback_peers).
#
def is_safe_peer_host(host: str) -> bool:
    if not host or not isinstance(host, str):
        return False
    host = host.strip()
    if not host:
        return False
    # Reject URL fragments carrying credentials/path/query
    if "@" in host or "/" in host or "?" in host or "#" in host:
        return False
    if host.lower() in SSRF_BLOCKED_HOSTNAMES:
        logger.warning(f"SSRF 拦截: 元数据主机名 {host!r}")
        return False
    # Try validating as an IP
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        ip = None
    if ip is not None:
        # #164: loopback rejection is config-gated; every other restricted class stays unconditional.
        if ip.is_loopback and _allow_loopback_peers:
            return True
        if ip.is_loopback or ip.is_link_local or ip.is_unspecified or ip.is_multicast or ip.is_reserved:
            logger.warning(f"SSRF 拦截: 受限 IP {host!r}")
            return False
        return True
    # Domain: reject localhost and embedded-IP representations
    if host.lower() == "localhost":
        # #164: same relaxation as the loopback IP branch — "localhost" resolves to 127.0.0.1.
        if _allow_loopback_peers:
            return True
        logger.warning(f"SSRF 拦截: localhost 主机名 {host!r}")
        return False
    if not re.match(r"^[a-zA-Z0-9._\-]+$", host):
        return False
    # Resolve the domain; reject if it resolves to a restricted IP
    try:
        infos = socket.getaddrinfo(host, None)
    except socket.gaierror:
        logger.warning(f"SSRF 防护: 无法解析主机名 {host!r}")
        return False
    for info in infos:
        addr = info[4][0]
        try:
            ip = ipaddress.ip_address(addr)
        except ValueError:
            continue
        if ip.is_loopback and _allow_loopback_peers:
            continue
        if ip.is_loopback or ip.is_link_local or ip.is_unspecified or ip.is_multicast or ip.is_reserved:
            logger.warning(f"SSRF 拦截: 主机名 {host!r} 解析到受限 IP {addr!r}")
            return False
    return True


# node_id path segment safety check (prevents path traversal).
#
# Note: this function only filters path segments; it does not do SSRF host validation.
# For SSRF validation use is_safe_peer_host. The old name is kept for backward compatibility.
#
def validate_node_id(node_id: str) -> bool:
    if not is_safe_path_segment(node_id):
        logger.warning(f"node_id 不合法: {node_id!r}")
        return False
    return True


# Node-registration host check — looser than is_safe_peer_host: allows loopback + private nets (single-machine/trusted
# LAN deployments).
#
# Rejects: metadata hostnames, link-local, unspecified, multicast, reserved ranges, URL fragments carrying
# credentials/path.
# Called by register_node; outbound dispatch/cancel/KV still use the stricter is_safe_peer_host (rejects loopback).
#
# H1 (AR audit #24): registration did not validate the IP, letting malicious nodes into the registry with interception
# only on
# outbound paths — this adds an entry-point gate blocking obviously malicious cloud-metadata/link-local hosts, while
# keeping
# single-machine 127.0.0.1 + ASGI tests working.
#
def is_registerable_host(host: str) -> bool:
    if not host or not isinstance(host, str):
        return False
    host = host.strip()
    if not host:
        return False
    if "@" in host or "/" in host or "?" in host or "#" in host:
        return False
    if host.lower() in SSRF_BLOCKED_HOSTNAMES:
        logger.warning(f"注册拒绝: 元数据主机名 {host!r}")
        return False
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        ip = None
    if ip is not None:
        # Allow loopback (single-machine deployments) + private nets; reject link-local/unspecified/multicast/reserved
        if ip.is_link_local or ip.is_unspecified or ip.is_multicast or ip.is_reserved:
            logger.warning(f"注册拒绝: 受限 IP {host!r}")
            return False
        return True
    if host.lower() == "localhost":
        return True
    if not re.match(r"^[a-zA-Z0-9._\-]+$", host):
        return False
    try:
        infos = socket.getaddrinfo(host, None)
    except socket.gaierror:
        logger.warning(f"注册拒绝: 无法解析主机名 {host!r}")
        return False
    for info in infos:
        try:
            ip = ipaddress.ip_address(info[4][0])
        except ValueError:
            continue
        if ip.is_link_local or ip.is_unspecified or ip.is_multicast or ip.is_reserved:
            logger.warning(f"注册拒绝: 主机名 {host!r} 解析到受限 IP {info[4][0]!r}")
            return False
    return True


def sanitize_node_url_part(node_id: str) -> str:
    if not validate_node_id(node_id):
        raise ValueError(f"不合法的 node_id: {node_id!r}")
    return node_id


# Build an outbound URL — peer host goes through SSRF validation, path through basic filtering.
def build_safe_url(scheme: str, host: str, port: int, path: str) -> str:
    if not is_safe_peer_host(host):
        raise ValueError(f"不安全的对端主机: {host!r}")
    if not re.match(r"^/[a-zA-Z0-9._\-/]*$", path):
        raise ValueError(f"不安全的 path: {path!r}")
    return f"{scheme}://{host}:{int(port)}{path}"


# Lightweight outbound host check — no DNS resolution (unresolvable when a node uses its node_id as host, still
# legitimate).
#
# Rejects: metadata hostnames, link-local, unspecified, multicast, URL fragments carrying credentials/path, restricted
# embedded-IP segments.
# Allows: loopback, private nets, legitimate domains/identifiers (including unresolvable node_ids).
#
# Purpose: the KV cross-node path (lookup_remote/transfer/warm) uses node_id directly as host;
# is_safe_peer_host would DNS-resolve and reject unresolvable names → false-positive kills of tests/node
# identifiers. This function only blocks clearly malicious hosts (H3 AR #24) and does not require resolvability.
#
def is_safe_outbound_host(host: str) -> bool:
    if not host or not isinstance(host, str):
        return False
    host = host.strip()
    if not host:
        return False
    if "@" in host or "/" in host or "?" in host or "#" in host:
        return False
    if host.lower() in SSRF_BLOCKED_HOSTNAMES:
        logger.warning(f"SSRF 拦截 (出站): 元数据主机名 {host!r}")
        return False
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        ip = None
    if ip is not None:
        if ip.is_loopback:
            return True  # legitimate for single-machine deployments
        if ip.is_link_local or ip.is_unspecified or ip.is_multicast or ip.is_reserved:
            logger.warning(f"SSRF 拦截 (出站): 受限 IP {host!r}")
            return False
        return True
    if host.lower() == "localhost":
        return True
    # Legitimate identifier/domain (including unresolvable node_ids) — DNS resolution not enforced
    return bool(re.match(r"^[a-zA-Z0-9._\-]+$", host))


# Coarse JWT check — three dot-separated segments (header.payload.signature), not fmu_-prefixed. Signature verification
# is delegated to jwt_verifier.
def _looks_like_jwt(token: str) -> bool:
    return token.count(".") == 2 and not token.startswith("fmu_")


# Bearer token auth middleware — pure ASGI implementation, avoids BaseHTTPMiddleware issues.
#
# GAP-8 (Phase F1): dual-token routing. Once user_store is injected:
# - fmu_ prefix → user token path: UserStore.validate → injects scope["user_id"]/["user_role"].
# - Otherwise → cluster_token path (secrets.compare_digest, O(1), unchanged).
# user_store=None (single-tenant zero-config) → pure cluster_token, byte-identical to the old behavior.
#
class BearerAuthMiddleware:
    EXEMPT_PATHS = {
        "/api/health",
        "/api/health/deep",
        "/health",
        "/health/deep",
        "/docs",
        "/openapi.json",
        "/redoc",
        "/",
        "/favicon.ico",
    }

    USER_TOKEN_PREFIX = "fmu_"

    def __init__(self, app, shared_token: str, audit_logger=None, user_store=None, jwt_verifier=None):
        self.app = app
        self._expected = shared_token
        self._audit = audit_logger
        self._user_store = user_store
        # #74: OPTIONAL JWT verification callback — verify_jwt injected when fusion-identity is opted in.
        # A JWT-shaped token (three dot-separated segments, not fmu_) → takes this path, claims injected into scope
        # (fail-closed 401).
        # jwt_verifier=None (default) → JWT path disabled, pure cluster_token/fmu_ (offline defaults unchanged).
        self._jwt_verifier = jwt_verifier
        # F5 (GAP-8): cluster-token rolling-restart overlap window — accepts current + previous.
        # FUSION_CLUSTER_TOKEN_PREVIOUS injects the old token for zero-downtime gradual rotation:
        # all nodes first set _PREVIOUS=old, then rotate FUSION_CLUSTER_TOKEN=new → both tokens live;
        # finally clear _PREVIOUS → old token invalidated. Empty/unset → no overlap window (single token, unchanged
        # behavior).
        prev = os.environ.get("FUSION_CLUSTER_TOKEN_PREVIOUS", "").strip()
        self._expected_previous = prev if prev and prev != shared_token else ""

    def _client_ip(self, scope) -> str:
        client = scope.get("client")
        if client:
            return client[0]
        return ""

    def _audit_fail(self, scope, detail: str, actor: str = "") -> None:
        if self._audit is None:
            return
        self._audit.log(
            actor=actor or self._client_ip(scope) or "unknown",
            action="auth_fail",
            path=scope.get("path", ""),
            method=scope.get("method", ""),
            result="denied",
            detail=detail,
        )

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        path = scope.get("path", "")
        if path in self.EXEMPT_PATHS:
            await self.app(scope, receive, send)
            return

        # Extract the Authorization header
        auth_header = b""
        for name, value in scope.get("headers", []):
            if name == b"authorization":
                auth_header = value
                break

        if not auth_header.startswith(b"Bearer "):
            logger.warning(f"认证失败: 缺少 Bearer token ({path})")
            self._audit_fail(scope, "缺少 Bearer token")
            from starlette.responses import JSONResponse

            response = JSONResponse(status_code=401, content={"detail": "Unauthorized"})
            await response(scope, receive, send)
            return

        token = auth_header[7:].decode("utf-8", errors="replace")

        # #74: JWT path — enabled when fusion-identity is opted in (jwt_verifier injected) + the token is JWT-shaped.
        # verify_jwt returns claims → inject into scope (user_id=tid, user_role=role, tenant_quota).
        # Returns None (invalid/revoked) → 401 fail-closed. Raises (identity unreachable) → 401 fail-closed.
        # jwt_verifier=None or non-JWT token → skip, falls through to the fmu_/cluster_token path (offline defaults
        # unchanged).
        if self._jwt_verifier is not None and _looks_like_jwt(token):
            try:
                claims = self._jwt_verifier(token)
            except Exception as e:
                logger.warning(f"#74 JWT 校验异常 (fail-closed): {e} ({path})")
                self._audit_fail(scope, f"JWT 校验异常: {e}")
                from starlette.responses import JSONResponse

                response = JSONResponse(status_code=401, content={"detail": "Unauthorized"})
                await response(scope, receive, send)
                return
            if claims is None:
                logger.warning(f"#74 JWT 校验失败/吊销 ({path})")
                self._audit_fail(scope, "JWT 校验失败/吊销")
                from starlette.responses import JSONResponse

                response = JSONResponse(status_code=401, content={"detail": "Unauthorized"})
                await response(scope, receive, send)
                return
            scope["user_id"] = claims.get("tid", "")
            scope["user_role"] = claims.get("role", "user")
            scope["tenant_quota"] = claims.get("quota", {})
            logger.debug(f"#74 JWT 认证通过: tid={claims.get('tid')} role={claims.get('role')} ({path})")
            await self.app(scope, receive, send)
            return

        # User token path (fmu_ prefix) — enabled only when user_store is injected
        if self._user_store is not None and token.startswith(self.USER_TOKEN_PREFIX):
            result = self._user_store.validate(token)
            if result is None:
                logger.warning(f"认证失败: 用户令牌校验失败 ({path})")
                self._audit_fail(scope, "用户令牌校验失败")
                from starlette.responses import JSONResponse

                response = JSONResponse(status_code=401, content={"detail": "Unauthorized"})
                await response(scope, receive, send)
                return
            user_id, user_role = result
            # Inject scope — handlers read the identity via scope["user_id"]/["user_role"]
            scope["user_id"] = user_id
            scope["user_role"] = user_role.value
            logger.debug(f"用户令牌认证通过: user={user_id} role={user_role.value} ({path})")
            await self.app(scope, receive, send)
            return

        # fmu_ prefix but no user_store on this service (agent/master not configured) — explicit reject:
        # cluster-internal traffic never carries user tokens.
        # Falling through to compare_digest below would also 401, but this explicit branch yields the correct audit
        # detail (user token misused on node routes).
        if token.startswith(self.USER_TOKEN_PREFIX):
            logger.warning(f"认证失败: 用户令牌不可用于本路由 ({path})")
            self._audit_fail(scope, "用户令牌不可用于节点路由")
            from starlette.responses import JSONResponse

            response = JSONResponse(status_code=401, content={"detail": "Unauthorized"})
            await response(scope, receive, send)
            return

        # Cluster token path (cluster_token) — hot path, O(1)
        # F5: during the rolling-restart overlap window, previous-active tokens are accepted (constant-time comparison,
        # never reveals which matched).
        if not secrets.compare_digest(token, self._expected):
            if not (self._expected_previous and secrets.compare_digest(token, self._expected_previous)):
                logger.warning(f"认证失败: token 不匹配 ({path})")
                self._audit_fail(scope, "token 不匹配")
                from starlette.responses import JSONResponse

                response = JSONResponse(status_code=401, content={"detail": "Unauthorized"})
                await response(scope, receive, send)
                return
            logger.info(f"集群令牌重叠窗: previous-active 令牌通过 ({path})")

        await self.app(scope, receive, send)
