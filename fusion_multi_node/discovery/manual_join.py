# M1-05 manual IP join — direct-IP fallback when mDNS fails.
#
# Provides join_by_ip() so an Agent can register directly via a known Master IP:Port
# without mDNS discovery. Also provides the Master-side /api/join endpoint.

from __future__ import annotations

import logging
import secrets
import time
from dataclasses import dataclass
from typing import Any

import httpx

from fusion_multi_node.security.mtls import (
    client_kwargs as mtls_client_kwargs,
)
from fusion_multi_node.security.mtls import (
    scheme as mtls_scheme,
)

logger = logging.getLogger(__name__)


# Manual join request.
@dataclass
class JoinRequest:
    node_id: str
    hostname: str
    ip_address: str
    port: int
    cluster_secret: str = ""
    capabilities: list[str] = None  # will default in __post_init__

    def __post_init__(self):
        if self.capabilities is None:
            self.capabilities = ["inference"]


# Manual join response.
@dataclass
class JoinResponse:
    success: bool
    master_host: str = ""
    master_port: int = 0
    node_id: str = ""
    error: str = ""
    token: str = ""


# Manual join client — used on the Agent side.
#
# Usage:
# client = ManualJoinClient(node_id="node-1")
# result = await client.join("192.168.1.100", 11452)
#
class ManualJoinClient:
    def __init__(self, node_id: str = "", cluster_secret: str = "", timeout: float = 10.0):
        self.node_id = node_id
        self._cluster_secret = cluster_secret
        self._timeout = timeout
        self._client: httpx.AsyncClient | None = None

    async def _get_client(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            # P1-9 (audit §3.3): pass cert-verification kwargs when mTLS is on (fail-closed, mtls.client_kwargs),
            # no longer a bare httpx.AsyncClient without cert verification (i.e. https with no certs).
            self._client = httpx.AsyncClient(trust_env=False, timeout=self._timeout, **mtls_client_kwargs())
        return self._client

    # Join the cluster via direct IP connection.
    async def join(
        self,
        master_host: str,
        master_port: int = 11452,
        hostname: str = "",
        ip_address: str = "",
        agent_port: int = 11458,
        capabilities: list[str] | None = None,
    ) -> JoinResponse:
        import platform

        hostname = hostname or platform.node()
        ip_address = ip_address or self._get_local_ip()

        req = JoinRequest(
            node_id=self.node_id,
            hostname=hostname,
            ip_address=ip_address,
            port=agent_port,
            cluster_secret=self._cluster_secret,
            capabilities=capabilities or ["inference"],
        )

        try:
            client = await self._get_client()
            # P1-9: protocol follows the mTLS switch (mtls.scheme() -> "https"/"http"), no longer hardcoded http://.
            url = f"{mtls_scheme()}://{master_host}:{master_port}/api/join"
            resp = await client.post(
                url,
                json={
                    "node_id": req.node_id,
                    "hostname": req.hostname,
                    "ip_address": req.ip_address,
                    "port": req.port,
                    "cluster_secret": req.cluster_secret,
                    "capabilities": req.capabilities,
                },
            )
            data = resp.json()

            if resp.status_code == 200 and data.get("status") == "ok":
                logger.info(f"手动加入成功: {master_host}:{master_port}")
                return JoinResponse(
                    success=True,
                    master_host=master_host,
                    master_port=master_port,
                    node_id=data.get("node_id", req.node_id),
                    token=data.get("token", ""),
                )
            else:
                error = data.get("detail", data.get("error", "未知错误"))
                logger.warning(f"手动加入失败: {error}")
                return JoinResponse(success=False, error=error)

        except httpx.ConnectError:
            error = f"无法连接 Master: {master_host}:{master_port}"
            logger.error(error)
            return JoinResponse(success=False, error=error)
        except Exception as e:
            error = f"手动加入异常: {e}"
            logger.error(error)
            return JoinResponse(success=False, error=error)

    # Verify the Master is reachable.
    async def verify_master(self, master_host: str, master_port: int = 11452) -> bool:
        try:
            client = await self._get_client()
            resp = await client.get(f"{mtls_scheme()}://{master_host}:{master_port}/api/health")
            data = resp.json()
            return resp.status_code == 200 and data.get("role") == "master"
        except Exception:
            return False

    def _get_local_ip(self) -> str:
        import socket

        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("8.8.8.8", 80))
            ip = s.getsockname()[0]
            s.close()
            return ip
        except Exception:
            return "127.0.0.1"

    async def close(self) -> None:
        if self._client and not self._client.is_closed:
            await self._client.aclose()


# Manual join manager — used on the Master side.
#
# Manages the approval flow for /api/join requests, integrated with NodeApprovalManager.
#
class ManualJoinManager:
    def __init__(self, cluster_secret: str = "", auto_approve: bool = True):
        # P1-8 (audit §3.3): empty cluster_secret → warn (an empty key effectively disables join auth, a hazard).
        # No forced raise (compatible with keyless intranet deployments), but handle_join_request skips secret
        # verification when configured with an empty key.
        if not cluster_secret:
            logger.warning("ManualJoinManager: cluster_secret 为空, join 鉴权禁用 (内网部署可接受, 跨网段须配密钥)")
        self._cluster_secret = cluster_secret
        self._auto_approve = auto_approve
        self._join_history: list[dict[str, Any]] = []
        self._max_history = 500

    # Handle a manual join request.
    #
    # Returns:
    # {"status": "ok", "node_id": ..., "token": ...} or
    # {"status": "error", "detail": ...}
    #
    def handle_join_request(self, request_data: dict[str, Any]) -> dict[str, Any]:
        node_id = request_data.get("node_id", "")
        if not node_id:
            return {"status": "error", "detail": "缺少 node_id"}

        # Cluster secret verification
        if self._cluster_secret:
            req_secret = request_data.get("cluster_secret", "")
            # P1-8 (audit §3.3): constant-time comparison (secrets.compare_digest) against timing attacks, no more `!=`.
            if not secrets.compare_digest(str(req_secret), str(self._cluster_secret)):
                logger.warning(f"手动加入密钥验证失败: {node_id}")
                return {"status": "error", "detail": "集群密钥验证失败"}

        # Record join history
        self._join_history.append(
            {
                "node_id": node_id,
                "hostname": request_data.get("hostname", ""),
                "ip_address": request_data.get("ip_address", ""),
                "port": request_data.get("port", 0),
                "joined_at": time.time(),
                "auto_approved": self._auto_approve,
            }
        )

        # Trim history
        if len(self._join_history) > self._max_history:
            self._join_history = self._join_history[-self._max_history :]

        logger.info(f"手动加入成功: {node_id} ({request_data.get('ip_address', '')}:{request_data.get('port', 0)})")

        result = {
            "status": "ok",
            "node_id": node_id,
            "auto_approved": self._auto_approve,
        }

        if not self._auto_approve:
            result["message"] = "等待管理员审批"

        return result

    def get_join_history(self, limit: int = 50) -> list[dict[str, Any]]:
        return self._join_history[-limit:]

    @property
    def join_count(self) -> int:
        return len(self._join_history)
