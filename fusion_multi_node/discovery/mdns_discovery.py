# mDNS/Bonjour zero-config node discovery.
#
# Built on zeroconf:
# - Master: registers the mDNS service, discoverable on the LAN
# - Agent: browses mDNS services, auto-discovers the Master
# - Supports shared-secret verification to prevent unauthorized nodes from joining

from __future__ import annotations

import hashlib
import logging
import platform
import socket
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)

SERVICE_TYPE = "_fusionmlx._tcp.local."
DEFAULT_DISCOVERY_PORT = 11450


def _hash_cluster_secret(secret: str, node_id: str = "") -> str:
    # Bind node_id: prevents a Worker holding the same shared secret from broadcasting as master with another node's id.
    # hash = sha256(secret || ":" || node_id)[:32]
    material = f"{secret}:{node_id}".encode()
    return hashlib.sha256(material).hexdigest()[:32]


# Discovered node info.
@dataclass
class DiscoveryInfo:
    name: str
    host: str
    port: int
    properties: dict[str, str] = field(default_factory=dict)
    discovered_at: float = 0.0

    @property
    def server_name(self) -> str:
        return f"{self.name}.{SERVICE_TYPE}"


# mDNS node discovery manager.
class MDNSDiscovery:
    def __init__(
        self,
        node_id: str = "",
        service_type: str = SERVICE_TYPE,
        cluster_secret: str = "",
    ):
        self.node_id = node_id or f"fusion-{platform.node().lower()}"
        self.service_type = service_type
        self._cluster_secret = cluster_secret
        # sticky master: once a legitimate master_id is locked, reject any master broadcast with a different id (anti
        # rogue-master takeover)
        self._locked_master_id: str | None = None
        self._registry: Any | None = None
        self._browser: Any | None = None
        self._zeroconf: Any | None = None
        self._discovered: dict[str, DiscoveryInfo] = {}
        # E8: _discovered is read/written across threads by the zeroconf daemon thread (add_service/remove_service
        # callbacks) and async coroutines (browse_async/get_discovered); without a lock this triggers
        # RuntimeError: dictionary changed size during iteration. A lock protects every access point.
        self._discovered_lock = threading.Lock()
        self._on_discover: Callable[[DiscoveryInfo], None] | None = None
        self._on_remove: Callable[[str], None] | None = None
        self._registered = False

    # ── Service registration (Master side) ──

    # Register the mDNS service so other LAN nodes can discover it.
    def register(
        self,
        port: int = 11452,
        properties: dict[str, str] | None = None,
    ) -> bool:
        try:
            from zeroconf import IPVersion, ServiceInfo, Zeroconf
        except ImportError:
            logger.error("zeroconf 未安装，请运行: pip install zeroconf")
            return False

        props = properties or {}
        props.setdefault("node_id", self.node_id)
        props.setdefault("role", "master")
        props.setdefault("arch", platform.machine())
        props.setdefault("hostname", platform.node())
        props.setdefault("heartbeat_interval", "3")
        props.setdefault("heartbeat_timeout", "15")
        if self._cluster_secret:
            props["cluster_hash"] = _hash_cluster_secret(self._cluster_secret, self.node_id)

        try:
            local_ip = self._get_local_ip()
            info = ServiceInfo(
                self.service_type,
                name=f"{self.node_id}.{self.service_type}",
                addresses=[socket.inet_aton(local_ip)],
                port=port,
                properties=props,
            )

            self._zeroconf = Zeroconf(ip_version=IPVersion.V4Only)
            self._zeroconf.register_service(info)
            self._registered = True
            self._registry = info
            logger.info(f"mDNS 服务注册成功: {self.node_id} @ {local_ip}:{port}")
            return True
        except Exception as e:
            logger.error(f"mDNS 注册失败: {e}")
            return False

    # Unregister the mDNS service.
    def unregister(self) -> None:
        if self._zeroconf and self._registered:
            try:
                if self._registry:
                    self._zeroconf.unregister_service(self._registry)
                self._zeroconf.close()
                logger.info("mDNS 服务已注销")
            except Exception as e:
                logger.warning(f"mDNS 注销异常: {e}")
            finally:
                self._zeroconf = None
                self._registry = None
                self._registered = False

    # ── Service browsing (Agent side) ──

    # Browse LAN mDNS services, return the discovered node list.
    #
    # Note: this method is synchronous and blocks the calling thread (time.sleep). CLI/sync contexts only;
    # Agent runtime paths must use browse_async/find_master_async — never call this on an event-loop thread
    # (it would freeze heartbeat/inference coroutines). Cross-thread _discovered access is guarded by _discovered_lock.
    #
    def browse(
        self,
        timeout: float = 5.0,
        on_discover: Callable[[DiscoveryInfo], None] | None = None,
        on_remove: Callable[[str], None] | None = None,
    ) -> list[DiscoveryInfo]:
        try:
            from zeroconf import ServiceBrowser, Zeroconf
        except ImportError:
            logger.error("zeroconf 未安装，请运行: pip install zeroconf")
            return []

        self._on_discover = on_discover
        self._on_remove = on_remove
        with self._discovered_lock:
            self._discovered.clear()

        class _Listener:
            def __init__(self, outer: MDNSDiscovery):
                self._outer = outer

            def add_service(self, zc: Any, type_: str, name: str) -> None:
                info = zc.get_service_info(type_, name)
                if info:
                    di = _service_info_to_discovery(name, info)
                    with self._outer._discovered_lock:
                        self._outer._discovered[name] = di
                    if self._outer._on_discover:
                        self._outer._on_discover(di)
                    logger.info(f"mDNS 发现节点: {di.name} @ {di.host}:{di.port}")

            def remove_service(self, zc: Any, type_: str, name: str) -> None:
                with self._outer._discovered_lock:
                    self._outer._discovered.pop(name, None)
                if self._outer._on_remove:
                    self._outer._on_remove(name)
                logger.info(f"mDNS 节点离线: {name}")

            def update_service(self, zc: Any, type_: str, name: str) -> None:
                self.add_service(zc, type_, name)

        try:
            zc = Zeroconf()
            browser = ServiceBrowser(zc, self.service_type, handlers=[_Listener(self)])
            self._zeroconf = zc
            self._browser = browser

            logger.info(f"mDNS 浏览中... (超时: {timeout}s)")
            time.sleep(timeout)

            browser.cancel()
            zc.close()
            self._browser = None
            self._zeroconf = None

            with self._discovered_lock:
                results = list(self._discovered.values())
            logger.info(f"mDNS 发现 {len(results)} 个节点")
            return results
        except Exception as e:
            logger.error(f"mDNS 浏览失败: {e}")
            return []

    # Browse mDNS services asynchronously — non-blocking version.
    async def browse_async(
        self,
        timeout: float = 5.0,
        on_discover: Callable[[DiscoveryInfo], None] | None = None,
        on_remove: Callable[[str], None] | None = None,
    ) -> list[DiscoveryInfo]:
        import asyncio

        try:
            from zeroconf import ServiceBrowser, Zeroconf
        except ImportError:
            logger.error("zeroconf 未安装，请运行: pip install zeroconf")
            return []

        self._on_discover = on_discover
        self._on_remove = on_remove
        with self._discovered_lock:
            self._discovered.clear()

        class _AsyncListener:
            def __init__(self, outer: MDNSDiscovery):
                self._outer = outer

            def add_service(self, zc: Any, type_: str, name: str) -> None:
                info = zc.get_service_info(type_, name)
                if info:
                    di = _service_info_to_discovery(name, info)
                    with self._outer._discovered_lock:
                        self._outer._discovered[name] = di
                    if self._outer._on_discover:
                        self._outer._on_discover(di)
                    logger.info(f"mDNS 发现节点: {di.name} @ {di.host}:{di.port}")

            def remove_service(self, zc: Any, type_: str, name: str) -> None:
                with self._outer._discovered_lock:
                    self._outer._discovered.pop(name, None)
                if self._outer._on_remove:
                    self._outer._on_remove(name)
                logger.info(f"mDNS 节点离线: {name}")

            def update_service(self, zc: Any, type_: str, name: str) -> None:
                self.add_service(zc, type_, name)

        try:
            zc = Zeroconf()
            browser = ServiceBrowser(zc, self.service_type, handlers=[_AsyncListener(self)])
            self._zeroconf = zc
            self._browser = browser

            logger.info(f"mDNS 异步浏览中... (超时: {timeout}s)")
            await asyncio.sleep(timeout)

            browser.cancel()
            zc.close()
            self._browser = None
            self._zeroconf = None

            with self._discovered_lock:
                results = list(self._discovered.values())
            logger.info(f"mDNS 异步发现 {len(results)} 个节点")
            return results
        except Exception as e:
            logger.error(f"mDNS 异步浏览失败: {e}")
            return []

    # Get the discovered node list.
    def get_discovered(self) -> list[DiscoveryInfo]:
        with self._discovered_lock:
            return list(self._discovered.values())

    # Verify a single master candidate: role + node_id + bound secret + sticky lock.
    def _verify_master_candidate(self, node: DiscoveryInfo) -> bool:
        if node.properties.get("role") != "master":
            return False
        node_id = node.properties.get("node_id", "")
        if not node_id:
            logger.warning(f"mDNS 节点 {node.name} 缺少 node_id，跳过")
            return False
        if self._cluster_secret:
            remote_hash = node.properties.get("cluster_hash", "")
            expected = _hash_cluster_secret(self._cluster_secret, node_id)
            if remote_hash != expected:
                logger.warning(f"mDNS 节点 {node.name} 密钥验证失败 (node_id={node_id})，跳过")
                return False
        # sticky master: with an id locked, only the same id is accepted (rogue broadcasts with a different id are
        # rejected)
        if self._locked_master_id is not None and node_id != self._locked_master_id:
            logger.warning(f"mDNS 拒绝 rogue-master: 锁定 {self._locked_master_id!r}, 收到 {node_id!r}")
            return False
        return True

    # Lock a legitimate master node_id — called after first confirming a legitimate master; other ids are rejected
    # afterwards.
    def lock_master_id(self, master_id: str) -> None:
        if master_id and self._locked_master_id is None:
            self._locked_master_id = master_id
            logger.info(f"mDNS sticky master 已锁定: {master_id}")

    # Browse and find the Master node.
    def find_master(self, timeout: float = 5.0) -> DiscoveryInfo | None:
        nodes = self.browse(timeout)
        for node in nodes:
            if not self._verify_master_candidate(node):
                continue
            self.lock_master_id(node.properties.get("node_id", ""))
            return node
        return None

    # Find the Master node asynchronously — non-blocking version.
    async def find_master_async(self, timeout: float = 5.0) -> DiscoveryInfo | None:
        nodes = await self.browse_async(timeout)
        for node in nodes:
            if not self._verify_master_candidate(node):
                continue
            self.lock_master_id(node.properties.get("node_id", ""))
            return node
        return None

    # ── Helpers ──

    def _get_local_ip(self) -> str:
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("8.8.8.8", 80))
            ip = s.getsockname()[0]
            s.close()
            return ip
        except Exception:
            return "127.0.0.1"

    @staticmethod
    def get_heartbeat_config(properties: dict[str, str]) -> dict[str, int]:
        interval = int(properties.get("heartbeat_interval", "3"))
        timeout = int(properties.get("heartbeat_timeout", "15"))
        return {"interval": interval, "timeout": timeout}


# Convert a zeroconf ServiceInfo to DiscoveryInfo.
def _service_info_to_discovery(name: str, info: Any) -> DiscoveryInfo:
    addresses = info.parsed_addresses()
    host = addresses[0] if addresses else "127.0.0.1"
    props = {}
    if info.properties:
        for k, v in info.properties.items():
            key = k.decode("utf-8") if isinstance(k, bytes) else k
            val = v.decode("utf-8") if isinstance(v, bytes) else str(v) if v else ""
            props[key] = val

    short_name = name.split(".")[0] if "." in name else name

    return DiscoveryInfo(
        name=short_name,
        host=host,
        port=info.port,
        properties=props,
        discovered_at=time.time(),
    )
