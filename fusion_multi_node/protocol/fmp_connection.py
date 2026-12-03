# FMP TCP persistent connection management.
#
# Persistent TCP connections between nodes:
# - Auto reconnect (within 3s)
# - Heartbeat keepalive
# - Connection pool management
# - CircuitBreaker integration

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from .circuit_breaker import CircuitBreaker
from .fmp_message import ControlType, FMPCrypto, FMPMessage, PayloadType

logger = logging.getLogger(__name__)

DEFAULT_RECONNECT_INTERVAL = 3.0
DEFAULT_HEARTBEAT_INTERVAL = 10.0
DEFAULT_READ_TIMEOUT = 30.0
HEARTBEAT_PAYLOAD = {"type": "heartbeat", "ts": 0}

_tls_manager: Any | None = None


# Globally shared TLSCertManager instance to avoid rebuilding per connection.
def _get_shared_tls_manager():
    global _tls_manager
    if _tls_manager is None:
        try:
            from fusion_multi_node.protocol import TLSCertManager

            _tls_manager = TLSCertManager()
        except Exception:
            pass
    return _tls_manager


# Connection info.
@dataclass
class ConnectionInfo:
    node_id: str
    host: str
    port: int
    connected_at: float = 0.0
    last_active: float = 0.0
    is_alive: bool = False

    @property
    def uptime(self) -> float:
        if not self.is_alive:
            return 0.0
        return time.time() - self.connected_at


# A single FMP TCP connection.
class FMPConnection:
    def __init__(
        self,
        node_id: str,
        host: str,
        port: int,
        crypto: FMPCrypto | None = None,
        on_message: Callable[[FMPMessage], None] | None = None,
        use_tls: bool = False,
    ):
        self.info = ConnectionInfo(node_id=node_id, host=host, port=port)
        self._crypto = crypto
        self._on_message = on_message
        self._use_tls = use_tls
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._running = False
        self._reconnect_interval = DEFAULT_RECONNECT_INTERVAL
        self._circuit_breaker = CircuitBreaker(name=f"conn-{node_id}")
        self._send_lock = asyncio.Lock()
        self._read_task: asyncio.Task | None = None
        self._reconnect_task: asyncio.Task | None = None
        self._heartbeat_task: asyncio.Task | None = None
        self._heartbeat_interval = DEFAULT_HEARTBEAT_INTERVAL

    @property
    def is_connected(self) -> bool:
        return self.info.is_alive and self._writer is not None and not self._writer.is_closing()

    # Establish TCP connection (TLS enabled when use_tls=True).
    async def connect(self) -> bool:
        try:
            ssl_ctx = None
            if self._use_tls:
                tls_mgr = _get_shared_tls_manager()
                if tls_mgr:
                    ssl_ctx = tls_mgr.get_client_ssl_context()
            self._reader, self._writer = await asyncio.open_connection(
                self.info.host,
                self.info.port,
                ssl=ssl_ctx,
            )
            self.info.is_alive = True
            self.info.connected_at = time.time()
            self.info.last_active = time.time()
            self._running = True
            self._circuit_breaker.reset()
            logger.info(f"FMP 连接建立: {self.info.host}:{self.info.port}")
            if self._read_task and not self._read_task.done():
                self._read_task.cancel()
            if self._reconnect_task and not self._reconnect_task.done():
                self._reconnect_task.cancel()
            self._read_task = asyncio.create_task(self._read_loop())
            return True
        except Exception as e:
            self._circuit_breaker.record_failure()
            logger.error(f"FMP 连接失败: {self.info.host}:{self.info.port} - {e}")
            return False

    # Connect with retries.
    async def connect_with_retry(self, max_retries: int = 5) -> bool:
        for i in range(max_retries):
            if await self.connect():
                return True
            logger.info(f"FMP 重连 {i + 1}/{max_retries}: {self.info.host}:{self.info.port}")
            await asyncio.sleep(self._reconnect_interval)
        return False

    # Disconnect.
    async def disconnect(self) -> None:
        await self.stop_heartbeat()
        self._running = False
        for task in (self._read_task, self._reconnect_task):
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        if self._writer and not self._writer.is_closing():
            try:
                self._writer.close()
                await self._writer.wait_closed()
            except Exception:
                pass
        self.info.is_alive = False
        self._reader = None
        self._writer = None
        logger.info(f"FMP 连接断开: {self.info.host}:{self.info.port}")

    # Send an FMP message.
    async def send(self, msg: FMPMessage) -> bool:
        if not self.is_connected:
            logger.warning(f"FMP 发送失败: 连接未建立 ({self.info.node_id})")
            return False

        if not self._circuit_breaker.allow_request():
            logger.warning(f"FMP 发送被熔断: {self.info.node_id}")
            return False

        async with self._send_lock:
            try:
                if self._crypto and not msg.encrypted:
                    msg = self._crypto.encrypt_message(msg)
                data = msg.serialize()
                self._writer.write(len(data).to_bytes(4, "big") + data)
                await self._writer.drain()
                self.info.last_active = time.time()
                self._circuit_breaker.record_success()
                return True
            except Exception as e:
                self._circuit_breaker.record_failure()
                logger.error(f"FMP 发送异常: {e}")
                self.info.is_alive = False
                return False

    # Read loop.
    async def _read_loop(self) -> None:
        while self._running and self._reader:
            try:
                len_bytes = await asyncio.wait_for(
                    self._reader.readexactly(4),
                    timeout=DEFAULT_READ_TIMEOUT,
                )
                msg_len = int.from_bytes(len_bytes, "big")
                if msg_len <= 0 or msg_len > 16 * 1024 * 1024:
                    logger.error(f"FMP 无效消息长度: {msg_len}")
                    break

                data = await asyncio.wait_for(
                    self._reader.readexactly(msg_len),
                    timeout=DEFAULT_READ_TIMEOUT,
                )
                msg = FMPMessage.deserialize(data)

                if self._crypto and msg.encrypted:
                    msg = self._crypto.decrypt_message(msg)

                self.info.last_active = time.time()

                if self._on_message:
                    import asyncio as _aio
                    import inspect

                    result = self._on_message(msg)
                    if inspect.iscoroutine(result):
                        _aio.create_task(result)

            except TimeoutError:
                continue
            except asyncio.IncompleteReadError:
                logger.warning(f"FMP 连接断开: {self.info.node_id}")
                break
            except Exception as e:
                logger.error(f"FMP 读取异常: {e}")
                break

        self.info.is_alive = False
        if self._running:
            if self._reconnect_task and not self._reconnect_task.done():
                return
            self._reconnect_task = asyncio.create_task(self._auto_reconnect())

    # Auto reconnect.
    async def _auto_reconnect(self) -> None:
        while self._running:
            logger.info(f"FMP 自动重连: {self.info.host}:{self.info.port}")
            if await self.connect():
                return
            await asyncio.sleep(self._reconnect_interval)

    # M2-03 Start heartbeat sending.
    def start_heartbeat(self, interval: float = 0.0) -> None:
        self._heartbeat_interval = interval or self._heartbeat_interval
        self.stop_heartbeat()
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        logger.debug(f"FMP 心跳启动: {self.info.node_id} interval={self._heartbeat_interval}s")

    # Stop heartbeat sending.
    async def stop_heartbeat(self) -> None:
        if self._heartbeat_task and not self._heartbeat_task.done():
            self._heartbeat_task.cancel()
            try:
                await self._heartbeat_task
            except asyncio.CancelledError:
                pass
        self._heartbeat_task = None

    # M2-03 Heartbeat loop.
    async def _heartbeat_loop(self) -> None:
        while self._running and self.is_connected:
            try:
                import copy

                payload = copy.deepcopy(HEARTBEAT_PAYLOAD)
                payload["ts"] = time.time()
                msg = FMPMessage.create(
                    source_id=self.info.node_id,
                    target_id=self.info.node_id,
                    payload_type=PayloadType.HEARTBEAT,
                    payload=payload,
                    control_type=ControlType.HEARTBEAT,
                )
                await self.send(msg)
            except Exception as e:
                logger.debug(f"FMP 心跳发送失败: {e}")
            await asyncio.sleep(self._heartbeat_interval)


# FMP connection pool manager.
class FMPConnectionManager:
    def __init__(
        self,
        local_node_id: str = "",
        crypto: FMPCrypto | None = None,
        on_message: Callable[[FMPMessage], None] | None = None,
    ):
        self.local_node_id = local_node_id or f"node_{uuid.uuid4().hex[:8]}"
        self._crypto = crypto
        self._on_message = on_message
        self._connections: dict[str, FMPConnection] = {}
        self._lock = asyncio.Lock()

    # Add and connect to a remote node.
    async def add_connection(self, node_id: str, host: str, port: int) -> FMPConnection:
        async with self._lock:
            if node_id in self._connections:
                conn = self._connections[node_id]
                if conn.is_connected:
                    return conn
                await conn.disconnect()

            conn = FMPConnection(
                node_id=node_id,
                host=host,
                port=port,
                crypto=self._crypto,
                on_message=self._on_message,
            )
            self._connections[node_id] = conn
        await conn.connect_with_retry()
        return conn

    # Remove connection.
    async def remove_connection(self, node_id: str) -> None:
        async with self._lock:
            conn = self._connections.pop(node_id, None)
        if conn:
            await conn.disconnect()

    def get_connection(self, node_id: str) -> FMPConnection | None:
        return self._connections.get(node_id)

    async def safe_get_connection(self, node_id: str) -> FMPConnection | None:
        async with self._lock:
            return self._connections.get(node_id)

    # Send a message to the specified node.
    async def send_to(self, node_id: str, msg: FMPMessage) -> bool:
        async with self._lock:
            conn = self._connections.get(node_id)
        if not conn or not conn.is_connected:
            logger.warning(f"节点 {node_id} 连接不可用")
            return False
        return await conn.send(msg)

    # Broadcast a message to all connections.
    async def broadcast(self, msg: FMPMessage) -> dict[str, bool]:
        async with self._lock:
            targets = {nid: conn for nid, conn in self._connections.items() if conn.is_connected}
        results = {}
        for node_id, conn in targets.items():
            results[node_id] = await conn.send(msg)
        return results

    # Close all connections.
    async def close_all(self) -> None:
        async with self._lock:
            conns = list(self._connections.values())
            self._connections.clear()
        for conn in conns:
            await conn.disconnect()

    def get_stats(self) -> dict[str, Any]:
        return {
            "local_node_id": self.local_node_id,
            "connections": {
                nid: {
                    "host": c.info.host,
                    "port": c.info.port,
                    "is_alive": c.is_connected,
                    "uptime": c.info.uptime,
                    "circuit_breaker": c._circuit_breaker.get_stats(),
                }
                for nid, c in self._connections.items()
            },
        }


# M2-05 Unified FMP interface — wraps connection management, message building, encryption, heartbeat.
#
# Exposes a concise API that hides three-layer protocol details.
#
class FMPInterface:
    def __init__(
        self,
        node_id: str = "",
        crypto: FMPCrypto | None = None,
        on_message: Callable[[FMPMessage], None] | None = None,
    ):
        self._conn_mgr = FMPConnectionManager(
            local_node_id=node_id,
            crypto=crypto,
            on_message=on_message,
        )
        self._crypto = crypto

    async def connect_to(self, node_id: str, host: str, port: int) -> bool:
        conn = await self._conn_mgr.add_connection(node_id, host, port)
        return conn.is_connected

    async def disconnect_from(self, node_id: str) -> None:
        await self._conn_mgr.remove_connection(node_id)

    async def send_heartbeat(self, target_id: str) -> bool:
        msg = FMPMessage.create(
            source_id=self._conn_mgr.local_node_id,
            target_id=target_id,
            payload_type=PayloadType.HEARTBEAT,
            payload={"ts": time.time()},
            control_type=ControlType.HEARTBEAT,
        )
        return await self._conn_mgr.send_to(target_id, msg)

    async def send_task_assign(self, target_id: str, task_data: dict[str, Any]) -> bool:
        msg = FMPMessage.create(
            source_id=self._conn_mgr.local_node_id,
            target_id=target_id,
            payload_type=PayloadType.TASK_ASSIGN,
            payload=task_data,
        )
        return await self._conn_mgr.send_to(target_id, msg)

    async def send_task_result(self, target_id: str, result: dict[str, Any]) -> bool:
        msg = FMPMessage.create(
            source_id=self._conn_mgr.local_node_id,
            target_id=target_id,
            payload_type=PayloadType.TASK_RESULT,
            payload=result,
        )
        return await self._conn_mgr.send_to(target_id, msg)

    async def broadcast(self, payload_type: PayloadType, payload: Any) -> dict[str, bool]:
        msg = FMPMessage.create(
            source_id=self._conn_mgr.local_node_id,
            target_id="*",
            payload_type=payload_type,
            payload=payload,
        )
        return await self._conn_mgr.broadcast(msg)

    async def close(self) -> None:
        await self._conn_mgr.close_all()

    def get_stats(self) -> dict[str, Any]:
        return self._conn_mgr.get_stats()
