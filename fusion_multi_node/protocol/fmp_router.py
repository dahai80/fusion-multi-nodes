# FMP message router.
#
# Responsibilities:
# - Message routing: deliver to the correct connection by target_id
# - hop_count validation: intercept when exceeded
# - Multi-round conversation management: round_id + round_number tracking
# - CircuitBreaker integration

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from .fmp_connection import FMPConnectionManager
from .fmp_message import (
    MAX_ROUNDS,
    FMPMessage,
    PayloadType,
)

logger = logging.getLogger(__name__)


# Multi-round conversation tracking.
@dataclass
class RoundInfo:
    round_id: str
    source_id: str
    target_id: str
    current_round: int = 0
    max_rounds: int = MAX_ROUNDS
    started_at: float = 0.0
    last_active: float = 0.0

    def can_next(self) -> bool:
        return self.current_round < self.max_rounds


# FMP message router.
class FMPRouter:
    def __init__(
        self,
        local_node_id: str = "",
        connection_manager: FMPConnectionManager | None = None,
        on_local_message: Callable[[FMPMessage], None] | None = None,
    ):
        self.local_node_id = local_node_id
        self._conn_mgr = connection_manager
        self._on_local_message = on_local_message
        self._rounds: dict[str, RoundInfo] = {}
        self._blocked_nodes: set = set()
        self._stats = {
            "routed": 0,
            "dropped_hop": 0,
            "dropped_round": 0,
            "dropped_blocked": 0,
            "local_delivered": 0,
        }

    # Route a message.
    async def route(self, msg: FMPMessage) -> bool:
        self.cleanup_stale_rounds()
        link = msg.link

        # Check whether the target is blocked
        if link.target_id in self._blocked_nodes:
            self._stats["dropped_blocked"] += 1
            logger.warning(f"消息被屏蔽: target={link.target_id}")
            return False

        # hop_count validation
        if not link.can_forward():
            self._stats["dropped_hop"] += 1
            logger.warning(f"消息跳数超限: hop_count={link.hop_count}")
            return False

        # Multi-round conversation validation
        business = msg.business
        if business.round_id:
            round_info = self._rounds.get(business.round_id)
            if round_info and not round_info.can_next():
                self._stats["dropped_round"] += 1
                logger.warning(f"消息轮次超限: round={round_info.current_round}/{round_info.max_rounds}")
                return False

        # Local delivery
        if link.target_id == self.local_node_id:
            self._stats["local_delivered"] += 1
            if self._on_local_message:
                self._on_local_message(msg)
            return True

        # Remote forwarding
        if not self._conn_mgr:
            logger.error("无连接管理器，无法转发")
            return False

        # Increment hop_count
        link.forward(self.local_node_id)

        # Update multi-round conversation
        if business.round_id:
            round_info = self._rounds.get(business.round_id)
            if round_info:
                round_info.current_round += 1
                round_info.last_active = time.time()

        ok = await self._conn_mgr.send_to(link.target_id, msg)
        if ok:
            self._stats["routed"] += 1
        return ok

    # Convenience send API.
    async def send(
        self,
        target_id: str,
        payload_type: PayloadType,
        payload: Any,
        round_id: str = "",
    ) -> bool:
        msg = FMPMessage.create(
            source_id=self.local_node_id,
            target_id=target_id,
            payload_type=payload_type,
            payload=payload,
            round_id=round_id,
        )
        return await self.route(msg)

    def register_round(
        self,
        round_id: str,
        source_id: str,
        target_id: str,
        max_rounds: int = MAX_ROUNDS,
    ) -> None:
        self._rounds[round_id] = RoundInfo(
            round_id=round_id,
            source_id=source_id,
            target_id=target_id,
            max_rounds=max_rounds,
            started_at=time.time(),
            last_active=time.time(),
        )

    def block_node(self, node_id: str) -> None:
        self._blocked_nodes.add(node_id)
        logger.info(f"节点已屏蔽: {node_id}")

    def unblock_node(self, node_id: str) -> None:
        self._blocked_nodes.discard(node_id)
        logger.info(f"节点已解除屏蔽: {node_id}")

    def cleanup_stale_rounds(self, max_age: float = 3600.0) -> int:
        now = time.time()
        stale = [rid for rid, r in self._rounds.items() if now - r.last_active > max_age]
        for rid in stale:
            del self._rounds[rid]
        if stale:
            logger.info(f"清理过期对话: {len(stale)} 个")
        return len(stale)

    def get_stats(self) -> dict[str, Any]:
        return {
            "local_node_id": self.local_node_id,
            "active_rounds": len(self._rounds),
            "blocked_nodes": list(self._blocked_nodes),
            **self._stats,
        }
