# LoadMetrics + LoadRouter - structured load collection and load-aware routing.
#
# P0 core scheduling modules:
# - LoadMetrics: five-dimension load metrics (uma_used_ratio, cpu_percent, metal_util, task_queue_len, net_rtt_ms)
# - LoadRouter: structured load-aware routing, replacing the simple NodeInfo.score formula

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

logger = logging.getLogger(__name__)


# Five-dimension node load metrics.
@dataclass
class LoadMetrics:
    uma_used_ratio: float = 0.0
    cpu_percent: float = 0.0
    metal_util: float = 0.0
    task_queue_len: int = 0
    net_rtt_ms: float = 0.0
    timestamp: float = 0.0
    node_id: str = ""

    def __post_init__(self):
        if self.timestamp == 0.0:
            self.timestamp = time.time()

    @property
    def is_stale(self) -> bool:
        return (time.time() - self.timestamp) > 30.0

    @property
    def uma_available_ratio(self) -> float:
        return max(0.0, 1.0 - self.uma_used_ratio)

    def to_dict(self) -> dict[str, Any]:
        return {
            "uma_used_ratio": self.uma_used_ratio,
            "cpu_percent": self.cpu_percent,
            "metal_util": self.metal_util,
            "task_queue_len": self.task_queue_len,
            "net_rtt_ms": self.net_rtt_ms,
            "timestamp": self.timestamp,
            "node_id": self.node_id,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> LoadMetrics:
        return cls(
            uma_used_ratio=data.get("uma_used_ratio", 0.0),
            cpu_percent=data.get("cpu_percent", 0.0),
            metal_util=data.get("metal_util", 0.0),
            task_queue_len=data.get("task_queue_len", 0),
            net_rtt_ms=data.get("net_rtt_ms", 0.0),
            timestamp=data.get("timestamp", 0.0),
            node_id=data.get("node_id", ""),
        )


class RoutingStrategy(Enum):
    BALANCED = "balanced"
    VRAM_FIRST = "vram_first"
    LOCALITY_FIRST = "locality_first"
    LOW_LATENCY = "low_latency"


# Routing weight configuration.
@dataclass
class RoutingWeights:
    uma_weight: float = 0.3
    cpu_weight: float = 0.2
    metal_weight: float = 0.15
    queue_weight: float = 0.2
    net_weight: float = 0.15

    def validate(self) -> bool:
        total = self.uma_weight + self.cpu_weight + self.metal_weight + self.queue_weight + self.net_weight
        return abs(total - 1.0) < 0.01


STRATEGY_WEIGHTS: dict[RoutingStrategy, RoutingWeights] = {
    RoutingStrategy.BALANCED: RoutingWeights(),
    RoutingStrategy.VRAM_FIRST: RoutingWeights(
        uma_weight=0.5,
        cpu_weight=0.15,
        metal_weight=0.2,
        queue_weight=0.1,
        net_weight=0.05,
    ),
    RoutingStrategy.LOCALITY_FIRST: RoutingWeights(
        uma_weight=0.15,
        cpu_weight=0.15,
        metal_weight=0.1,
        queue_weight=0.1,
        net_weight=0.5,
    ),
    RoutingStrategy.LOW_LATENCY: RoutingWeights(
        uma_weight=0.1,
        cpu_weight=0.1,
        metal_weight=0.1,
        queue_weight=0.2,
        net_weight=0.5,
    ),
}


# Routing decision result.
@dataclass
class RoutingResult:
    node_id: str
    score: float
    strategy: RoutingStrategy
    metrics: LoadMetrics
    breakdown: dict[str, float] = field(default_factory=dict)


# Structured load-aware router.
#
# Computes node scores from LoadMetrics five-dimension metrics, replacing the simple NodeInfo.score formula.
# Supports multiple routing strategies (balanced/VRAM-first/locality-first/low-latency).
#
class LoadRouter:
    def __init__(
        self,
        strategy: RoutingStrategy = RoutingStrategy.BALANCED,
        stale_threshold: float = 30.0,
        queue_capacity: int = 8,
    ):
        self.strategy = strategy
        self.stale_threshold = stale_threshold
        self.queue_capacity = queue_capacity
        self._metrics: dict[str, LoadMetrics] = {}
        self._weights = STRATEGY_WEIGHTS.get(strategy, RoutingWeights())
        # H5: lock-free design. LoadRouter is only called by ClusterMaster (single asyncio event loop),
        # with no to_thread/executor cross-thread entry; all read/write critical sections are pure sync without await,
        # and single-threaded cooperative scheduling never switches mid sync section ->
        # dict read-modify-write is naturally atomic.
        # select_best/select_n already snapshot _metrics via dict()
        # and compute offline (copy out, then compute offline).
        logger.info(f"LoadRouter 初始化: 策略={strategy.value}, 权重校验={self._weights.validate()}")

    def set_strategy(self, strategy: RoutingStrategy) -> None:
        self.strategy = strategy
        self._weights = STRATEGY_WEIGHTS.get(strategy, RoutingWeights())
        logger.info(f"LoadRouter 策略切换: {strategy.value}")

    def update_metrics(self, node_id: str, metrics: LoadMetrics) -> None:
        metrics.node_id = node_id
        metrics.timestamp = time.time()
        self._metrics[node_id] = metrics
        logger.debug(f"负载指标更新: {node_id} uma={metrics.uma_used_ratio:.2f} cpu={metrics.cpu_percent:.1f}%")

    def remove_node(self, node_id: str) -> None:
        self._metrics.pop(node_id, None)

    def get_metrics(self, node_id: str) -> LoadMetrics | None:
        return self._metrics.get(node_id)

    # Compute the node's composite score (0~1, higher is better).
    def compute_score(self, metrics: LoadMetrics, weights: RoutingWeights | None = None) -> float:
        w = weights or self._weights

        uma_score = max(0.0, 1.0 - metrics.uma_used_ratio)
        cpu_score = max(0.0, 1.0 - metrics.cpu_percent / 100.0)
        metal_score = max(0.0, 1.0 - metrics.metal_util)
        queue_score = max(0.0, 1.0 - metrics.task_queue_len / max(self.queue_capacity, 1))
        net_score = max(0.0, 1.0 - min(metrics.net_rtt_ms / 100.0, 1.0))

        score = (
            uma_score * w.uma_weight
            + cpu_score * w.cpu_weight
            + metal_score * w.metal_weight
            + queue_score * w.queue_weight
            + net_score * w.net_weight
        )
        return max(0.0, min(1.0, score))

    # Return per-dimension score breakdown.
    def score_breakdown(self, metrics: LoadMetrics, weights: RoutingWeights | None = None) -> dict[str, float]:
        w = weights or self._weights
        uma_score = max(0.0, 1.0 - metrics.uma_used_ratio)
        cpu_score = max(0.0, 1.0 - metrics.cpu_percent / 100.0)
        metal_score = max(0.0, 1.0 - metrics.metal_util)
        queue_score = max(0.0, 1.0 - metrics.task_queue_len / max(self.queue_capacity, 1))
        net_score = max(0.0, 1.0 - min(metrics.net_rtt_ms / 100.0, 1.0))
        return {
            "uma": uma_score * w.uma_weight,
            "cpu": cpu_score * w.cpu_weight,
            "metal": metal_score * w.metal_weight,
            "queue": queue_score * w.queue_weight,
            "net": net_score * w.net_weight,
            "total": self.compute_score(metrics, w),
        }

    # Select the best node from candidates.
    #
    # Issue #63: with task_tier=="heavy", heavy-role nodes get +0.15 soft affinity (mirrors preferred +0.10).
    #
    def select_best(
        self,
        candidate_ids: list[str],
        preferred_node_id: str = "",
        required_uma_ratio: float = 0.0,
        task_tier: str = "general",
        node_roles: dict[str, str] | None = None,
    ) -> RoutingResult | None:
        now = time.time()
        snapshot = dict(self._metrics)
        current_weights = self._weights
        current_strategy = self.strategy

        candidates: list[RoutingResult] = []

        for nid in candidate_ids:
            m = snapshot.get(nid)
            if not m:
                logger.debug(f"节点 {nid} 无负载指标，跳过")
                continue
            if now - m.timestamp > self.stale_threshold:
                logger.debug(f"节点 {nid} 指标过期，跳过")
                continue
            if required_uma_ratio > 0 and m.uma_available_ratio < required_uma_ratio:
                logger.debug(f"节点 {nid} UMA不足 ({m.uma_available_ratio:.2f} < {required_uma_ratio:.2f})")
                continue

            score = self.compute_score(m, current_weights)
            preferred_bonus = 0.1 if nid == preferred_node_id else 0.0
            # Issue #63: heavy tasks prefer heavy-role nodes (soft bonus, not a hard filter)
            tier_bonus = 0.15 if (task_tier == "heavy" and node_roles and node_roles.get(nid) == "heavy") else 0.0
            final_score = min(1.0, score + preferred_bonus + tier_bonus)
            breakdown = self.score_breakdown(m, current_weights)
            if nid == preferred_node_id:
                breakdown["preferred_bonus"] = preferred_bonus
            if tier_bonus:
                breakdown["tier_affinity_bonus"] = tier_bonus

            candidates.append(
                RoutingResult(
                    node_id=nid,
                    score=final_score,
                    strategy=current_strategy,
                    metrics=m,
                    breakdown=breakdown,
                )
            )

        if not candidates:
            return None

        candidates.sort(key=lambda r: r.score, reverse=True)
        best = candidates[0]
        logger.debug(
            f"路由选择: {best.node_id} (score={best.score:.3f}, "
            f"uma_avail={best.metrics.uma_available_ratio:.2f}, "
            f"net_rtt={best.metrics.net_rtt_ms:.1f}ms)"
        )
        return best

    # Select top-N best nodes.
    #
    # Issue #63: with task_tier=="heavy", heavy-role nodes get +0.15 soft affinity.
    #
    def select_n(
        self,
        candidate_ids: list[str],
        count: int = 1,
        preferred_node_id: str = "",
        required_uma_ratio: float = 0.0,
        task_tier: str = "general",
        node_roles: dict[str, str] | None = None,
    ) -> list[RoutingResult]:
        now = time.time()
        snapshot = dict(self._metrics)
        current_weights = self._weights
        current_strategy = self.strategy

        candidates: list[RoutingResult] = []

        for nid in candidate_ids:
            m = snapshot.get(nid)
            if not m:
                continue
            if now - m.timestamp > self.stale_threshold:
                continue
            if required_uma_ratio > 0 and m.uma_available_ratio < required_uma_ratio:
                continue

            score = self.compute_score(m, current_weights)
            preferred_bonus = 0.1 if nid == preferred_node_id else 0.0
            tier_bonus = 0.15 if (task_tier == "heavy" and node_roles and node_roles.get(nid) == "heavy") else 0.0
            final_score = min(1.0, score + preferred_bonus + tier_bonus)
            breakdown = self.score_breakdown(m, current_weights)
            if nid == preferred_node_id:
                breakdown["preferred_bonus"] = preferred_bonus
            if tier_bonus:
                breakdown["tier_affinity_bonus"] = tier_bonus

            candidates.append(
                RoutingResult(
                    node_id=nid,
                    score=final_score,
                    strategy=current_strategy,
                    metrics=m,
                    breakdown=breakdown,
                )
            )

        candidates.sort(key=lambda r: r.score, reverse=True)
        return candidates[:count]

    # Get cluster load summary.
    def get_cluster_load_summary(self) -> dict[str, Any]:
        if not self._metrics:
            return {"node_count": 0, "avg_score": 0.0}
        metrics_snapshot = list(self._metrics.values())
        current_strategy = self.strategy

        scores = [self.compute_score(m) for m in metrics_snapshot]
        avg_uma = sum(m.uma_used_ratio for m in metrics_snapshot) / len(metrics_snapshot)
        avg_cpu = sum(m.cpu_percent for m in metrics_snapshot) / len(metrics_snapshot)
        avg_queue = sum(m.task_queue_len for m in metrics_snapshot) / len(metrics_snapshot)
        avg_rtt = sum(m.net_rtt_ms for m in metrics_snapshot) / len(metrics_snapshot)

        return {
            "node_count": len(metrics_snapshot),
            "strategy": current_strategy.value,
            "avg_score": sum(scores) / len(scores),
            "min_score": min(scores),
            "max_score": max(scores),
            "avg_uma_used": avg_uma,
            "avg_cpu_percent": avg_cpu,
            "avg_queue_len": avg_queue,
            "avg_net_rtt_ms": avg_rtt,
        }
