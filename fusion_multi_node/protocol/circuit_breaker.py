# Circuit breaker.
#
# Prevents a faulty node from dragging down the whole cluster:
# - CLOSED: normal state, requests pass through
# - OPEN: tripped state, requests are rejected outright
# - HALF_OPEN: half-open state, probe requests allowed
#
# Parameters:
# - failure_threshold: consecutive failure threshold (default 5)
# - recovery_timeout: recovery timeout (default 30s)
# - half_open_max: max allowed probes in half-open state (default 1)

from __future__ import annotations

import logging
import time
from enum import Enum

logger = logging.getLogger(__name__)


class CircuitState(Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


# Circuit breaker — protects the cluster from faulty nodes.
class CircuitBreaker:
    def __init__(
        self,
        name: str = "default",
        failure_threshold: int = 5,
        recovery_timeout: float = 30.0,
        half_open_max: int = 1,
    ):
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.half_open_max = half_open_max

        self._state = CircuitState.CLOSED
        self._failure_count = 0
        self._success_count = 0
        self._last_failure_time: float = 0.0
        self._half_open_count = 0
        self._total_calls = 0
        self._total_failures = 0

    # Current state (may trigger a state transition).
    @property
    def state(self) -> CircuitState:
        if self._state == CircuitState.OPEN and time.time() - self._last_failure_time >= self.recovery_timeout:
            self._state = CircuitState.HALF_OPEN
            self._half_open_count = 0
            logger.info(f"熔断器 [{self.name}] OPEN → HALF_OPEN")
        return self._state

    @property
    def is_open(self) -> bool:
        return self.state == CircuitState.OPEN

    @property
    def is_closed(self) -> bool:
        return self.state == CircuitState.CLOSED

    # Whether a request is allowed through.
    def allow_request(self) -> bool:
        self._total_calls += 1
        current = self.state

        if current == CircuitState.CLOSED:
            return True
        elif current == CircuitState.HALF_OPEN:
            if self._half_open_count < self.half_open_max:
                self._half_open_count += 1
                return True
            return False
        else:
            return False

    # Record success.
    def record_success(self) -> None:
        self._success_count += 1
        if self._state == CircuitState.HALF_OPEN:
            self._state = CircuitState.CLOSED
            self._failure_count = 0
            logger.info(f"熔断器 [{self.name}] HALF_OPEN → CLOSED (探测成功)")
        elif self._state == CircuitState.CLOSED:
            self._failure_count = 0

    # Record failure.
    def record_failure(self) -> None:
        self._failure_count += 1
        self._total_failures += 1
        self._last_failure_time = time.time()

        if self._state == CircuitState.HALF_OPEN:
            self._state = CircuitState.OPEN
            logger.info(f"熔断器 [{self.name}] HALF_OPEN → OPEN (探测失败)")
        elif self._state == CircuitState.CLOSED:
            if self._failure_count >= self.failure_threshold:
                self._state = CircuitState.OPEN
                logger.warning(f"熔断器 [{self.name}] CLOSED → OPEN (连续 {self._failure_count} 次失败)")

    # Manually reset the circuit breaker.
    def reset(self) -> None:
        self._state = CircuitState.CLOSED
        self._failure_count = 0
        self._success_count = 0
        self._half_open_count = 0
        logger.info(f"熔断器 [{self.name}] 已重置")

    def get_stats(self) -> dict:
        return {
            "name": self.name,
            "state": self.state.value,
            "failure_count": self._failure_count,
            "total_calls": self._total_calls,
            "total_failures": self._total_failures,
            "failure_threshold": self.failure_threshold,
            "recovery_timeout": self.recovery_timeout,
        }
