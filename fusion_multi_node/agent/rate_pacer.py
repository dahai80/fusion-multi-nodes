# GAP-6 client rate-limit adapter — backoff retry on 429.
#
# fusion-mlx upstream --rate-limit throttling (issue #635 fixed: --rate-limit 0 truly disables,
# off by default; an explicitly set cap still returns 429). It intercepts 429 in the agent→fusion-mlx HTTP layer:
# reads the Retry-After header, sleeps with exponential backoff, retries within the task timeout budget.
# Budget exhausted and still 429 → raise RateLimitExhausted for the caller to classify as transient (retryable),
# not a logic error (should not ban the node).
#
# Old defect: FusionMLXBackend.chat called raise_for_status directly → every 429 became HTTPStatusError
# → agent wrapped it as {"error":...} → master classified logic_fail → report_fault accumulated and banned the node
# (healthy node rate-limited yet blacklisted for 300s, GAP-6 audit §7).

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass

import httpx

logger = logging.getLogger(__name__)


# 429 retry budget exhausted — callers should classify as transient (retryable), not a ban signal.
class RateLimitExhausted(Exception):
    def __init__(self, last_status: int, retry_after: float, attempts: int) -> None:
        self.last_status = last_status
        self.retry_after = retry_after
        self.attempts = attempts
        super().__init__(f"fusion-mlx 限流未恢复 (429): 重试 {attempts} 次, 末次 Retry-After={retry_after:.1f}s")


# Rate-limit backoff parameters — deterministic (Rule 5), no randomness.
@dataclass
class PacerConfig:
    max_retries: int = 3
    initial_backoff: float = 0.5
    max_backoff: float = 5.0
    # Total retry budget cap per call — must not exceed the task-level timeout, prevents unbounded blocking.
    budget_seconds: float = 10.0

    # Exponential backoff: initial * 2^attempt, capped at max_backoff. Deterministic, no jitter.
    def next_backoff(self, attempt: int) -> float:
        return min(self.initial_backoff * (2**attempt), self.max_backoff)


# Parse the Retry-After header — seconds or HTTP-date. Missing/invalid falls back to 1.0s.
def parse_retry_after(resp: httpx.Response) -> float:
    raw = resp.headers.get("retry-after", "").strip()
    if not raw:
        return 1.0
    # Seconds form
    try:
        return max(0.0, float(raw))
    except ValueError:
        pass
    # HTTP-date form
    try:
        from email.utils import parsedate_to_datetime

        dt = parsedate_to_datetime(raw)
        epoch = time.mktime(dt.timetuple())
        wait = max(0.0, epoch - time.time())
        return wait if wait > 0 else 1.0
    except Exception:
        return 1.0


# Wrap an HTTP send; on 429 retry with pacer backoff, return the first non-429 response within budget.
#
# send_request: async callable () -> httpx.Response (sends one request per call).
# Returns the first non-429 response. Budget exhausted and still 429 → raise RateLimitExhausted.
# Other status codes (incl. 5xx/401) are returned as-is for the caller to handle.
#
async def dispatch_with_pacing(
    send_request,
    pacer: PacerConfig,
) -> httpx.Response:
    deadline = time.time() + pacer.budget_seconds
    last_retry_after = 0.0
    for attempt in range(pacer.max_retries + 1):
        resp = await send_request()
        if resp.status_code != 429:
            return resp
        last_retry_after = parse_retry_after(resp)
        # Last attempt: no sleep, raise directly
        if attempt >= pacer.max_retries:
            break
        wait = min(last_retry_after, pacer.next_backoff(attempt))
        # Within budget
        remaining = deadline - time.time()
        if remaining <= 0:
            break
        wait = min(wait, remaining)
        logger.warning(
            f"fusion-mlx 限流 (429), 退避 {wait:.2f}s 后重试 "
            f"(attempt {attempt + 1}/{pacer.max_retries}, Retry-After={last_retry_after:.1f}s)"
        )
        await asyncio.sleep(wait)
    raise RateLimitExhausted(429, last_retry_after, pacer.max_retries + 1)
