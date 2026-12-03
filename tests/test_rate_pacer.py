# GAP-6 client rate-limit adapter tests — 429 backoff retry.
#
# Verifies:
# (a) non-429 responses return directly (no backoff).
# (b) 429 then non-429 → retries to success.
# (c) persistent 429 → budget exhausted, raises RateLimitExhausted.
# (d) Retry-After header parsing (seconds / HTTP-date / missing fallback).
# (e) PacerConfig backoff determinism (exponential, capped, no jitter).
# (f) FusionMLXBackend.chat 429 backoff retries to success.
# (g) FusionMLXBackend.chat 429 exhausted → RateLimitExhausted (not HTTPStatusError).

from __future__ import annotations

import time
from unittest.mock import AsyncMock

import httpx
import pytest

from fusion_multi_node.agent.node_agent import FusionMLXBackend
from fusion_multi_node.agent.rate_pacer import (
    PacerConfig,
    RateLimitExhausted,
    dispatch_with_pacing,
    parse_retry_after,
)


def _resp(status: int, retry_after: str | None = None) -> httpx.Response:
    headers = httpx.Headers({"retry-after": retry_after} if retry_after else {})
    return httpx.Response(status, headers=headers, text="body")


class TestPacerConfig:
    def test_backoff_exponential_capped(self):
        p = PacerConfig(initial_backoff=0.5, max_backoff=5.0)
        assert p.next_backoff(0) == 0.5
        assert p.next_backoff(1) == 1.0
        assert p.next_backoff(2) == 2.0
        assert p.next_backoff(3) == 4.0
        assert p.next_backoff(4) == 5.0  # cap
        assert p.next_backoff(10) == 5.0  # still cap

    def test_defaults(self):
        p = PacerConfig()
        assert p.max_retries == 3
        assert p.budget_seconds == 10.0
        assert p.initial_backoff > 0


class TestParseRetryAfter:
    def test_seconds(self):
        r = _resp(429, "2.5")
        assert parse_retry_after(r) == 2.5

    def test_int_seconds(self):
        r = _resp(429, "3")
        assert parse_retry_after(r) == 3.0

    def test_missing_header_fallback(self):
        r = _resp(429)
        assert parse_retry_after(r) == 1.0

    def test_garbage_fallback(self):
        r = _resp(429, "not-a-date-or-number")
        assert parse_retry_after(r) == 1.0

    def test_negative_clamped(self):
        r = _resp(429, "-5")
        assert parse_retry_after(r) == 0.0


class TestDispatchWithPacing:
    @pytest.mark.asyncio
    async def test_non_429_returns_immediately(self):
        calls = []

        async def send():
            calls.append(time.time())
            return _resp(200)

        p = PacerConfig(max_retries=3, initial_backoff=0.01)
        resp = await dispatch_with_pacing(send, p)
        assert resp.status_code == 200
        assert len(calls) == 1  # no retry

    @pytest.mark.asyncio
    async def test_429_then_success_retries(self):
        responses = [_resp(429, "0.01"), _resp(429, "0.01"), _resp(200)]
        idx = {"i": 0}

        async def send():
            r = responses[idx["i"]]
            idx["i"] += 1
            return r

        p = PacerConfig(max_retries=3, initial_backoff=0.01, budget_seconds=5.0)
        resp = await dispatch_with_pacing(send, p)
        assert resp.status_code == 200
        assert idx["i"] == 3  # 2 retries then success

    @pytest.mark.asyncio
    async def test_429_exhausted_raises(self):
        async def send():
            return _resp(429, "0.01")

        p = PacerConfig(max_retries=2, initial_backoff=0.01, budget_seconds=5.0)
        with pytest.raises(RateLimitExhausted) as ei:
            await dispatch_with_pacing(send, p)
        assert ei.value.attempts == 3  # 1 + 2 retries
        assert ei.value.last_status == 429

    @pytest.mark.asyncio
    async def test_429_budget_cutoff_raises_before_max(self):
        # tiny budget → remaining budget exhausted after one 429, max_retries not fully consumed
        async def send():
            return _resp(429, "100")  # Retry-After 100s

        p = PacerConfig(max_retries=5, initial_backoff=0.01, budget_seconds=0.05)
        with pytest.raises(RateLimitExhausted):
            await dispatch_with_pacing(send, p)

    @pytest.mark.asyncio
    async def test_5xx_not_retried(self):
        # non-429 error codes returned as-is, no backoff retry
        calls = []

        async def send():
            calls.append(1)
            return _resp(500)

        p = PacerConfig(max_retries=3, initial_backoff=0.01)
        resp = await dispatch_with_pacing(send, p)
        assert resp.status_code == 500
        assert len(calls) == 1


class TestFusionMLXBackendPacing:
    @pytest.mark.asyncio
    async def test_chat_429_retry_then_success(self, monkeypatch):
        # mock client.post: first call 429, second 200 (with real JSON body)
        ok_body = {"choices": [{"message": {"content": "hello"}}], "usage": {}}
        ok_resp = httpx.Response(200, json=ok_body)
        ok_resp._request = httpx.Request("POST", "http://test/v1/chat/completions")
        responses = [
            _resp(429, "0.01"),
            ok_resp,
        ]
        idx = {"i": 0}

        def make_resp(*args, **kwargs):
            r = responses[idx["i"]]
            idx["i"] += 1
            return r

        mock_client = AsyncMock()
        mock_client.post = AsyncMock(side_effect=make_resp)
        backend = FusionMLXBackend(base_url="http://test", api_key="k")
        monkeypatch.setattr(backend, "_get_client", AsyncMock(return_value=mock_client))
        backend._pacer = PacerConfig(max_retries=3, initial_backoff=0.01, budget_seconds=5.0)

        data = await backend.chat(model="m", messages=[{"role": "user", "content": "hi"}])
        assert idx["i"] == 2  # retried once
        assert data["choices"][0]["message"]["content"] == "hello"

    @pytest.mark.asyncio
    async def test_chat_429_exhausted_raises_rate_limit(self, monkeypatch):
        mock_client = AsyncMock()
        mock_client.post = AsyncMock(return_value=_resp(429, "0.01"))
        backend = FusionMLXBackend(base_url="http://test", api_key="k")
        monkeypatch.setattr(backend, "_get_client", AsyncMock(return_value=mock_client))
        backend._pacer = PacerConfig(max_retries=1, initial_backoff=0.01, budget_seconds=5.0)

        with pytest.raises(RateLimitExhausted):
            await backend.chat(model="m", messages=[{"role": "user", "content": "hi"}])

    @pytest.mark.asyncio
    async def test_health_probe_carries_api_key_bearer(self, monkeypatch):
        # issue #60: FusionMLXBackend.health() probing /v1/models must carry Bearer api_key —
        # with auth enabled on fusion-mlx, a headerless call is always 401 and health() always False, misreporting the
        # backend as unhealthy.
        mock_resp = AsyncMock()
        mock_resp.status_code = 200
        mock_client = AsyncMock()
        mock_client.get = AsyncMock(return_value=mock_resp)
        backend = FusionMLXBackend(base_url="http://mlx-host:11434", api_key="fg-admin-key")
        monkeypatch.setattr(backend, "_get_client", AsyncMock(return_value=mock_client))
        assert await backend.health() is True
        _, kwargs = mock_client.get.call_args
        assert kwargs["headers"]["Authorization"] == "Bearer fg-admin-key"

    @pytest.mark.asyncio
    async def test_health_probe_no_key_omits_auth_header(self, monkeypatch):
        # no api_key → no Authorization header (falls back to anonymous probe, compatible with fusion-mlx without auth).
        # Clear all three states of the client_key() env chain, isolating from a resident FUSION_CLIENT_KEY in the
        # local shell.
        monkeypatch.delenv("FUSION_CLIENT_KEY", raising=False)
        monkeypatch.delenv("FUSION_MLX_API_KEY", raising=False)
        monkeypatch.delenv("MLX_API_KEY", raising=False)
        mock_resp = AsyncMock()
        mock_resp.status_code = 200
        mock_client = AsyncMock()
        mock_client.get = AsyncMock(return_value=mock_resp)
        backend = FusionMLXBackend(base_url="http://mlx-host:11434")
        monkeypatch.setattr(backend, "_get_client", AsyncMock(return_value=mock_client))
        assert await backend.health() is True
        _, kwargs = mock_client.get.call_args
        # _dist_headers omits Authorization when no key is set (Content-Type only).
        assert "Authorization" not in kwargs["headers"]
