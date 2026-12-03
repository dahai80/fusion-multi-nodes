# KV cache sharing coverage tests.

import asyncio
import time
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from fusion_multi_node.distributed_mlx.kv_cache_sharing import (
    KVCacheEntry,
    KVCacheWarmScheduler,
    KVShard,
    KVSharingManager,
)


def _make_entry(
    cache_id="c1",
    model_name="test-model",
    prompt_hash="hash1",
    prompt_prefix="Hello",
    total_tokens=100,
    total_size_bytes=1024,
    ttl_seconds=3600.0,
):
    return KVCacheEntry(
        cache_id=cache_id,
        model_name=model_name,
        prompt_hash=prompt_hash,
        prompt_prefix=prompt_prefix,
        total_tokens=total_tokens,
        total_size_bytes=total_size_bytes,
        created_at=time.time(),
        ttl_seconds=ttl_seconds,
        shards=[
            KVShard(
                shard_id="s1",
                model_name=model_name,
                layer_index=0,
                node_id="node_1",
                token_count=total_tokens,
                size_bytes=total_size_bytes,
                created_at=time.time(),
            )
        ],
    )


def _make_mock_client(mock_resp=None, side_effect=None):
    mock_client = AsyncMock()
    if side_effect:
        mock_client.post = AsyncMock(side_effect=side_effect)
    else:
        mock_client.post = AsyncMock(return_value=mock_resp)
    mock_client.__aenter__ = AsyncMock(return_value=mock_client)
    mock_client.__aexit__ = AsyncMock(return_value=False)
    return MagicMock(return_value=mock_client)


class TestKVShard:
    def test_basic(self):
        shard = KVShard(
            shard_id="s0",
            model_name="test",
            layer_index=0,
            node_id="n1",
            token_count=100,
            size_bytes=1024,
            created_at=time.time(),
        )
        assert shard.shard_id == "s0"
        assert shard.access_count == 0
        assert not shard.is_compressed


class TestKVCacheEntry:
    def test_is_expired_false(self):
        e = _make_entry()
        assert e.is_expired is False

    def test_is_expired_true(self):
        e = _make_entry()
        e.created_at = time.time() - 7200
        e.ttl_seconds = 3600
        assert e.is_expired is True

    def test_defaults(self):
        e = KVCacheEntry(cache_id="c1", model_name="m", prompt_hash="h", prompt_prefix="p")
        assert e.total_tokens == 0
        assert e.total_size_bytes == 0
        assert e.access_count == 0
        assert e.shards == []


class TestKVSharingManagerInit:
    def test_init_defaults(self):
        m = KVSharingManager()
        assert m.max_local_cache_mb == 4096.0
        assert m.enable_compression is True
        assert m._compressor is not None

    def test_init_no_compression(self):
        m = KVSharingManager(enable_compression=False)
        assert m.enable_compression is False
        assert m._compressor is None


class TestKVSharingManagerLocal:
    def test_store_local(self):
        m = KVSharingManager()
        assert m.store_local(_make_entry()) is True
        assert len(m._local_cache) == 1

    def test_lookup_local(self):
        m = KVSharingManager()
        m.store_local(_make_entry())
        found = m.lookup_local("test-model", "hash1")
        assert found is not None
        assert found.access_count == 1

    def test_lookup_local_missing(self):
        m = KVSharingManager()
        assert m.lookup_local("test", "missing") is None

    def test_lookup_local_expired(self):
        m = KVSharingManager()
        e = _make_entry(ttl_seconds=0.01)
        m.store_local(e)
        time.sleep(0.02)
        assert m.lookup_local("test-model", "hash1") is None

    def test_lookup_prefix(self):
        m = KVSharingManager()
        m.store_local(_make_entry(prompt_prefix="hello_world"))
        matches = m.lookup_prefix("test-model", "hello")
        assert len(matches) == 1

    def test_lookup_prefix_no_match(self):
        m = KVSharingManager()
        assert m.lookup_prefix("test-model", "xxx") == []

    def test_lru_eviction(self):
        m = KVSharingManager(max_local_cache_mb=0.001)
        for i in range(10):
            m.store_local(_make_entry(cache_id=f"e{i}", total_size_bytes=500))
        assert m._local_size_bytes <= 0.001 * 1024 * 1024

    def test_evict_empty_cache(self):
        m = KVSharingManager(max_local_cache_mb=0.001)
        m._evict(500)
        assert len(m._local_cache) == 0


class TestKVSharingManagerRemoteLookup:
    @pytest.mark.asyncio
    async def test_lookup_remote_success(self):
        m = KVSharingManager(enable_compression=False)
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {
            "found": True,
            "entry": {
                "cache_id": "r1",
                "model_name": "test-model",
                "prompt_hash": "hash1",
                "prompt_prefix": "Hello",
                "shards": [],
                "total_tokens": 50,
                "total_size_bytes": 512,
                "created_at": time.time(),
                "ttl_seconds": 3600.0,
                "access_count": 0,
            },
        }
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            result = await m.lookup_remote("test-model", "hash1", ["node_1"])
        assert result is not None
        entry, node_id = result
        assert entry.cache_id == "r1"
        assert node_id == "node_1"

    @pytest.mark.asyncio
    async def test_lookup_remote_not_found(self):
        m = KVSharingManager(enable_compression=False)
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {"found": False}
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            result = await m.lookup_remote("test-model", "hash1", ["node_1"])
        assert result is None

    @pytest.mark.asyncio
    async def test_lookup_remote_exception(self):
        m = KVSharingManager(enable_compression=False)
        mock_ac_class = _make_mock_client(side_effect=Exception("connection error"))
        with patch("httpx.AsyncClient", mock_ac_class):
            result = await m.lookup_remote("test-model", "hash1", ["node_1"])
        assert result is None

    @pytest.mark.asyncio
    async def test_lookup_remote_http_error(self):
        m = KVSharingManager(enable_compression=False)
        mock_resp = MagicMock()
        mock_resp.status_code = 500
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            result = await m.lookup_remote("test-model", "hash1", ["node_1"])
        assert result is None

    @pytest.mark.asyncio
    async def test_lookup_remote_unreachable(self):
        m = KVSharingManager()
        result = await m.lookup_remote("test", "h1", ["192.0.2.1"])
        assert result is None


class TestKVSharingManagerTransfer:
    @pytest.mark.asyncio
    async def test_transfer_from_remote_success(self):
        m = KVSharingManager(enable_compression=False)
        # Warm: the source node responds with {entry: serialized KVCacheEntry}; this node deserializes + store_local.
        entry = _make_entry(cache_id="c1")
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {"entry": m._serialize_entry(entry)}
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            result = await m.transfer_from_remote("c1", "node_1", "node_2")
        assert result is True
        assert m.lookup_local_by_id("c1") is not None

    @pytest.mark.asyncio
    async def test_transfer_from_remote_http_fail(self):
        m = KVSharingManager(enable_compression=False)
        mock_resp = MagicMock()
        mock_resp.status_code = 500
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            result = await m.transfer_from_remote("c1", "node_1", "node_2")
        assert result is False

    @pytest.mark.asyncio
    async def test_transfer_from_remote_exception(self):
        m = KVSharingManager(enable_compression=False)
        mock_ac_class = _make_mock_client(side_effect=Exception("timeout"))
        with patch("httpx.AsyncClient", mock_ac_class):
            result = await m.transfer_from_remote("c1", "node_1", "node_2")
        assert result is False

    @pytest.mark.asyncio
    async def test_transfer_from_remote_unreachable(self):
        m = KVSharingManager(enable_compression=False)
        mock_ac_class = _make_mock_client(side_effect=httpx.ConnectError("unreachable"))
        with patch("httpx.AsyncClient", mock_ac_class):
            result = await m.transfer_from_remote("c1", "192.0.2.1", "192.0.2.2")
        assert result is False


class TestKVSharingManagerWarmCache:
    @pytest.mark.asyncio
    async def test_warm_cache_success(self):
        m = KVSharingManager(enable_compression=False)
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            results = await m.warm_cache("test-model", ["prompt1", "prompt2"], ["node_1"])
        assert results["success"] == 2
        assert results["failed"] == 0

    @pytest.mark.asyncio
    async def test_warm_cache_partial_failure(self):
        m = KVSharingManager(enable_compression=False)
        call_count = 0

        async def mock_post(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            resp = MagicMock()
            resp.status_code = 200 if call_count % 2 == 1 else 500
            return resp

        mock_client = AsyncMock()
        mock_client.post = mock_post
        mock_client.__aenter__ = AsyncMock(return_value=mock_client)
        mock_client.__aexit__ = AsyncMock(return_value=False)
        mock_ac_class = MagicMock(return_value=mock_client)

        with patch("httpx.AsyncClient", mock_ac_class):
            results = await m.warm_cache("test-model", ["p1"], ["node_1", "node_2"])
        assert results["success"] >= 1
        assert results["failed"] >= 1

    @pytest.mark.asyncio
    async def test_warm_cache_exception(self):
        m = KVSharingManager(enable_compression=False)
        mock_ac_class = _make_mock_client(side_effect=Exception("connection error"))
        with patch("httpx.AsyncClient", mock_ac_class):
            results = await m.warm_cache("test-model", ["p1"], ["node_1"])
        assert results["failed"] == 1

    @pytest.mark.asyncio
    async def test_warm_cache_unreachable(self):
        m = KVSharingManager(enable_compression=False)
        mock_ac_class = _make_mock_client(side_effect=httpx.ConnectError("unreachable"))
        with patch("httpx.AsyncClient", mock_ac_class):
            result = await m.warm_cache("test", ["hello"], ["192.0.2.1"])
        assert result["failed"] >= 1


class TestKVSharingManagerDeserialize:
    def test_deserialize_entry(self):
        m = KVSharingManager(enable_compression=False)
        data = {
            "cache_id": "d1",
            "model_name": "model-x",
            "prompt_hash": "h1",
            "prompt_prefix": "prefix",
            "shards": [
                {
                    "shard_id": "s1",
                    "model_name": "model-x",
                    "layer_index": 0,
                    "node_id": "n1",
                    "token_count": 10,
                    "size_bytes": 100,
                    "created_at": time.time(),
                }
            ],
            "total_tokens": 10,
            "total_size_bytes": 100,
            "created_at": time.time(),
            "ttl_seconds": 3600.0,
            "access_count": 5,
        }
        entry = m._deserialize_entry(data)
        assert entry.cache_id == "d1"
        assert len(entry.shards) == 1
        assert entry.access_count == 5


class TestKVSharingManagerStats:
    def test_get_stats(self):
        m = KVSharingManager(enable_compression=False)
        m.store_local(_make_entry(total_size_bytes=1024 * 1024))
        stats = m.get_stats()
        assert stats["local_entries"] == 1
        assert stats["local_size_mb"] > 0
        assert stats["compression_enabled"] is False


class TestKVSharingManagerPersistence:
    def test_save_writes_json(self, tmp_path):
        m = KVSharingManager(enable_compression=False, persist_path=str(tmp_path / "kv.json"))
        m.store_local(_make_entry(cache_id="c1", prompt_hash="h1"))
        m.store_local(_make_entry(cache_id="c2", prompt_hash="h2"))
        ok = m.save()
        assert ok is True
        import json

        data = json.loads((tmp_path / "kv.json").read_text(encoding="utf-8"))
        assert data["entry_count"] == 2
        assert {e["cache_id"] for e in data["entries"]} == {"c1", "c2"}

    def test_load_restores_entries(self, tmp_path):
        m1 = KVSharingManager(enable_compression=False, persist_path=str(tmp_path / "kv.json"))
        m1.store_local(_make_entry(cache_id="c1", prompt_hash="h1", prompt_prefix="Hello"))
        m1.store_local(_make_entry(cache_id="c2", prompt_hash="h2", prompt_prefix="World"))
        assert m1.save() is True

        m2 = KVSharingManager(enable_compression=False, persist_path=str(tmp_path / "kv.json"))
        restored = m2.load()
        assert restored == 2
        assert m2.lookup_local("test-model", "h1") is not None
        assert m2.lookup_local("test-model", "h2") is not None
        # prefix + tokens preserved
        e = m2.lookup_local("test-model", "h1")
        assert e.prompt_prefix == "Hello"

    def test_load_missing_file(self, tmp_path):
        m = KVSharingManager(enable_compression=False, persist_path=str(tmp_path / "nope.json"))
        assert m.load() == 0
        assert len(m._local_cache) == 0

    def test_load_skips_expired(self, tmp_path):
        m1 = KVSharingManager(enable_compression=False, persist_path=str(tmp_path / "kv.json"))
        m1.store_local(_make_entry(cache_id="fresh", prompt_hash="hf", ttl_seconds=3600.0))
        m1.store_local(_make_entry(cache_id="stale", prompt_hash="hs", ttl_seconds=0.01))
        assert m1.save() is True
        time.sleep(0.02)

        m2 = KVSharingManager(enable_compression=False, persist_path=str(tmp_path / "kv.json"))
        restored = m2.load()
        # expired "stale" skipped at load time
        assert restored == 1
        assert m2.lookup_local("test-model", "hf") is not None
        assert m2.lookup_local("test-model", "hs") is None

    def test_save_skips_expired(self, tmp_path):
        m = KVSharingManager(enable_compression=False, persist_path=str(tmp_path / "kv.json"))
        m.store_local(_make_entry(cache_id="stale", prompt_hash="hs", ttl_seconds=0.01))
        time.sleep(0.02)
        assert m.save() is True
        import json

        data = json.loads((tmp_path / "kv.json").read_text(encoding="utf-8"))
        assert data["entry_count"] == 0

    def test_dirty_flag_reset_on_save(self, tmp_path):
        m = KVSharingManager(enable_compression=False, persist_path=str(tmp_path / "kv.json"))
        m.store_local(_make_entry())
        assert m._dirty is True
        m.save()
        assert m._dirty is False

    def test_default_persist_path(self):
        # No persist_path -> defaults to ~/.fusion/multi-node/kv_cache.json (not actually written here)
        m = KVSharingManager(enable_compression=False)
        assert m._persist_path.name == "kv_cache.json"
        assert ".fusion" in str(m._persist_path)


class TestKVCacheWarmScheduler:
    def test_record_prompt(self):
        m = KVSharingManager(enable_compression=False)
        s = KVCacheWarmScheduler(m)
        s.record_prompt("Hello world")
        assert "Hello world" in s._hot_prompts

    def test_get_hot_prompts(self):
        m = KVSharingManager(enable_compression=False)
        s = KVCacheWarmScheduler(m)
        for _ in range(5):
            s.record_prompt("hot prompt")
        for _ in range(2):
            s.record_prompt("cold prompt")
        hot = s.get_hot_prompts(threshold=3)
        assert "hot prompt" in hot
        assert "cold prompt" not in hot

    def test_get_hot_prompts_max_count(self):
        m = KVSharingManager(enable_compression=False)
        s = KVCacheWarmScheduler(m)
        for i in range(20):
            for _ in range(5):
                s.record_prompt(f"prompt_{i}")
        hot = s.get_hot_prompts(threshold=3, max_count=5)
        assert len(hot) == 5

    def test_stop(self):
        m = KVSharingManager(enable_compression=False)
        s = KVCacheWarmScheduler(m)
        s._running = True
        s.stop()
        assert s._running is False

    @pytest.mark.asyncio
    async def test_start_and_stop(self):
        m = KVSharingManager(enable_compression=False)
        s = KVCacheWarmScheduler(m)
        task = asyncio.create_task(s.start(interval=0.1, nodes=["n1"]))
        await asyncio.sleep(0.05)
        s.stop()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        assert s._running is False


# P1-22 (audit §6.6): cross-node KV call exception classification + consecutive failure counting + threshold alerting.
class TestKVSharingManagerP122:
    @pytest.mark.asyncio
    async def test_lookup_remote_500_increments_fail_count(self):
        m = KVSharingManager(enable_compression=False)
        mock_resp = MagicMock()
        mock_resp.status_code = 500
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            await m.lookup_remote("test-model", "hash1", ["node_1"])
        assert m._remote_fail_counts.get("node_1") == 1, "5xx 应累连续失败计数"

    @pytest.mark.asyncio
    async def test_lookup_remote_exception_increments_fail_count(self):
        m = KVSharingManager(enable_compression=False)
        mock_ac_class = _make_mock_client(side_effect=httpx.ConnectError("connection refused"))
        with patch("httpx.AsyncClient", mock_ac_class):
            await m.lookup_remote("test-model", "hash1", ["node_1"])
        assert m._remote_fail_counts.get("node_1") == 1, "传输异常应累连续失败计数"

    @pytest.mark.asyncio
    async def test_consecutive_failures_threshold_alert(self):
        m = KVSharingManager(enable_compression=False)
        m._REMOTE_FAIL_ALERT_THRESHOLD = 3
        mock_resp = MagicMock()
        mock_resp.status_code = 503
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            for _ in range(3):
                await m.lookup_remote("test-model", "hash1", ["bad-node"])
        assert m._remote_fail_counts.get("bad-node") == 3, "3 次失败应累计"
        # Threshold of 3 — the consecutive-failure alert log should already have fired (verify the counter; logging is
        # the logger's job).

    @pytest.mark.asyncio
    async def test_success_clears_fail_count(self):
        m = KVSharingManager(enable_compression=False)
        # Two failures first (below threshold 3)
        fail_resp = MagicMock()
        fail_resp.status_code = 503
        fail_client = _make_mock_client(fail_resp)
        with patch("httpx.AsyncClient", fail_client):
            await m.lookup_remote("test-model", "hash1", ["node_x"])
            await m.lookup_remote("test-model", "hash1", ["node_x"])
        assert m._remote_fail_counts.get("node_x") == 2
        # Then success -> counter resets to zero
        ok_resp = MagicMock()
        ok_resp.status_code = 200
        ok_resp.json.return_value = {"found": True, "entry": m._serialize_entry(_make_entry())}
        ok_client = _make_mock_client(ok_resp)
        with patch("httpx.AsyncClient", ok_client):
            await m.lookup_remote("test-model", "hash1", ["node_x"])
        assert m._remote_fail_counts.get("node_x") is None, "成功应清零连续失败计数"

    @pytest.mark.asyncio
    async def test_transfer_5xx_increments_fail_count(self):
        m = KVSharingManager(enable_compression=False)
        mock_resp = MagicMock()
        mock_resp.status_code = 500
        mock_ac_class = _make_mock_client(mock_resp)
        with patch("httpx.AsyncClient", mock_ac_class):
            result = await m.transfer_from_remote("c1", "src-node", "tgt-node")
        assert result is False
        assert m._remote_fail_counts.get("src-node") == 1, "transfer 5xx 应累源节点计数"

    @pytest.mark.asyncio
    async def test_transfer_exception_increments_fail_count(self):
        m = KVSharingManager(enable_compression=False)
        mock_ac_class = _make_mock_client(side_effect=httpx.TimeoutException("timed out"))
        with patch("httpx.AsyncClient", mock_ac_class):
            result = await m.transfer_from_remote("c1", "src-node", "tgt-node")
        assert result is False
        assert m._remote_fail_counts.get("src-node") == 1, "transfer 超时应累源节点计数"
