# GAP-7 (#33) S1 unit tests — KVShard tensor field + serialization round-trip + transport backends.
#
# Covers:
# - KVShard.tensor field round-trip (serialize -> deserialize, bytes intact)
# - Backward compat for tensor-less shards (legacy metadata bundle without a tensor key -> tensor=None)
# - SyntheticKVTransport determinism (same seed, same tensor) + import no-op returns True
# - get_kv_transport factory selects the backend via env

from __future__ import annotations

import asyncio

from fusion_multi_node.distributed_mlx.kv_cache_sharing import (
    KVCacheEntry,
    KVShard,
    KVSharingManager,
)
from fusion_multi_node.distributed_mlx.kv_tensor_transport import (
    MLXKVTransport,
    SyntheticKVTransport,
    get_kv_transport,
)


def _make_entry_with_tensor(tensor: bytes | None) -> KVCacheEntry:
    import time

    return KVCacheEntry(
        cache_id="c-tensor",
        model_name="llama-1b",
        prompt_hash="hash-tensor",
        prompt_prefix="Hello",
        total_tokens=32,
        total_size_bytes=1024,
        created_at=time.time(),
        ttl_seconds=3600.0,
        shards=[
            KVShard(
                shard_id="s0",
                model_name="llama-1b",
                layer_index=0,
                node_id="node-a",
                token_count=32,
                size_bytes=512,
                created_at=time.time(),
                tensor=tensor,
                is_compressed=tensor is not None,
            )
        ],
    )


class TestKVShardTensorSerialize:
    def test_tensor_round_trip(self):
        # Tensor bytes go through serialize (base64) -> deserialize back to the original bytes, fully preserved.
        mgr = KVSharingManager(cluster_token="tok", transport=SyntheticKVTransport())
        original = b"\x00\x01\x02\xff" * 128  # 512B including high bytes
        entry = _make_entry_with_tensor(original)
        serialized = mgr._serialize_entry(entry)
        restored = mgr._deserialize_entry(serialized)
        assert restored.shards[0].tensor == original
        assert restored.shards[0].is_compressed is True

    def test_no_tensor_backward_compat(self):
        # Legacy bundle without a tensor key -> deserialize yields tensor=None (backward compatible).
        mgr = KVSharingManager(cluster_token="tok", transport=SyntheticKVTransport())
        old_bundle = {
            "cache_id": "c-old",
            "model_name": "llama-1b",
            "prompt_hash": "h",
            "prompt_prefix": "Hi",
            "total_tokens": 8,
            "total_size_bytes": 256,
            "created_at": 0.0,
            "ttl_seconds": 3600.0,
            "shards": [
                {
                    "shard_id": "s0",
                    "model_name": "llama-1b",
                    "layer_index": 0,
                    "node_id": "node-a",
                    "token_count": 8,
                    "size_bytes": 256,
                    "created_at": 0.0,
                }
            ],
        }
        restored = mgr._deserialize_entry(old_bundle)
        assert restored.shards[0].tensor is None

    def test_serialize_without_tensor_omits_key(self):
        # Tensor-less shards do not write the tensor key on serialize (avoids legacy peers reading an unknown key).
        mgr = KVSharingManager(cluster_token="tok", transport=SyntheticKVTransport())
        entry = _make_entry_with_tensor(None)
        serialized = mgr._serialize_entry(entry)
        assert "tensor" not in serialized["shards"][0]


class TestSyntheticKVTransport:
    def test_export_deterministic(self):
        # Same cache_id+model+node always produces the same bytes.
        t = SyntheticKVTransport(tensor_size=512)

        async def _run():
            a = await t.export_tensor("c1", "llama-1b", "node-a")
            b = await t.export_tensor("c1", "llama-1b", "node-a")
            return a, b

        a, b = asyncio.run(_run())
        assert a is not None and a == b
        assert len(a) == 512

    def test_export_different_seed_differs(self):
        # Different node_id -> different seed -> different tensor.
        t = SyntheticKVTransport(tensor_size=256)

        async def _run():
            return await t.export_tensor("c1", "llama-1b", "node-a"), await t.export_tensor("c1", "llama-1b", "node-b")

        a, b = asyncio.run(_run())
        assert a != b

    def test_import_noop_returns_true(self):
        t = SyntheticKVTransport()

        async def _run():
            return await t.import_tensor("c1", "llama-1b", b"x" * 100, "node-a")

        assert asyncio.run(_run()) is True


class TestGetKVTransport:
    def test_default_synthetic(self, monkeypatch):
        monkeypatch.delenv("FUSION_KV_TENSOR_BACKEND", raising=False)
        t = get_kv_transport()
        assert isinstance(t, SyntheticKVTransport)

    def test_env_mlx(self, monkeypatch):
        monkeypatch.setenv("FUSION_KV_TENSOR_BACKEND", "mlx")
        t = get_kv_transport()
        assert isinstance(t, MLXKVTransport)

    def test_explicit_backend_overrides_env(self, monkeypatch):
        monkeypatch.setenv("FUSION_KV_TENSOR_BACKEND", "mlx")
        t = get_kv_transport("synthetic")
        assert isinstance(t, SyntheticKVTransport)


class TestExportImportBundle:
    def test_export_bundle_attaches_tensor(self):
        # export_bundle: tensor-less shards get tensors produced by the backend and merged into the bundle.
        mgr = KVSharingManager(
            cluster_token="tok",
            transport=SyntheticKVTransport(tensor_size=256),
        )
        mgr.store_local(_make_entry_with_tensor(None))

        async def _run():
            return await mgr.export_bundle("c-tensor", "llama-1b")

        bundle = asyncio.run(_run())
        assert bundle is not None
        assert "tensor" in bundle["shards"][0]
        assert bundle["shards"][0]["tensor_compress"] == "caveman"

    def test_import_bundle_stores_with_tensor(self):
        # import_bundle: bundle contains tensors -> deserialize -> store_local -> lookup returns them intact.
        mgr_src = KVSharingManager(
            cluster_token="tok",
            transport=SyntheticKVTransport(tensor_size=256),
        )
        mgr_dst = KVSharingManager(
            cluster_token="tok",
            transport=SyntheticKVTransport(),
        )
        mgr_src.store_local(_make_entry_with_tensor(None))

        async def _run():
            bundle = await mgr_src.export_bundle("c-tensor", "llama-1b")
            assert bundle is not None
            ok = await mgr_dst.import_bundle(bundle)
            return ok

        ok = asyncio.run(_run())
        assert ok is True
        restored = mgr_dst.lookup_local_by_id("c-tensor")
        assert restored is not None
        assert restored.shards[0].tensor is not None
        assert len(restored.shards[0].tensor) == 256

    # P2-4 (audit §6.3): after export_bundle merges tensors, _local_size_bytes must be reconciled in sync —
    # the old implementation only updated entry.total_size_bytes without reconciling -> the LRU gate debited by the old
    # smaller value while real usage exceeded max_local_cache_mb.
    def test_p2_4_export_bundle_syncs_local_size_bytes(self):
        import time

        # With total_size_bytes = sum of shard size_bytes (512), after exporting a 512B tensor -> 1024.
        entry = KVCacheEntry(
            cache_id="c-p2",
            model_name="llama-1b",
            prompt_hash="h-p2",
            prompt_prefix="Hi",
            total_tokens=32,
            total_size_bytes=512,  # = sum of shard size_bytes
            created_at=time.time(),
            ttl_seconds=3600.0,
            shards=[
                KVShard(
                    shard_id="s0",
                    model_name="llama-1b",
                    layer_index=0,
                    node_id="node-a",
                    token_count=32,
                    size_bytes=512,
                    created_at=time.time(),
                    tensor=None,
                )
            ],
        )
        mgr = KVSharingManager(
            cluster_token="tok",
            transport=SyntheticKVTransport(tensor_size=512),
        )
        mgr.store_local(entry)
        assert mgr._local_size_bytes == 512

        async def _run():
            return await mgr.export_bundle("c-p2", "llama-1b")

        asyncio.run(_run())
        # Merging a 512B tensor: shard.size_bytes 512->1024, total_size_bytes 512->1024,
        # _local_size_bytes must sync to 1024 (the old implementation stayed at 512 = 512 missing).
        assert mgr._local_size_bytes == 1024, f"P2-4 漏账: _local_size_bytes={mgr._local_size_bytes} 期望 1024"
        assert entry.total_size_bytes == 1024

    # P2-4: export_stream streaming export reconciles _local_size_bytes the same way (consistent with export_bundle).
    def test_p2_4_export_stream_syncs_local_size_bytes(self):
        import time

        entry = KVCacheEntry(
            cache_id="c-p2s",
            model_name="llama-1b",
            prompt_hash="h-p2s",
            prompt_prefix="Hi",
            total_tokens=32,
            total_size_bytes=512,
            created_at=time.time(),
            ttl_seconds=3600.0,
            shards=[
                KVShard(
                    shard_id="s0",
                    model_name="llama-1b",
                    layer_index=0,
                    node_id="node-a",
                    token_count=32,
                    size_bytes=512,
                    created_at=time.time(),
                    tensor=None,
                )
            ],
        )
        mgr = KVSharingManager(
            cluster_token="tok",
            transport=SyntheticKVTransport(tensor_size=256),
        )
        mgr.store_local(entry)
        assert mgr._local_size_bytes == 512

        async def _run():
            chunks = []
            async for chunk in mgr.export_stream("c-p2s", "llama-1b"):
                chunks.append(chunk)
            return chunks

        asyncio.run(_run())
        # Merging a 256B tensor: shard.size_bytes 512->768, total_size_bytes 512->768,
        # _local_size_bytes must sync to 768 (the old implementation stayed at 512 = 256 missing).
        assert mgr._local_size_bytes == 768, f"P2-4 流式漏账: _local_size_bytes={mgr._local_size_bytes} 期望 768"

    # P2-4: storing the same cache_id again first rolls back the old entry's bytes, avoiding duplicate accumulation.
    def test_p2_4_store_local_dedup_no_double_count(self):
        mgr = KVSharingManager(cluster_token="tok", max_local_cache_mb=4096.0)
        mgr.store_local(_make_entry_with_tensor(None))  # total_size_bytes=1024
        assert mgr._local_size_bytes == 1024
        # Storing the same cache_id again (e.g. a duplicate import_bundle) — old 1024 rolled back + new 1024 added, net
        # 1024.
        mgr.store_local(_make_entry_with_tensor(None))
        assert mgr._local_size_bytes == 1024, f"重复存储累积重复计数: {mgr._local_size_bytes}"


# P1-20 (audit §6.5): MLXKVTransport.import_tensor distinguishes degradation (404->True) from real failure
# (others->False).
class TestMLXKVTransportP1:
    def _make_mlx(self, resp_status, body=None, exc=None):
        t = MLXKVTransport(base_url="http://localhost:11432")

        class _Resp:
            status_code = resp_status

            def json(self):
                return body or {}

            @property
            def text(self):
                return ""

            def raise_for_status(self):
                import httpx as _hx

                if resp_status >= 400:
                    raise _hx.HTTPStatusError("err", request=None, response=self)

        class _Client:
            is_closed = False

            async def post(self, url, json=None, headers=None):
                if exc is not None:
                    raise exc
                return _Resp()

            async def aclose(self):
                pass

        t._client = _Client()
        return t

    def test_import_404_degrades_true(self):
        # 404 = upstream not yet implemented; degrade to the store_local fallback -> True (transfer not blocked).
        t = self._make_mlx(404)

        async def _run():
            return await t.import_tensor("c1", "llama-1b", b"x" * 100, "node-a")

        assert asyncio.run(_run()) is True, "404 降级应返 True"

    def test_import_5xx_returns_false(self):
        # P1-20: 5xx = real import failure; no longer masked by return True -> False.
        t = self._make_mlx(503)

        async def _run():
            return await t.import_tensor("c1", "llama-1b", b"x" * 100, "node-a")

        assert asyncio.run(_run()) is False, "5xx 真失败应返 False (不掩盖)"

    def test_import_conn_error_returns_false(self):
        # P1-20: connection refused = real import failure; no fallback degradation -> False.
        import httpx

        t = self._make_mlx(None, exc=httpx.ConnectError("connection refused"))

        async def _run():
            return await t.import_tensor("c1", "llama-1b", b"x" * 100, "node-a")

        assert asyncio.run(_run()) is False, "连接异常真失败应返 False"

    def test_import_timeout_returns_false(self):
        # P1-20: timeout = real import failure -> False.
        import httpx

        t = self._make_mlx(None, exc=httpx.TimeoutException("timed out"))

        async def _run():
            return await t.import_tensor("c1", "llama-1b", b"x" * 100, "node-a")

        assert asyncio.run(_run()) is False, "超时真失败应返 False"
