# Enhanced KV Cache Sharing — cross-node KV cache sharing and reuse.
#
# Addresses the memory bottleneck in distributed inference:
# 1. Cross-node KV cache read/write: share KV caches between nodes, avoid recomputation
# 2. Cache warmup: preload KV caches of high-frequency prompts to multiple nodes
# 3. Eviction policy: LRU + shard-size weighting
# 4. Cache compression: use Caveman compression to reduce transfer volume

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import os
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx

from fusion_multi_node.protocol import KVCacheSyncMessage
from fusion_multi_node.security.mtls import client_kwargs as mtls_client_kwargs
from fusion_multi_node.security.mtls import scheme as mtls_scheme
from fusion_multi_node.utils.auth import is_safe_outbound_host, sanitize_node_url_part

logger = logging.getLogger(__name__)

KV_SYNC_PROTOCOL = "fmp"

ALLOWED_SHARD_KEYS = {
    "shard_id",
    "model_name",
    "layer_index",
    "node_id",
    "token_count",
    "size_bytes",
    "created_at",
    "access_count",
    "last_access",
    "is_compressed",
}

# GAP-7 (#33): KVShard.tensor serialization keys — tensor payload base64 (after Caveman compression).
# ALLOWED_SHARD_KEYS holds metadata only; tensor is handled separately via _serialize_entry/_deserialize_entry
# (base64 encoding + compression flag), never enters the ALLOWED_SHARD_KEYS allowlist (avoids getattr leaking bytes).
TENSOR_KEY = "tensor"
COMPRESS_METHOD_KEY = "tensor_compress"


# KV cache shard.
@dataclass
class KVShard:
    shard_id: str
    model_name: str
    layer_index: int
    node_id: str
    token_count: int
    size_bytes: int
    created_at: float
    access_count: int = 0
    last_access: float = 0.0
    is_compressed: bool = False
    # GAP-7 (#33): tensor payload — real tensor bytes for cross-node KV transfer.
    # Default None (metadata-only shard, backward compatible); filled by synthetic/real tensor backends
    # (raw bytes after Caveman compression). base64-encoded into JSON on serialization, decoded back on read.
    tensor: bytes | None = None


# KV cache entry.
@dataclass
class KVCacheEntry:
    cache_id: str
    model_name: str
    prompt_hash: str
    prompt_prefix: str
    shards: list[KVShard] = field(default_factory=list)
    total_tokens: int = 0
    total_size_bytes: int = 0
    created_at: float = 0.0
    ttl_seconds: float = 3600.0
    access_count: int = 0

    @property
    def is_expired(self) -> bool:
        return time.time() - self.created_at > self.ttl_seconds


# KV cache sharing manager — cross-node KV cache reuse.
#
# Supports:
# - Local cache management (LRU eviction)
# - Remote cache lookup (via Node Agent)
# - Cache warmup (preload high-frequency prompts)
# - Cache compression (Caveman)
#
class KVSharingManager:
    def __init__(
        self,
        max_local_cache_mb: float = 4096.0,
        max_remote_lookup_ms: float = 50.0,
        enable_compression: bool = True,
        cluster_token: str = "",
        persist_path: str | None = None,
        transport: Any = None,
    ):
        self.max_local_cache_mb = max_local_cache_mb
        self.max_remote_lookup_ms = max_remote_lookup_ms
        self.enable_compression = enable_compression
        # Cross-node KV HTTP calls (lookup/transfer/warm) must pass the peer's BearerAuthMiddleware.
        # Missing token → all 401 (production agents enforce auth by default). AgentServer passes the shared cluster
        # token.
        self._cluster_token = cluster_token
        # GAP-7 (#33): KV tensor transport backend — synthetic default / MLX env-gated. Injected via ctor (tests can
        # swap stubs).
        if transport is None:
            from .kv_tensor_transport import get_kv_transport

            transport = get_kv_transport()
        self._transport = transport

        # Local cache
        self._local_cache: OrderedDict[str, KVCacheEntry] = OrderedDict()
        self._local_size_bytes: int = 0
        # H5: lock-free design. KVSharingManager is only called by agent_server (single asyncio event loop),
        # no to_thread/executor cross-thread entry; local cache read-modify-write is purely sync with no await,
        # cooperative single-thread scheduling never switches mid-sync-section → OrderedDict RMW is naturally atomic.
        self._lookup_index: dict[tuple[str, str], str] = {}

        # Remote node KV cache index
        self._remote_cache_index: dict[str, list[KVCacheEntry]] = {}

        # Warmup cache
        self._warm_cache: dict[str, KVCacheEntry] = {}

        # Compressor
        self._compressor = None
        if enable_compression:
            from .caveman_compress import CavemanCompressor

            self._compressor = CavemanCompressor()

        # Reused HTTP client
        self._http_client: httpx.AsyncClient | None = None

        # P1-9: disk persistence — agent restart can restore/warm local KV cache (audit §6.3).
        # A purely in-memory OrderedDict is lost on restart. save() writes JSON, load() restores at startup.
        # Default ~/.fusion/multi-node/kv_cache.json (same domain as tasks.json/election_state.json).
        self._persist_path: Path = (
            Path(persist_path) if persist_path else Path.home() / ".fusion" / "multi-node" / "kv_cache.json"
        )
        self._dirty: bool = False
        # P1-22 (audit §6.6): cross-node KV calls silently swallowed exceptions → classification +
        # consecutive-failure counting + threshold alert. _remote_fail_counts[node_id] = consecutive failures;
        # at _REMOTE_FAIL_ALERT_THRESHOLD (3) raise a warning (network partitions/peer outages must be ops-visible).
        # Success resets the counter.
        self._remote_fail_counts: dict[str, int] = {}
        self._REMOTE_FAIL_ALERT_THRESHOLD = 3

    async def _get_http_client(self, timeout: float = 30.0) -> httpx.AsyncClient:
        if self._http_client is None or self._http_client.is_closed:
            self._http_client = httpx.AsyncClient(trust_env=False, timeout=timeout, **mtls_client_kwargs())
        return self._http_client

    # Auth headers for cross-node KV HTTP calls — Bearer shared cluster token.
    def _auth_headers(self) -> dict[str, str]:
        if self._cluster_token:
            return {"Authorization": f"Bearer {self._cluster_token}"}
        return {}

    async def close(self) -> None:
        if self._http_client and not self._http_client.is_closed:
            await self._http_client.aclose()
            self._http_client = None
        # GAP-7 (#33): close the tensor transport backend (MLX backend holds an httpx client).
        if self._transport is not None:
            try:
                await self._transport.close()
            except Exception as e:
                logger.debug(f"KV 张量后端关闭失败 (忽略): {e}")

    # ── P1-22 (audit §6.6): cross-node KV call exception classification + consecutive failure counting ──

    # Classify transient failures (429/5xx/timeout/connect refused) vs logic failures (4xx business errors),
    # log at warning (not silent debug).
    #
    # Consecutive failures reaching the threshold → alert-level warning (network partitions/peer outages must be
    # ops-visible).
    #
    def _classify_remote_fail(self, node_id: str, status_code: int | None, exc: Exception | None, op: str) -> None:
        transient = False
        if exc is not None:
            # Transport exceptions (ConnectError/Timeout/RemoteProtocolError) = transient network issues
            transient = isinstance(exc, (httpx.ConnectError, httpx.TimeoutException, httpx.RemoteProtocolError))
            kind = f"瞬时网络异常 ({type(exc).__name__})"
        else:
            # HTTP status code classification
            transient = status_code == 429 or (status_code is not None and status_code >= 500)
            kind = f"HTTP {status_code} ({'瞬时限流/服务过载' if transient else '逻辑失败'})"
        level = logger.warning
        self._remote_fail_counts[node_id] = self._remote_fail_counts.get(node_id, 0) + 1
        fails = self._remote_fail_counts[node_id]
        if fails >= self._REMOTE_FAIL_ALERT_THRESHOLD:
            level(
                f"P1-22 KV 跨节点 {op} 连续失败 {fails} 次 node={node_id} ({kind}) — "
                f"疑似网络分区或对端宕机, 请检查节点健康"
            )
        else:
            level(f"P1-22 KV 跨节点 {op} 失败 node={node_id} ({kind}): {str(exc)[:150] if exc else ''}")

    # Reset the consecutive failure counter on a successful call.
    def _mark_remote_success(self, node_id: str) -> None:
        self._remote_fail_counts.pop(node_id, None)

    # ── P1-9 disk persistence ──

    # Persist local KV cache (audit §6.3). Atomic write: tmp + os.replace. Skips expired entries.
    def save(self, path: str | None = None) -> bool:
        save_path = Path(path) if path else self._persist_path
        try:
            save_path.parent.mkdir(parents=True, exist_ok=True)
            entries = []
            for entry in self._local_cache.values():
                if entry.is_expired:
                    continue
                entries.append(self._serialize_entry(entry))
            data = {
                "saved_at": time.time(),
                "entry_count": len(entries),
                "entries": entries,
            }
            tmp = save_path.with_suffix(save_path.suffix + ".tmp")
            # P1-26 (audit §6.4): flush+fsync before replace, prevents losing persisted content if the OS page cache
            # never flushes before a crash (mirrors the config.py save pattern).
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, save_path)
            self._dirty = False
            logger.info(f"P1-9 KV 缓存落盘: {save_path} ({len(entries)} 条)")
            return True
        except Exception as e:
            logger.error(f"P1-9 KV 缓存落盘失败: {e}")
            return False

    # Restore local KV cache at startup (audit §6.3). Skips expired entries, does not overwrite existing cache_ids.
    def load(self, path: str | None = None) -> int:
        load_path = Path(path) if path else self._persist_path
        if not load_path.exists():
            logger.info(f"P1-9 KV 缓存恢复: 文件不存在 {load_path}, 跳过")
            return 0
        try:
            data = json.loads(load_path.read_text(encoding="utf-8"))
            entries = data.get("entries", [])
            restored = 0
            for item in entries:
                if item.get("cache_id") in self._local_cache:
                    continue
                entry = self._deserialize_entry(item)
                if entry.is_expired:
                    continue
                if self.store_local(entry):
                    restored += 1
            self._dirty = False
            logger.info(f"P1-9 KV 缓存恢复: {load_path} ({restored}/{len(entries)} 条)")
            return restored
        except Exception as e:
            logger.error(f"P1-9 KV 缓存恢复失败: {e}")
            return 0

    # ── Local cache management ──

    # Store a local KV cache entry.
    def store_local(self, entry: KVCacheEntry) -> bool:
        max_bytes = self.max_local_cache_mb * 1024 * 1024
        if entry.total_size_bytes > max_bytes:
            logger.warning(
                f"KV 缓存条目过大: {entry.total_size_bytes / 1024:.1f}KB > 容量 {max_bytes / 1024:.1f}KB，拒绝存储"
            )
            return False
        # P2-4 (audit §6.3): for a duplicate cache_id, back out the old entry's bytes first
        # (prevents repeated import_bundle calls from accumulating double counts).
        prev = self._local_cache.get(entry.cache_id)
        if prev is not None:
            self._local_size_bytes -= prev.total_size_bytes
        if self._local_size_bytes + entry.total_size_bytes > max_bytes:
            self._evict(entry.total_size_bytes)
        self._local_cache[entry.cache_id] = entry
        self._local_size_bytes += entry.total_size_bytes
        self._lookup_index[(entry.model_name, entry.prompt_hash)] = entry.cache_id
        self._dirty = True
        logger.debug(
            f"KV 缓存存储: {entry.model_name} ({entry.total_tokens} tokens, {entry.total_size_bytes / 1024:.1f}KB)"
        )
        return True

    # Look up a local KV cache entry.
    def lookup_local(self, model_name: str, prompt_hash: str) -> KVCacheEntry | None:
        cache_id = self._lookup_index.get((model_name, prompt_hash))
        if not cache_id:
            return None
        entry = self._local_cache.get(cache_id)
        if not entry:
            self._lookup_index.pop((model_name, prompt_hash), None)
            return None
        if entry.is_expired:
            self._local_cache.pop(entry.cache_id, None)
            self._local_size_bytes -= entry.total_size_bytes
            self._lookup_index.pop((model_name, prompt_hash), None)
            self._dirty = True
            return None
        entry.access_count += 1
        if entry.shards:
            entry.shards[-1].last_access = time.time()
        self._local_cache.move_to_end(entry.cache_id)
        return entry

    # Look up a local KV cache entry by cache_id (used for cross-node transfer).
    def lookup_local_by_id(self, cache_id: str) -> KVCacheEntry | None:
        entry = self._local_cache.get(cache_id)
        if entry is None:
            return None
        if entry.is_expired:
            self._local_cache.pop(entry.cache_id, None)
            self._local_size_bytes -= entry.total_size_bytes
            self._lookup_index.pop((entry.model_name, entry.prompt_hash), None)
            return None
        return entry

    # Look up KV cache entries by prefix match (for cache reuse).
    def lookup_prefix(self, model_name: str, prefix: str) -> list[KVCacheEntry]:
        matches = []
        for entry in self._local_cache.values():
            if entry.model_name == model_name and entry.prompt_prefix.startswith(prefix) and not entry.is_expired:
                matches.append(entry)
        return matches

    # LRU cache eviction (single-threaded, no explicit lock needed).
    def _evict(self, needed_bytes: int) -> None:
        max_bytes = self.max_local_cache_mb * 1024 * 1024
        if needed_bytes > max_bytes:
            return
        while self._local_cache and self._local_size_bytes + needed_bytes > max_bytes:
            cache_id, entry = self._local_cache.popitem(last=False)
            self._local_size_bytes -= entry.total_size_bytes
            self._lookup_index.pop((entry.model_name, entry.prompt_hash), None)
            self._dirty = True
            logger.debug(f"KV 缓存淘汰: {cache_id} ({entry.total_size_bytes / 1024:.1f}KB)")

    # ── Remote cache lookup ──

    # Look up a KV cache entry on remote nodes.
    async def lookup_remote(
        self,
        model_name: str,
        prompt_hash: str,
        nodes: list[str],
    ) -> tuple[KVCacheEntry, str] | None:
        client = await self._get_http_client(self.max_remote_lookup_ms / 1000)

        for node_id in nodes:
            try:
                safe_node = sanitize_node_url_part(node_id)
                # H3 (AR #24): outbound SSRF guard — blocks cloud-metadata/link-local and other malicious hosts
                if not is_safe_outbound_host(safe_node):
                    logger.warning(f"远程 KV 查询跳过非安全对端: {node_id!r}")
                    continue
                resp = await client.post(
                    f"{mtls_scheme()}://{safe_node}:11458/api/kv/lookup",
                    json={
                        "model_name": model_name,
                        "prompt_hash": prompt_hash,
                    },
                    headers=self._auth_headers(),
                )
                if resp.status_code == 200:
                    data = resp.json()
                    if data.get("found"):
                        entry = self._deserialize_entry(data["entry"])
                        self._mark_remote_success(node_id)
                        return entry, node_id
                else:
                    # P1-22: non-200 logged at warning (not silent debug) + consecutive failure counting.
                    self._classify_remote_fail(node_id, resp.status_code, None, "lookup")
            except Exception as e:
                # P1-22: transport exception classification + counting (debug→warning, partitions must be ops-visible).
                self._classify_remote_fail(node_id, None, e, "lookup")

        return None

    # Pull a KV cache from source_node and store locally (target = this node).
    #
    # Pull model: POST source_node /api/kv/transfer → source node returns the serialized entry →
    # this node store_local. The source node's route only looks up locally and returns; no second callback (avoids
    # recursion).
    # source_node must be a bare hostname (router appends :11458), not host:port.
    #
    async def transfer_from_remote(
        self,
        cache_id: str,
        source_node: str,
        target_node: str,
    ) -> bool:
        try:
            client = await self._get_http_client(30.0)
            safe_source = sanitize_node_url_part(source_node)
            # H3 (AR #24): outbound SSRF guard — blocks cloud-metadata/link-local and other malicious source hosts
            if not is_safe_outbound_host(safe_source):
                logger.warning(f"KV 传输跳过非安全源节点: {source_node!r}")
                return False
            resp = await client.post(
                f"{mtls_scheme()}://{safe_source}:11458/api/kv/transfer",
                json={
                    "cache_id": cache_id,
                    "target_node": target_node,
                    "compress": self.enable_compression,
                    "protocol": KV_SYNC_PROTOCOL,
                },
                headers=self._auth_headers(),
            )
            if resp.status_code != 200:
                # P1-22: non-200 classification (429/5xx transient vs 4xx logic) + consecutive failure counting.
                self._classify_remote_fail(source_node, resp.status_code, None, "transfer")
                return False
            data = resp.json()
            entry = self._deserialize_entry(data["entry"])
            stored = self.store_local(entry)
            if not stored:
                logger.warning(f"KV 传输 store_local 失败 {source_node} → {target_node}: cache_id={cache_id}")
                return False
            self._mark_remote_success(source_node)
            logger.info(f"KV 传输成功 {source_node} → {target_node}: cache_id={cache_id}")
            return True
        except Exception as e:
            # P1-22: transport exception classification + consecutive failure counting (error→warning, not silently
            # swallowed).
            self._classify_remote_fail(source_node, None, e, "transfer")
            return False

    # Build an FMP-protocol KV cache sync message.
    def sync_to_cluster(self, cache_id: str, model_name: str, source_node_id: str) -> KVCacheSyncMessage:
        entry = self._local_cache.get(cache_id)
        if not entry:
            logger.warning(f"KV 缓存同步: cache_id={cache_id} 未找到本地缓存")
            size_mb = 0.0
        else:
            size_mb = entry.total_size_bytes / (1024 * 1024)

        sync_msg = KVCacheSyncMessage(
            cache_id=cache_id,
            model_name=model_name,
            source_node_id=source_node_id,
            size_mb=size_mb,
            protocol=KV_SYNC_PROTOCOL,
        )
        logger.info(
            f"M9-04 FMP KV 缓存同步消息: cache_id={cache_id} "
            f"model={model_name} source={source_node_id} "
            f"size={size_mb:.1f}MB protocol={sync_msg.protocol}"
        )
        return sync_msg

    # ── Cache warmup ──

    # Preload KV caches of high-frequency prompts to multiple nodes.
    async def warm_cache(
        self,
        model_name: str,
        prompts: list[str],
        nodes: list[str],
    ) -> dict[str, Any]:
        results = {"success": 0, "failed": 0, "details": []}
        client = await self._get_http_client(60.0)

        for prompt in prompts:
            # P1-3 (audit §3.7): warm_cache pushes prompts cross-node — optional PII scrubbing.
            # KVSharingManager is constructed on the agent side without a master ClusterConfig; reuse the env gate
            # FUSION_HTTP_PII_SCRUB=1 (same semantics as master config security.http_pii_scrub), off by default.
            warm_prompt = prompt
            if os.environ.get("FUSION_HTTP_PII_SCRUB") == "1":
                from fusion_multi_node.security.data_scrubber import DataScrubber

                scrubbed, hits = DataScrubber().scrub_text(prompt)
                if hits:
                    warm_prompt = scrubbed
                    logger.info(f"P1-3 warm_cache prompt 脱敏命中: {hits}")
            prompt_hash = hashlib.sha256(warm_prompt.encode("utf-8")).hexdigest()[:16]
            for node_id in nodes:
                try:
                    safe_node = sanitize_node_url_part(node_id)
                    # H3 (AR #24): outbound SSRF guard — blocks cloud-metadata/link-local and other malicious hosts
                    if not is_safe_outbound_host(safe_node):
                        logger.warning(f"缓存预热跳过非安全对端: {node_id!r}")
                        results["failed"] += 1
                        continue
                    resp = await client.post(
                        f"{mtls_scheme()}://{safe_node}:11458/api/kv/warm",
                        json={
                            "model_name": model_name,
                            "prompt": warm_prompt,
                            "prompt_hash": prompt_hash,
                        },
                        headers=self._auth_headers(),
                    )
                    if resp.status_code == 200:
                        results["success"] += 1
                        self._mark_remote_success(node_id)
                        results["details"].append(
                            {
                                "node": node_id,
                                "prompt": warm_prompt[:50],
                                "status": "ok",
                            }
                        )
                    else:
                        results["failed"] += 1
                        # P1-22: non-200 classification (429/5xx transient vs 4xx logic) + consecutive failure counting.
                        self._classify_remote_fail(node_id, resp.status_code, None, "warm")
                except Exception as e:
                    results["failed"] += 1
                    # P1-22: transport exception classification + consecutive failure counting (warning, not silently
                    # swallowed).
                    self._classify_remote_fail(node_id, None, e, "warm")

        logger.info(f"KV 缓存预热: {results['success']} 成功, {results['failed']} 失败")
        return results

    # ── Cache stats ──

    # Get KV cache statistics.
    def get_stats(self) -> dict[str, Any]:
        total_shards = sum(len(e.shards) for e in self._local_cache.values())
        return {
            "local_entries": len(self._local_cache),
            "local_size_mb": round(self._local_size_bytes / (1024 * 1024), 1),
            "local_max_mb": self.max_local_cache_mb,
            "total_shards": total_shards,
            "remote_indexed_nodes": len(self._remote_cache_index),
            "warm_cache_entries": len(self._warm_cache),
            "compression_enabled": self.enable_compression,
            "tensor_backend": getattr(self._transport, "name", "unknown"),
        }

    # ── GAP-7 (#33) tensor-level KV cross-node export/import ──

    # Source node exports a KV cache bundle (with tensors) for cross-node transfer.
    #
    # Look up the local cache → produce tensors per shard via the transport backend → serialize the bundle with tensor.
    # Returns None = cache_id not found locally.
    #
    async def export_bundle(self, cache_id: str, model_name: str) -> dict[str, Any] | None:
        entry = self.lookup_local_by_id(cache_id)
        if entry is None:
            logger.warning(f"GAP-7 KV 导出: cache_id={cache_id} 本地未找到")
            return None
        node_id = self._node_id_for_export(entry)
        # Produce tensors for shards missing them via the backend (synthetic/MLX); shards that already have tensors pass
        # through (avoid regeneration).
        old_total = entry.total_size_bytes
        for shard in entry.shards:
            if shard.tensor is None:
                tensor = await self._transport.export_tensor(cache_id, shard.model_name, node_id)
                if tensor is not None:
                    shard.tensor = tensor
                    shard.is_compressed = self.enable_compression
                    # Fold tensor bytes into size_bytes (transfer accounting)
                    shard.size_bytes += len(tensor)
        # Fold tensors into the entry's total bytes (transfer accounting + target memory budget)
        self._recompute_entry_size(entry)
        # P2-4 (audit §6.3): sync _local_size_bytes after folding in tensors — the old code only updated
        # entry.total_size_bytes without adjusting _local_size_bytes (the LRU budget tracker), so the source-side
        # LRU gate (store_local/evict) subtracted against the stale smaller value → real usage exceeded
        # max_local_cache_mb with no eviction. The entry is already in the local cache on export; credit the delta.
        self._sync_local_size_delta(entry, old_total)
        bundle = self._serialize_entry(entry)
        logger.info(
            f"GAP-7 KV 导出 bundle: cache_id={cache_id} model={model_name} "
            f"shards={len(entry.shards)} size={entry.total_size_bytes}B backend={getattr(self._transport, 'name', '?')}"
        )
        return bundle

    # Target node imports a KV cache bundle (with tensors) and stores locally.
    #
    # Deserialize → consume tensors via the transport backend (MLX loads into the local engine / synthetic no-op) →
    # store_local (LRU + max_local_cache_mb hard budget gate). Returns False = budget exceeded or parse failure.
    #
    async def import_bundle(self, bundle: dict[str, Any]) -> bool:
        try:
            entry = self._deserialize_entry(bundle)
        except Exception as e:
            logger.error(f"GAP-7 KV 导入反序列化失败: {e}")
            return False
        node_id = self._node_id_for_export(entry)
        # Consume tensors via the backend (MLX loads into the local engine; synthetic no-op) — storage is not blocked.
        for shard in entry.shards:
            if shard.tensor is not None:
                await self._transport.import_tensor(entry.cache_id, shard.model_name, shard.tensor, node_id)
        stored = self.store_local(entry)
        if not stored:
            logger.warning(
                f"GAP-7 KV 导入 store_local 拒绝 (预算超限): cache_id={entry.cache_id} size={entry.total_size_bytes}B"
            )
            return False
        logger.info(
            f"GAP-7 KV 导入成功: cache_id={entry.cache_id} model={entry.model_name} "
            f"shards={len(entry.shards)} size={entry.total_size_bytes}B"
        )
        return True

    # ── P0-3 (audit §4.3): KV tensor streaming binary protocol — replaces the base64+JSON single-POST full
    # materialization ──
    # The old _serialize_entry (base64 into JSON) materialized the whole bundle in memory; a 500MB tensor → 1.5GB JSON
    # parse peak.
    # Streaming protocol: header JSON metadata (no tensors) + each shard's raw tensor bytes concatenated in order,
    # produced/consumed chunk-by-chunk, never materializing the full bundle.
    # Format:
    #   8B magic b"FMUKVT01" + 4B big-endian uint32 metadata_len + metadata JSON bytes
    #   metadata = {"entry": <entry fields without shards>,
    #               "shards": [{<shard fields without tensor>, "tensor_len": N}]}
    #   Followed by each shard's tensor_len raw bytes in order (len=0 means no payload;
    #   legacy peers fall back to JSON).
    KV_STREAM_MAGIC = b"FMUKVT01"
    KV_STREAM_VERSION = 1

    # Source node streams a KV cache export (with tensors) — async generator yields bytes chunk-by-chunk, no full
    # materialization.
    #
    # Yields the metadata header JSON (no tensors) first, then produces tensors per shard via the backend and yields raw
    # bytes in chunks.
    # Compared to the old export_bundle (base64+JSON full materialization), peak memory drops sharply; real 8B models
    # (200-500MB) become feasible.
    #
    async def export_stream(self, cache_id: str, model_name: str):
        entry = self.lookup_local_by_id(cache_id)
        if entry is None:
            logger.warning(f"P0-3 KV 流式导出: cache_id={cache_id} 本地未找到")
            return
        node_id = self._node_id_for_export(entry)
        # First produce tensors per shard via the backend (synthetic/MLX if missing), collect metadata + tensor bytes
        # (small tensors can be produced in one shot; chunking is a future optimization)
        shard_metas = []
        tensors = []
        old_total = entry.total_size_bytes
        for shard in entry.shards:
            if shard.tensor is None:
                tensor = await self._transport.export_tensor(cache_id, shard.model_name, node_id)
                if tensor is not None:
                    shard.tensor = tensor
                    shard.is_compressed = self.enable_compression
                    shard.size_bytes += len(tensor)
            t = shard.tensor or b""
            shard_d = {k: getattr(shard, k) for k in ALLOWED_SHARD_KEYS if hasattr(shard, k)}
            shard_d["tensor_len"] = len(t)
            shard_d[COMPRESS_METHOD_KEY] = "caveman" if shard.is_compressed else "none"
            shard_metas.append(shard_d)
            tensors.append(t)
        self._recompute_entry_size(entry)
        # P2-4 (audit §6.3): streaming export credits _local_size_bytes the same way (consistent with export_bundle).
        self._sync_local_size_delta(entry, old_total)
        metadata = {
            "version": self.KV_STREAM_VERSION,
            "entry": {
                "cache_id": entry.cache_id,
                "model_name": entry.model_name,
                "prompt_hash": entry.prompt_hash,
                "prompt_prefix": entry.prompt_prefix,
                "total_tokens": entry.total_tokens,
                "total_size_bytes": entry.total_size_bytes,
                "created_at": entry.created_at,
                "ttl_seconds": entry.ttl_seconds,
                "access_count": entry.access_count,
            },
            "shards": shard_metas,
        }
        meta_bytes = json.dumps(metadata, ensure_ascii=False).encode("utf-8")
        # Header: magic + metadata length (big-endian uint32) + metadata
        yield self.KV_STREAM_MAGIC + len(meta_bytes).to_bytes(4, "big") + meta_bytes
        # Per-shard tensor bytes (large tensors could be chunked; whole-block yield here — fine for synthetic/medium
        # tensors; true large-tensor optimization left to upstream #650)
        for t in tensors:
            if t:
                yield t
        logger.info(
            f"P0-3 KV 流式导出: cache_id={cache_id} shards={len(entry.shards)} "
            f"size={entry.total_size_bytes}B backend={getattr(self._transport, 'name', '?')}"
        )

    # Target node streaming import — consumes the byte stream from export_stream and stores locally.
    #
    # header_and_meta: already-read magic+length+metadata (the caller reads the header first to learn the metadata
    # length).
    # tensor_body_aiter: async iterator of remaining tensor bytes (yielded in chunks), consumed in metadata shard order.
    # Returns True = stored (store_local budget gate); False = parse failure or budget exceeded.
    #
    async def import_stream(self, header_and_meta: bytes, tensor_body_aiter):
        if not header_and_meta.startswith(self.KV_STREAM_MAGIC):
            logger.warning("P0-3 KV 流式导入: magic 头不匹配, 拒绝")
            return False
        try:
            meta_len = int.from_bytes(header_and_meta[8:12], "big")
            meta_bytes = header_and_meta[12 : 12 + meta_len]
            metadata = json.loads(meta_bytes.decode("utf-8"))
        except Exception as e:
            logger.error(f"P0-3 KV 流式导入: 元数据解析失败: {e}")
            return False
        shard_metas = metadata.get("shards", [])
        # Read tensor_len bytes per shard in order from tensor_body_aiter, streaming without materializing everything
        shard_tensors = []
        async_gen = tensor_body_aiter.__aiter__() if hasattr(tensor_body_aiter, "__aiter__") else tensor_body_aiter
        try:
            for sm in shard_metas:
                need = int(sm.get("tensor_len", 0))
                if need <= 0:
                    shard_tensors.append(None)
                    continue
                got = bytearray()
                while len(got) < need:
                    try:
                        chunk = await async_gen.__anext__()
                    except StopAsyncIteration:
                        break
                    if not chunk:
                        continue
                    got.extend(chunk)
                shard_tensors.append(bytes(got[:need]) if len(got) >= need else None)
        except Exception as e:
            logger.error(f"P0-3 KV 流式导入: 张量流消费失败: {e}")
            return False
        # Rebuild entry + load tensors via the backend (MLX loads into the local engine / synthetic no-op) + store_local
        shards = []
        for sm, t in zip(shard_metas, shard_tensors):
            filtered = {k: v for k, v in sm.items() if k in ALLOWED_SHARD_KEYS}
            if t is not None:
                filtered["tensor"] = t
                filtered["is_compressed"] = sm.get(COMPRESS_METHOD_KEY) == "caveman"
            shards.append(KVShard(**filtered))
        entry_meta = metadata.get("entry", {})
        entry = KVCacheEntry(
            cache_id=entry_meta.get("cache_id", ""),
            model_name=entry_meta.get("model_name", ""),
            prompt_hash=entry_meta.get("prompt_hash", ""),
            prompt_prefix=entry_meta.get("prompt_prefix", ""),
            shards=shards,
            total_tokens=entry_meta.get("total_tokens", 0),
            total_size_bytes=entry_meta.get("total_size_bytes", 0),
            created_at=entry_meta.get("created_at", time.time()),
            ttl_seconds=entry_meta.get("ttl_seconds", 3600.0),
            access_count=entry_meta.get("access_count", 0),
        )
        node_id = self._node_id_for_export(entry)
        for shard in entry.shards:
            if shard.tensor is not None:
                await self._transport.import_tensor(entry.cache_id, shard.model_name, shard.tensor, node_id)
        stored = self.store_local(entry)
        if not stored:
            logger.warning(
                f"P0-3 KV 流式导入 store_local 拒绝 (预算超限): cache_id={entry.cache_id} "
                f"size={entry.total_size_bytes}B"
            )
            return False
        logger.info(
            f"P0-3 KV 流式导入成功: cache_id={entry.cache_id} shards={len(entry.shards)} size={entry.total_size_bytes}B"
        )
        return True

    # Get the entry's owning node id (shard node_id first, else the first shard, else empty).
    def _node_id_for_export(self, entry: KVCacheEntry) -> str:
        for shard in entry.shards:
            if shard.node_id:
                return shard.node_id
        return entry.shards[0].node_id if entry.shards else ""

    # Recompute the entry's total bytes (after folding in tensors).
    def _recompute_entry_size(self, entry: KVCacheEntry) -> None:
        total = 0
        for shard in entry.shards:
            # size_bytes already includes the tensor (folded in by export_bundle); just sum here
            total += shard.size_bytes
        entry.total_size_bytes = total

    # P2-4 (audit §6.3): after exporting tensors, credit the entry's byte delta into _local_size_bytes.
    #
    # Tensors were folded into entry.total_size_bytes (via _recompute_entry_size), but _local_size_bytes
    # (the LRU budget tracker) was not synced → store_local/evict subtracted against the stale smaller value,
    # real usage exceeded max_local_cache_mb with no eviction. This function credits the (new-old) delta;
    # if the entry is not in the local cache (already popped before export), no adjustment is made.
    #
    def _sync_local_size_delta(self, entry: KVCacheEntry, old_total: int) -> None:
        delta = entry.total_size_bytes - old_total
        if delta == 0:
            return
        if entry.cache_id in self._local_cache:
            self._local_size_bytes += delta
            self._dirty = True
            logger.debug(
                f"P2-4 KV 导出补账: cache_id={entry.cache_id} delta={delta}B "
                f"_local_size_bytes={self._local_size_bytes}B"
            )

    # Serialize a KV cache entry for cross-node transfer.
    #
    # GAP-7 (#33): tensor payloads travel with their shards — base64 encoded (after Caveman compression) into JSON.
    # Shards without a tensor (metadata-only) omit the tensor key, backward compatible with legacy peers.
    #
    def _serialize_entry(self, entry: KVCacheEntry) -> dict:
        shards_out = []
        for s in entry.shards:
            shard_d = {k: getattr(s, k) for k in ALLOWED_SHARD_KEYS if hasattr(s, k)}
            if s.tensor is not None:
                tensor_b64 = base64.b64encode(s.tensor).decode("ascii")
                shard_d[TENSOR_KEY] = tensor_b64
                shard_d[COMPRESS_METHOD_KEY] = "caveman" if s.is_compressed else "none"
            shards_out.append(shard_d)
        return {
            "cache_id": entry.cache_id,
            "model_name": entry.model_name,
            "prompt_hash": entry.prompt_hash,
            "prompt_prefix": entry.prompt_prefix,
            "total_tokens": entry.total_tokens,
            "total_size_bytes": entry.total_size_bytes,
            "created_at": entry.created_at,
            "ttl_seconds": entry.ttl_seconds,
            "access_count": entry.access_count,
            "shards": shards_out,
        }

    def _deserialize_entry(self, data: dict) -> KVCacheEntry:
        shards = []
        for s in data.get("shards", []):
            filtered = {k: v for k, v in s.items() if k in ALLOWED_SHARD_KEYS}
            # GAP-7 (#33): tensor payload decode — base64 → bytes. The compression flag is_compressed is already in
            # metadata.
            tensor_b64 = s.get(TENSOR_KEY)
            if tensor_b64:
                try:
                    filtered["tensor"] = base64.b64decode(tensor_b64)
                except Exception as e:
                    logger.warning(f"KV 张量解码失败, 降级为无张量分片: {e}")
            shards.append(KVShard(**filtered))
        return KVCacheEntry(
            cache_id=data["cache_id"],
            model_name=data["model_name"],
            prompt_hash=data["prompt_hash"],
            prompt_prefix=data.get("prompt_prefix", ""),
            shards=shards,
            total_tokens=data.get("total_tokens", 0),
            total_size_bytes=data.get("total_size_bytes", 0),
            created_at=data.get("created_at", time.time()),
            ttl_seconds=data.get("ttl_seconds", 3600.0),
            access_count=data.get("access_count", 0),
        )


# KV cache warmup scheduler — automatically warms high-frequency prompts.
class KVCacheWarmScheduler:
    def __init__(self, manager: KVSharingManager):
        self.manager = manager
        self._hot_prompts: dict[str, int] = {}
        self._max_hot_prompts = 1000
        self._running = False

    # Record prompt usage frequency.
    def record_prompt(self, prompt: str) -> None:
        key = prompt[:100]
        self._hot_prompts[key] = self._hot_prompts.get(key, 0) + 1
        if len(self._hot_prompts) > self._max_hot_prompts:
            sorted_items = sorted(self._hot_prompts.items(), key=lambda x: x[1])
            self._hot_prompts = dict(sorted_items[len(sorted_items) // 2 :])

    # Get the high-frequency prompt list.
    def get_hot_prompts(self, threshold: int = 3, max_count: int = 10) -> list[str]:
        sorted_prompts = sorted(
            self._hot_prompts.items(),
            key=lambda x: -x[1],
        )
        return [p for p, c in sorted_prompts if c >= threshold][:max_count]

    # Start the warmup scheduler.
    async def start(self, interval: int = 300, nodes: list[str] | None = None) -> None:
        self._running = True
        while self._running:
            await asyncio.sleep(interval)
            hot = self.get_hot_prompts()
            if hot and nodes:
                await self.manager.warm_cache("default", hot, nodes)
                logger.info(f"自动预热: {len(hot)} 个 prompt")

    def stop(self) -> None:
        self._running = False
