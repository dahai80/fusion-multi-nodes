# Cluster MAC key derivation — derives independent MAC keys per primitive from cluster_token via HKDF-SHA256.
#
# issue #52 contract: multi-node exposes cross-node TRANSPORT primitives for fusion-guard to consume.
# MAC keys add no new independent secret — cluster_token is already the root of cluster-membership trust
# (loaded on every node, env-injected, rolling overlap). MACs under derived keys prove cluster membership
# (identity propagation contract).
#
# Domain-separated info labels → independent key per primitive (HKDF output independence: leaking one label does not
# spread).
# Rotating cluster_token rotates derived keys in sync; guard re-baselines (explicit in issue #52).
#
# Public surface:
# derive_audit_chain_key / derive_rule_epoch_key / derive_confirm_relay_key — 3 derived keys
# mac_payload / verify_mac — HMAC-SHA256 sign/verify (constant time)
# canonical_json — canonical JSON (sorted keys + no whitespace + ensure_ascii=False)
# post_confirm — helper for agent/guard → master /api/confirm POST

from __future__ import annotations

import hashlib
import hmac
import json
import logging

logger = logging.getLogger(__name__)

# Domain-separation labels — v1 suffix allows conflict-free future upgrades (v2 labels → new key space, old MACs
# invalid).
_AUDIT_CHAIN_INFO = b"fusion-multinode-audit-chain-v1"
_RULE_EPOCH_INFO = b"fusion-multinode-rule-epoch-v1"
_CONFIRM_RELAY_INFO = b"fusion-multinode-confirm-relay-v1"

_KEY_LEN = 32  # SHA256 → 32 bytes


# HKDF-SHA256 derivation — follows the key_exchange.py pattern (cryptography library).
def _hkdf_derive(secret: str, info: bytes) -> bytes:
    try:
        from cryptography.hazmat.primitives import hashes
        from cryptography.hazmat.primitives.kdf.hkdf import HKDF
    except ImportError as e:
        raise RuntimeError("HKDF 派生需要 cryptography 库") from e
    hkdf = HKDF(algorithm=hashes.SHA256(), length=_KEY_LEN, salt=None, info=info)
    return hkdf.derive(secret.encode("utf-8"))


def derive_audit_chain_key(cluster_token: str) -> bytes:
    return _hkdf_derive(cluster_token, _AUDIT_CHAIN_INFO)


def derive_rule_epoch_key(cluster_token: str) -> bytes:
    return _hkdf_derive(cluster_token, _RULE_EPOCH_INFO)


def derive_confirm_relay_key(cluster_token: str) -> bytes:
    return _hkdf_derive(cluster_token, _CONFIRM_RELAY_INFO)


# HMAC-SHA256 → hex string (carried in records/responses; constant-time comparison lives in verify_mac).
def mac_payload(key: bytes, canonical: bytes) -> str:
    return hmac.new(key, canonical, hashlib.sha256).hexdigest()


# Canonical JSON — sorted keys + no whitespace + ensure_ascii=False (Chinese not escaped).
#
# Signing input must be deterministic: key order/whitespace/escaping mismatch → MAC mismatch. guard and multi-node must
# use the same algorithm.
#
def canonical_json(payload: dict) -> bytes:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


# Constant-time MAC verification — empty/missing field → False (never raises).
#
# mac_hex accepts str (hexdigest) or bytes (ASCII hex) — after JSON deserialization callers usually pass
# str, but FMP/protobuf paths may pass bytes; normalize to avoid TypeError.
#
def verify_mac(key: bytes, canonical: bytes, mac_hex) -> bool:
    if not mac_hex:
        return False
    if isinstance(mac_hex, bytes):
        mac_hex = mac_hex.decode("ascii", errors="replace")
    expected = mac_payload(key, canonical)
    return hmac.compare_digest(expected, mac_hex)


# Helper for agent/guard → master /api/confirm POST — builds the MAC, sends, returns the ack.
#
# Invoked by guard orchestration (respects layer boundaries — multi-node only does TRANSPORT+KEY SCHEME; guard
# implements the consumer).
# The agent never auto-POSTs; guard triggers it holding the master address + cluster_token.
#
async def post_confirm(
    master_host: str,
    master_port: int,
    cluster_token: str,
    *,
    confirm_id: str,
    node_id: str,
    action: str,
    epoch: int,
    ts: str,
) -> dict:
    import httpx

    from fusion_multi_node.utils.auth import build_safe_url

    key = derive_confirm_relay_key(cluster_token)
    payload = {
        "confirm_id": confirm_id,
        "node_id": node_id,
        "action": action,
        "epoch": epoch,
        "ts": ts,
    }
    payload["mac"] = mac_payload(key, canonical_json(payload))
    url = build_safe_url("http", master_host, master_port, "/api/confirm")
    try:
        async with httpx.AsyncClient(trust_env=False, timeout=5.0) as client:
            resp = await client.post(url, json=payload, headers={"Authorization": f"Bearer {cluster_token}"})
            if resp.status_code == 200:
                return resp.json()
            logger.warning(f"confirm POST 到 master HTTP {resp.status_code}: {resp.text[:200]}")
            return {"status": "error", "code": resp.status_code}
    except Exception as e:
        logger.warning(f"confirm POST 到 master 异常: {e}")
        return {"status": "error", "reason": str(e)}
