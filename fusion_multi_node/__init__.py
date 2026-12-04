# Fusion-Multi-Node — distributed Apple Silicon MLX cluster orchestration.
#
# Provides mDNS node discovery, FMP binary protocol routing,
# load-aware scheduling, KV cache sharing, Caveman compression,
# cluster observability, task auto-degradation, security sandbox,
# and storage volumes.
#
# Note (AR audit 2026-08-24, P0 remediation updated 2026-08-26):
# - MasterElection (P4 HA wired + GAP-1 full state sync): leader election + term/voted_for persistence +
# leader heartbeat broadcast + task snapshot push to standby + **full state sync** (nodes/kv_cache/banned_nodes).
# `start(ha_config=...)` enables multi-Master HA; 2+ explicitly configured Masters get always-on (standby keeps
# full topology, schedules on failover, gap ≤ election timeout). **Wired, not a prototype.**
# - StandbyMaster: **removed in v0.10.2** (zero-instantiation dead code, independent of the wired MasterElection).
# Current single-Master mode (`_election is None`) has no HA; multi-Master requires an explicit ha_config at start.
# - cloud_fallback / mcp_gateway / ast_diff / secure_transfer migration debt cleared (v0.12.2):
# receivers fusion-gateway #106 (Go gateway absorbs cloud adapter + MCP gateway) +
# fusion-cowork #61 (ast_diff + cluster_sync CLOSED and landed, self-contained without depending on multi-nodes).
# Dead modules deleted along with their re-exports and tests; no cloud scheduling path residue remains.
# **cluster_sync kept** (live — agent cross-node model sync routed via the master manifest;
# deleting it loses functionality).
# - autoscaler: **removed in v0.12.3** (unwired dead code — zero instantiation, routes always 503;
# depended on a nonexistent standby node pool, cloud elastic models do not fit a fixed Mac pool,
# no functionality lost by deletion).
# - PIPELINE parallelism: wired to fusion-mlx `/distributed/*` (upstream issues #621/#630 delivered closed),
# multi-node client stub wired + real E2E verified.
# - GAP-7 KV tensor cross-node transfer (v0.11.0, close #33): `sync_kv_cache` orchestrates via a pluggable backend
# (synthetic default / MLX real-tensor env-gated FUSION_KV_TENSOR_BACKEND=mlx pending upstream #650)
# source agent /api/kv/export → target /api/kv/import, returns True. The synthetic backend satisfies #33 acceptance
# (tensor round-trip); real tensors are an env-gated bonus.
# - issue #52 cross-node guard TRANSPORT primitives (v0.13.0): HKDF-SHA256 derives 3 independent MAC keys from
# cluster_token via domain separation (audit chain / rule epoch / confirm relay, no new secrets) for fusion-guard.
# multi-nodes only defines TRANSPORT + IDENTITY + KEY SCHEME — audit chain HMAC (chain segment fetch endpoint
# /api/v1/audit/chain) + cluster-wide rule epoch broadcast (/api/v1/rules/epoch) + cross-node confirm relay
# (/api/confirm). Layer boundary: guard implements federated chain verification / RuleSet reconcile / aggregation.
# 100% local/LAN, no cloud. **v0.14.0 epoch/confirm persistence** (rule_epoch.json atomic persist, restored at start;
# leader `_build_state_sync_payload` includes epoch+confirm, standby takes max epoch to prevent rollback) —
# fixes restart reset-to-zero / HA failover starting from 0.

__version__ = "0.20.24"
__app_name__ = "Fusion-Multi-Node"
