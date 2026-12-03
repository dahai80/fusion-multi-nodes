# Audit log — append-only JSONL recording all security-relevant actions (GAP-8, re-audit 2026-08-26).
#
# Enterprise commercial production release blocker: the old implementation had no audit log — sensitive
# actions such as node register/approval/auth failure/permission denial/task submit/cancel left no trace
# and incidents could not be traced. This module closes that gap: append-only JSONL at
# `~/.fusion/multi-node/audit.log`, one event per line, fixed field set.
#
# Field contract:
# ts       ISO8601 timezone-aware timestamp
# actor    action initiator (node_id / "master" / "unknown" / ip)
# action   action type (register/join/approve/reject/auth_fail/permission_deny/task_submit/task_cancel/config_reload)
# path     request path
# method   HTTP method
# node_id  target node of the action (register/approval subject; may be empty for task actions)
# result   ok | denied | error
# detail   human-readable supplement (rejection reason / role etc.)
#
# Design constraints:
# - Append mode (open "a"), serialized by an in-process threading.Lock, no lost entries.
# - Write failure only logs a warning, never raises — the audit log must not take down the main request
# path (Rule 12 with security-log degradation: audit.log being unavailable must not make auth allow/deny itself fail).
# - Path can be overridden via the FUSION_AUDIT_LOG env var (for test isolation).

from __future__ import annotations

import hashlib
import json
import logging
import os
import threading
from datetime import UTC, datetime
from pathlib import Path

logger = logging.getLogger(__name__)

_DEFAULT_PATH = Path.home() / ".fusion" / "multi-node" / "audit.log"
_lock = threading.Lock()
_default: AuditLogger | None = None


# Module-level singleton — reuse one writer per process (same lock serializes writes to the same file).
def get_audit_logger() -> AuditLogger:
    global _default
    if _default is None:
        with _lock:
            if _default is None:
                _default = AuditLogger()
    return _default


# For tests — clear the singleton (tests changing FUSION_AUDIT_LOG must reset for it to take effect).
def reset_audit_logger() -> None:
    global _default
    with _lock:
        _default = None


# Append-only JSONL audit log. Thread-safe; write failures degrade without raising.
class AuditLogger:
    def __init__(self, log_path: str | None = None):
        env_path = os.environ.get("FUSION_AUDIT_LOG", "").strip()
        if log_path:
            self._path = Path(log_path)
        elif env_path:
            self._path = Path(env_path)
        else:
            self._path = _DEFAULT_PATH
        self._write_lock = threading.Lock()
        # P1-7 (audit §3.5): local write-failure counter — at threshold (3) the log level escalates to error to alert
        # ops.
        # AuditLogger has no observability handle (independent module), so local count + log-level escalation (same
        # pattern as P1-22).
        self._write_fail_count = 0
        self._WRITE_FAIL_ALERT_THRESHOLD = 3
        # issue #52 primitive 1 — HMAC chain segment: each record appends seq/prev_hash/mac; tampering with any
        # prior field breaks the next link.
        # Lazy chain_key derivation — the singleton may be constructed before cluster_token is injected (env is
        # deferred), so the token is fetched on first log.
        self._seq = 0
        self._prev_hash = ""
        self._chain_key: bytes | None = None
        self._chain_key_loaded = False

    @property
    def path(self) -> Path:
        return self._path

    # Lazily derives the HMAC chain key — from cluster_token via HKDF (cluster_key module).
    #
    # Token is fetched on first log; on failure (token not ready/missing lib) degrades to _chain_key=None
    # → this and subsequent records carry no chain fields, guard treats them as the unverified baseline
    # (not losing audit events takes priority).
    # After token rotation the process must rebuild the singleton (reset_audit_logger) to re-derive — known limitation
    # in v0.13.0.
    #
    def _ensure_chain_key(self) -> None:
        if self._chain_key_loaded:
            return
        try:
            from fusion_multi_node.security.cluster_key import derive_audit_chain_key
            from fusion_multi_node.utils.auth import load_or_create_token

            token = load_or_create_token()
            self._chain_key = derive_audit_chain_key(token)
        except Exception as e:
            # Degrade: no chain fields, guard treats as baseline. Never raises (do-not-lose-audit-events contract).
            logger.warning(f"审计链密钥派生失败, 降级无链字段: {e}")
            self._chain_key = None
        finally:
            self._chain_key_loaded = True

    # Canonical JSON over (record minus mac) — MAC signing input, must be deterministic.
    def _chain_payload(self, record: dict) -> bytes:
        from fusion_multi_node.security.cluster_key import canonical_json

        payload = {k: v for k, v in record.items() if k != "mac"}
        return canonical_json(payload)

    # Canonical JSON over the full record (mac included) — used for the rolling prev_hash anchor.
    #
    # Same algorithm as _chain_payload (canonical_json) but mac included — guard verifies:
    # sha256(_canonical_full(record)) == next prev_hash.
    #
    def _canonical_full(self, record: dict) -> bytes:
        from fusion_multi_node.security.cluster_key import canonical_json

        return canonical_json(record)

    # Writes one audit event. Never raises — failures only warn.
    def log(
        self,
        *,
        actor: str = "unknown",
        action: str,
        path: str = "",
        method: str = "",
        node_id: str = "",
        result: str = "ok",
        detail: str = "",
    ) -> None:
        event = {
            "ts": datetime.now(UTC).isoformat(),
            "actor": actor,
            "action": action,
            "path": path,
            "method": method,
            "node_id": node_id,
            "result": result,
            "detail": detail,
        }
        # issue #52 primitive 1 — HMAC chain segment: seq monotonic, prev_hash = sha256 of the full previous
        # record (mac included), mac = HMAC-SHA256 over (record minus mac). On chain computation failure degrade
        # to writing without chain fields (not losing audit events takes priority).
        # Tampering with any prior field → recomputed mac mismatch + next prev_hash chain break, guard detects both.
        try:
            self._ensure_chain_key()
            if self._chain_key is not None:
                from fusion_multi_node.security.cluster_key import mac_payload

                self._seq += 1
                event["seq"] = self._seq
                event["prev_hash"] = self._prev_hash
                event["mac"] = mac_payload(self._chain_key, self._chain_payload(event))
                # prev_hash rolling = sha256 of the full record (mac included) (anchor for the next link).
                self._prev_hash = hashlib.sha256(self._canonical_full(event)).hexdigest()
        except Exception as e:
            # Degrade: this record has no chain fields, guard treats as baseline. seq/prev_hash do not advance (next
            # record retries).
            logger.warning(f"审计链字段计算失败, 降级无链字段: {e}")
            event.pop("seq", None)
            event.pop("prev_hash", None)
            event.pop("mac", None)
        line = json.dumps(event, ensure_ascii=False)
        try:
            with self._write_lock:
                self._path.parent.mkdir(parents=True, exist_ok=True)
                with self._path.open("a", encoding="utf-8") as f:
                    f.write(line + "\n")
            # P1-7: successful write clears the counter (recovered).
            self._write_fail_count = 0
        except Exception as e:
            # P1-7 (audit §3.5): write failure does not raise (must not take down the auth main path) but counts,
            # escalating to error at threshold.
            # First two failures warn (degraded but recoverable); from the third, error (ops must step in: disk
            # full/perms lost).
            self._write_fail_count += 1
            if self._write_fail_count >= self._WRITE_FAIL_ALERT_THRESHOLD:
                logger.error(
                    f"审计日志写入连续失败 {self._write_fail_count} 次 (磁盘满/权限丢?), 审计链降级中: {e} event={line}"
                )
            else:
                logger.warning(f"审计日志写入失败 (降级, 不影响主路径): {e} event={line}")

    # Reads all events — for test verification. Corrupt lines are skipped.
    def read(self) -> list[dict]:
        if not self._path.exists():
            return []
        events: list[dict] = []
        try:
            with self._write_lock:
                with self._path.open("r", encoding="utf-8") as f:
                    for raw in f:
                        raw = raw.strip()
                        if not raw:
                            continue
                        try:
                            events.append(json.loads(raw))
                        except json.JSONDecodeError:
                            continue
        except Exception as e:
            # P1-7: read failure counts the same + escalates to error at threshold (audit read chain degraded;
            # troubleshooting/compliance evidence blocked).

            self._write_fail_count += 1
            if self._write_fail_count >= self._WRITE_FAIL_ALERT_THRESHOLD:
                logger.error(f"审计日志读取连续失败 {self._write_fail_count} 次: {e}")
            else:
                logger.warning(f"审计日志读取失败: {e}")
        return events
