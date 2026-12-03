# M6-03 new-node join approval — prevents unauthorized nodes from auto-joining the cluster.
# #143: persist approval state — approved/rejected/pending atomically written to
# approvals.json so a master restart no longer demotes approved nodes back to
# pending (the 403/404 re-registration loop).

from __future__ import annotations

import ipaddress
import json
import logging
import os
import re
import time
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


class ApprovalStatus(Enum):
    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"


@dataclass
class ApprovalRequest:
    request_id: str
    node_id: str
    hostname: str
    ip_address: str
    port: int
    cluster_secret_hash: str
    requested_at: float = 0.0
    status: ApprovalStatus = ApprovalStatus.PENDING
    approved_by: str = ""
    approved_at: float = 0.0
    reject_reason: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        if not self.requested_at:
            self.requested_at = time.time()

    # #143: serialization — persist approval decisions only (cluster_secret_hash is
    # a hash, not a plaintext secret, safe on disk).
    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "node_id": self.node_id,
            "hostname": self.hostname,
            "ip_address": self.ip_address,
            "port": self.port,
            "cluster_secret_hash": self.cluster_secret_hash,
            "requested_at": self.requested_at,
            "status": self.status.value,
            "approved_by": self.approved_by,
            "approved_at": self.approved_at,
            "reject_reason": self.reject_reason,
            "metadata": self.metadata,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> ApprovalRequest:
        return cls(
            request_id=d.get("request_id", ""),
            node_id=d.get("node_id", ""),
            hostname=d.get("hostname", ""),
            ip_address=d.get("ip_address", ""),
            port=int(d.get("port", 0)),
            cluster_secret_hash=d.get("cluster_secret_hash", ""),
            requested_at=float(d.get("requested_at", 0.0)),
            status=ApprovalStatus(d.get("status", "pending")),
            approved_by=d.get("approved_by", ""),
            approved_at=float(d.get("approved_at", 0.0)),
            reject_reason=d.get("reject_reason", ""),
            metadata=d.get("metadata", {}) or {},
        )


# Node join approval manager.
#
# #143: persist approval state — defaults to ~/.fusion/multi-node/approvals.json
# (env FUSION_APPROVALS_FILE override), atomic tmp+replace, mode 0600. Master
# restart restores all decisions (approved/rejected survive restarts, pending
# is TTL-pruned on load). Save failure degrades to warning without breaking
# the approval hot path (same pattern as audit_log).
class NodeApprovalManager:
    def __init__(
        self,
        auto_approve_patterns: list[str] | None = None,
        max_pending: int = 100,
        approval_ttl_seconds: float = 3600.0,
        persist_path: str = "",
    ):
        self._pending: dict[str, ApprovalRequest] = {}
        self._approved: dict[str, ApprovalRequest] = {}
        self._rejected: dict[str, ApprovalRequest] = {}
        self._auto_patterns = auto_approve_patterns or []
        self._max_pending = max_pending
        self._approval_ttl = approval_ttl_seconds
        self._persist_path = Path(
            persist_path
            or os.environ.get("FUSION_APPROVALS_FILE", "")
            or str(Path.home() / ".fusion" / "multi-node" / "approvals.json")
        )
        self._load()

    # #143: atomically persist all approval state. Failure logs a warning only —
    # the approval hot path is unaffected. #151: callers merge from disk first (see
    # _merge_from_disk), so this snapshot is a union across concurrent instances.
    def _save(self) -> None:
        try:
            self._persist_path.parent.mkdir(parents=True, exist_ok=True)
            try:
                os.chmod(self._persist_path.parent, 0o700)
            except OSError:
                pass
            tmp = self._persist_path.with_suffix(self._persist_path.suffix + ".tmp")
            with open(tmp, "w") as f:
                json.dump(
                    {
                        "approved": [r.to_dict() for r in self._approved.values()],
                        "pending": [r.to_dict() for r in self._pending.values()],
                        "rejected": [r.to_dict() for r in self._rejected.values()],
                        "saved_at": time.time(),
                    },
                    f,
                    ensure_ascii=False,
                )
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self._persist_path)
            try:
                os.chmod(self._persist_path, 0o600)
            except OSError:
                pass
        except Exception as e:
            logger.warning(f"#143 审批状态落盘失败 (不影响审批主路径): {e}")

    # #143: startup restore. Pending entries past TTL are dropped; approved and
    # rejected survive restarts.
    def _load(self) -> None:
        if not self._persist_path.exists():
            return
        try:
            data = json.loads(self._persist_path.read_text())
        except Exception as e:
            logger.warning(f"#143 审批状态恢复读盘失败 (从空状态启动): {e}")
            return
        now = time.time()
        for key, target in (("approved", self._approved), ("rejected", self._rejected), ("pending", self._pending)):
            for d in data.get(key, []) or []:
                try:
                    req = ApprovalRequest.from_dict(d)
                    if not req.node_id:
                        continue
                    if key == "pending" and now - req.requested_at > self._approval_ttl:
                        continue
                    target[req.node_id] = req
                except Exception as e:
                    logger.warning(f"#143 审批状态恢复跳过无效条目: {e}")
        if self._approved or self._rejected or self._pending:
            logger.info(
                f"#143 审批状态已恢复: {len(self._approved)} approved / "
                f"{len(self._pending)} pending / {len(self._rejected)} rejected"
            )
            for nid, req in self._approved.items():
                logger.info(f"#151 恢复已审批节点: {nid} (by {req.approved_by}, approved_at={int(req.approved_at)})")

    # #151: merge-on-write — the on-disk file is a union source, not a snapshot to
    # overwrite. Two master instances (e.g. 127.0.0.1 + 0.0.0.0 double start during an
    # upgrade) each hold their own manager; a full-snapshot save from one used to erase
    # approvals made by the other (approved node fell back to pending mid-run with no
    # restart). Before any mutation, import approved/rejected entries from disk that this
    # instance has never seen; in-memory state wins for known keys (never demote an
    # in-memory approval/rejection).
    def _merge_from_disk(self) -> None:
        if not self._persist_path.exists():
            return
        try:
            data = json.loads(self._persist_path.read_text())
        except Exception as e:
            logger.warning(f"#151 审批状态合并读盘失败 (跳过合并): {e}")
            return
        imported = 0
        for key, target in (("approved", self._approved), ("rejected", self._rejected)):
            for d in data.get(key, []) or []:
                try:
                    req = ApprovalRequest.from_dict(d)
                    nid = req.node_id
                    # Admin decisions are durable intent: adopt the other instance's
                    # decision even over a local pending request; never demote an
                    # in-memory approval/rejection.
                    if not nid or nid in target or req.status.value != key:
                        continue
                    if nid in self._pending:
                        del self._pending[nid]
                    target[nid] = req
                    imported += 1
                except Exception:
                    continue
        if imported:
            logger.info(f"#151 合并其他实例写入的审批状态: {imported} 条")

    def request_join(
        self,
        node_id: str,
        hostname: str,
        ip_address: str,
        port: int,
        cluster_secret_hash: str = "",
        metadata: dict[str, Any] | None = None,
    ) -> ApprovalRequest:
        self._merge_from_disk()
        if node_id in self._approved:
            logger.debug(f"节点已审批通过: {node_id}")
            return self._approved[node_id]
        if node_id in self._rejected:
            logger.debug(f"节点已被拒绝: {node_id}")
            return self._rejected[node_id]
        req = ApprovalRequest(
            request_id=f"apr_{node_id}",
            node_id=node_id,
            hostname=hostname,
            ip_address=ip_address,
            port=port,
            cluster_secret_hash=cluster_secret_hash,
            metadata=metadata or {},
        )
        if self._check_auto_approve(hostname, ip_address):
            req.status = ApprovalStatus.APPROVED
            req.approved_by = "auto"
            req.approved_at = time.time()
            self._approved[node_id] = req
            self._save()
            logger.info(f"节点自动审批通过: {node_id} ({hostname}/{ip_address})")
            return req
        self._pending[node_id] = req
        if len(self._pending) > self._max_pending:
            self._cleanup_expired_pending()
        self._save()
        logger.info(f"节点加入请求: {node_id} ({hostname}/{ip_address}), 等待审批")
        return req

    def approve(self, node_id: str, approved_by: str = "admin") -> bool:
        self._merge_from_disk()
        req = self._pending.pop(node_id, None)
        if not req:
            logger.warning(f"审批失败: 无待审批请求 {node_id}")
            return False
        req.status = ApprovalStatus.APPROVED
        req.approved_by = approved_by
        req.approved_at = time.time()
        self._approved[node_id] = req
        self._save()
        logger.info(f"节点审批通过: {node_id} (by {approved_by})")
        return True

    def reject(self, node_id: str, reason: str = "") -> bool:
        self._merge_from_disk()
        req = self._pending.pop(node_id, None)
        if not req:
            logger.warning(f"拒绝失败: 无待审批请求 {node_id}")
            return False
        req.status = ApprovalStatus.REJECTED
        req.reject_reason = reason
        self._rejected[node_id] = req
        self._save()
        logger.info(f"节点审批拒绝: {node_id} ({reason})")
        return True

    def is_approved(self, node_id: str) -> bool:
        self._merge_from_disk()
        return node_id in self._approved

    def get_pending(self) -> list[ApprovalRequest]:
        self._merge_from_disk()
        return list(self._pending.values())

    def get_approved(self) -> list[ApprovalRequest]:
        self._merge_from_disk()
        return list(self._approved.values())

    def revoke_approval(self, node_id: str) -> bool:
        req = self._approved.pop(node_id, None)
        if not req:
            return False
        req.status = ApprovalStatus.REJECTED
        req.reject_reason = "准入资格被撤销"
        self._rejected[node_id] = req
        self._save()
        logger.info(f"节点准入撤销: {node_id}")
        return True

    def _check_auto_approve(self, hostname: str, ip_address: str) -> bool:
        # Exact matching first: CIDR/IP → ipaddress network containment check (avoids "172." substring over-matching
        # public IPs).
        # Non-CIDR (e.g. "192.168." prefix / "192.168.*" wildcard / hostname) → fall back to substring/wildcard.
        try:
            ip = ipaddress.ip_address(ip_address)
        except ValueError:
            ip = None
        for pattern in self._auto_patterns:
            if ip is not None:
                try:
                    net = ipaddress.ip_network(pattern, strict=False)
                    if ip in net:
                        return True
                    continue
                except ValueError:
                    pass
            # Non-CIDR: hostname via substring; IP via wildcard ("*" → ".*" regex) for backward-compatible config.
            if pattern in hostname:
                return True
            if "*" in pattern and ip is not None:
                if re.fullmatch(pattern.replace("*", ".*"), ip_address):
                    return True
            elif pattern in ip_address:
                return True
        return False

    def _cleanup_expired_pending(self) -> None:
        now = time.time()
        expired = [nid for nid, req in self._pending.items() if now - req.requested_at > self._approval_ttl]
        for nid in expired:
            del self._pending[nid]
        if expired:
            logger.info(f"清理过期审批请求: {len(expired)} 个")
