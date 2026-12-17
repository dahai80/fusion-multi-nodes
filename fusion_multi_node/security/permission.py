# M3-01 Master/Worker permission isolation — role-based access control.
#
# - MASTER: all management APIs (nodes/tasks/KV/cluster stats)
# - WORKER: task execution + local KV + hardware info only
# - Unauthorized API calls return 403

from __future__ import annotations

import logging
from dataclasses import dataclass
from enum import Enum

logger = logging.getLogger(__name__)


class NodeRole(Enum):
    MASTER = "master"
    WORKER = "worker"


# User-plane roles (GAP-8 Phase F) — orthogonal to NodeRole, governs multi-tenant per-user RBAC.
#
# ADMIN: full user management (CRUD/token issue/revoke) + task operations
# USER:  task submit/cancel/list + inference (/v1/chat/completions), no user management
# VIEWER: read-only (node/task lists/cluster stats), no submit/cancel/inference
#
class UserRole(Enum):
    ADMIN = "admin"
    USER = "user"
    VIEWER = "viewer"


class Permission(Enum):
    NODE_REGISTER = "node:register"
    NODE_LIST = "node:list"
    NODE_DELETE = "node:delete"
    NODE_HEARTBEAT = "node:heartbeat"
    TASK_SUBMIT = "task:submit"
    TASK_LIST = "task:list"
    TASK_CANCEL = "task:cancel"
    TASK_MIGRATE = "task:migrate"
    TASK_EXECUTE = "task:execute"
    KV_REGISTER = "kv:register"
    KV_FIND = "kv:find"
    KV_LOOKUP = "kv:lookup"
    KV_TRANSFER = "kv:transfer"
    CLUSTER_STATS = "cluster:stats"
    APPROVAL_LIST = "approval:list"
    APPROVAL_APPROVE = "approval:approve"
    HARDWARE_READ = "hardware:read"


_ROLE_PERMISSIONS: dict[NodeRole, frozenset[Permission]] = {
    NodeRole.MASTER: frozenset(
        {
            Permission.NODE_REGISTER,
            Permission.NODE_LIST,
            Permission.NODE_DELETE,
            Permission.NODE_HEARTBEAT,
            Permission.TASK_SUBMIT,
            Permission.TASK_LIST,
            Permission.TASK_CANCEL,
            Permission.TASK_MIGRATE,
            Permission.TASK_EXECUTE,
            Permission.KV_REGISTER,
            Permission.KV_FIND,
            Permission.CLUSTER_STATS,
            Permission.APPROVAL_LIST,
            Permission.APPROVAL_APPROVE,
        }
    ),
    NodeRole.WORKER: frozenset(
        {
            #133: NODE_REGISTER must be in WORKER — registration is a lifecycle re-announce
            # (restart/reconnect after approval), not a privilege escalation path (still gated
            # by cluster_token auth). Missing it = one registration per node_id per process,
            # and an agent restart hits a 403 loop and stays offline forever.
            Permission.NODE_REGISTER,
            Permission.NODE_HEARTBEAT,
            Permission.TASK_EXECUTE,
            Permission.KV_LOOKUP,
            Permission.KV_TRANSFER,
            Permission.HARDWARE_READ,
        }
    ),
}

_PATH_PERMISSION_MAP: dict[str, Permission] = {
    "/api/nodes/register": Permission.NODE_REGISTER,
    "/api/nodes": Permission.NODE_LIST,
    "/api/nodes/heartbeat": Permission.NODE_HEARTBEAT,
    "/api/tasks/submit": Permission.TASK_SUBMIT,
    "/api/tasks": Permission.TASK_LIST,
    "/api/tasks/cancel": Permission.TASK_CANCEL,
    "/api/tasks/migrate": Permission.TASK_MIGRATE,
    "/api/execute": Permission.TASK_EXECUTE,
    # F3 (#27): agent chat forwarding route — same permission as TASK_EXECUTE (internal master dispatch).
    "/api/v1/chat/completions": Permission.TASK_EXECUTE,
    # #82: resident-node schedule register/query — master/cowork control plane (holds cluster_token), same level as
    # execute.
    "/api/schedules": Permission.TASK_EXECUTE,
    "/api/kv/register": Permission.KV_REGISTER,
    "/api/kv/find": Permission.KV_FIND,
    "/api/kv/lookup": Permission.KV_LOOKUP,
    "/api/kv/transfer": Permission.KV_TRANSFER,
    "/api/kv/warm": Permission.KV_TRANSFER,
    "/api/cluster/stats": Permission.CLUSTER_STATS,
    "/api/approval/list": Permission.APPROVAL_LIST,
    "/api/approval/approve": Permission.APPROVAL_APPROVE,
    "/api/hardware": Permission.HARDWARE_READ,
    # issue #52 cross-node guard contract — agent receiver-side node-RBAC.
    # /api/v1/audit/chain: guard pulls the agent audit chain (holds cluster_token, X-Node-Id: master → MASTER role).
    "/api/v1/audit/chain": Permission.NODE_LIST,
    # /api/rules/epoch: master broadcasts to agent; both MASTER + WORKER may receive (NODE_HEARTBEAT is shared).
    "/api/rules/epoch": Permission.NODE_HEARTBEAT,
}


@dataclass
class RoleAssignment:
    node_id: str
    role: NodeRole
    assigned_at: float = 0.0
    assigned_by: str = ""


# Permission manager — validates a node's access to APIs.
class PermissionManager:
    def __init__(self):
        self._assignments: dict[str, RoleAssignment] = {}

    def assign_role(self, node_id: str, role: NodeRole, assigned_by: str = "system") -> None:
        import time

        self._assignments[node_id] = RoleAssignment(
            node_id=node_id,
            role=role,
            assigned_at=time.time(),
            assigned_by=assigned_by,
        )
        logger.info(f"角色分配: {node_id} → {role.value} (by {assigned_by})")

    def get_role(self, node_id: str) -> NodeRole | None:
        assignment = self._assignments.get(node_id)
        return assignment.role if assignment else None

    def has_permission(self, node_id: str, permission: Permission) -> bool:
        assignment = self._assignments.get(node_id)
        if not assignment:
            return False
        return permission in _ROLE_PERMISSIONS.get(assignment.role, frozenset())

    def check_path_access(self, node_id: str, path: str, method: str = "GET") -> bool:
        if path in (
            "/api/health",
            "/docs",
            "/openapi.json",
            "/redoc",
            "/",
            "/favicon.ico",
        ):
            return True

        permission = _PATH_PERMISSION_MAP.get(path)
        if permission:
            return self.has_permission(node_id, permission)

        for api_path, perm in _PATH_PERMISSION_MAP.items():
            if path.startswith((api_path + "/", api_path)):
                return self.has_permission(node_id, perm)

        if method == "DELETE" and "/api/nodes/" in path:
            return self.has_permission(node_id, Permission.NODE_DELETE)
        if "/cancel" in path:
            return self.has_permission(node_id, Permission.TASK_CANCEL)
        if "/migrate" in path:
            return self.has_permission(node_id, Permission.TASK_MIGRATE)

        logger.warning(f"权限未定义路径: {path} ({method}), 拒绝访问")
        return False

    def get_permissions(self, node_id: str) -> list[Permission]:
        assignment = self._assignments.get(node_id)
        if not assignment:
            return []
        return list(_ROLE_PERMISSIONS.get(assignment.role, frozenset()))

    def remove_assignment(self, node_id: str) -> None:
        self._assignments.pop(node_id, None)
        logger.info(f"角色分配移除: {node_id}")


# --- User-plane RBAC (GAP-8 Phase F1) ---
# UserRole permission map — orthogonal to NodeRole. User tokens are only used on master
# user-plane routes; agent routes reject the fmu_ prefix (cluster-internal traffic never carries user credentials).
_USER_PERMISSION = "user_perm"  # placeholder, the sets below are what is actually used
_USER_ROLE_PERMISSIONS: dict[UserRole, frozenset[str]] = {
    UserRole.ADMIN: frozenset(
        {
            "user:manage",
            "task:submit",
            "task:cancel",
            "task:list",
            "task:migrate",
            "task:degrade",
            "node:list",
            "cluster:stats",
            "observability:read",
            "chat:complete",
            "kv:read",
        }
    ),
    UserRole.USER: frozenset(
        {
            "task:submit",
            "task:cancel",
            "task:list",
            "node:list",
            "cluster:stats",
            "observability:read",
            "chat:complete",
            "kv:read",
        }
    ),
    UserRole.VIEWER: frozenset(
        {
            "task:list",
            "node:list",
            "cluster:stats",
            "observability:read",
        }
    ),
}

# User-plane route → required permission. Master handlers authorize via check_user_path_access.
# Note: user-management routes (CRUD/tokens) are ADMIN-only; chat routes are USER+.
_USER_PATH_PERMISSION_MAP: dict[tuple[str, str], str] = {
    # Task operations
    ("POST", "/api/tasks/submit"): "task:submit",
    ("POST", "/api/v1/tasks/submit"): "task:submit",
    ("POST", "/api/tasks/cancel"): "task:cancel",
    ("POST", "/api/v1/tasks"): "task:cancel",
    ("GET", "/api/tasks"): "task:list",
    ("GET", "/api/v1/tasks"): "task:list",
    ("POST", "/api/tasks/migrate"): "task:migrate",
    ("POST", "/api/v1/tasks/migrate"): "task:migrate",
    ("POST", "/api/tasks/degrade"): "task:degrade",
    ("POST", "/api/v1/tasks/degrade"): "task:degrade",
    # Node/cluster read-only
    ("GET", "/api/nodes"): "node:list",
    ("GET", "/api/v1/nodes"): "node:list",
    ("GET", "/api/cluster/stats"): "cluster:stats",
    ("GET", "/api/v1/cluster/stats"): "cluster:stats",
    # #82 resident-node session register/handoff — borrows task permission levels (read=list, write/close=submit), no
    # new permission strings.
    ("POST", "/api/sessions"): "task:submit",
    ("GET", "/api/sessions"): "task:list",
    ("DELETE", "/api/sessions"): "task:submit",
    # #84 shared session store — borrows task permission levels like #82 (read=task:list VIEWER-readable,
    # write/fork=task:submit).
    ("GET", "/api/v1/session-store"): "task:list",
    ("PUT", "/api/v1/session-store"): "task:submit",
    ("DELETE", "/api/v1/session-store"): "task:submit",
    ("POST", "/api/v1/session-store"): "task:submit",
    # #84 sandbox-delegated run query — read-only, same permission as task list.
    ("GET", "/api/v1/runs"): "task:list",
    # Observability
    ("GET", "/api/v1/observability/suggestions"): "observability:read",
    ("GET", "/api/v1/observability/alerts"): "observability:read",
    # P1-6 (audit §3.4): observability log export contains other tenants' tasks — ADMIN only (sensitive like
    # user:manage).
    ("GET", "/api/v1/observability/logs/export"): "observability:read",
    # P1-6: Prometheus metrics endpoint — VIEWER read-only (cluster aggregate + per-node, no tenant-isolation leak).
    ("GET", "/api/v1/metrics"): "cluster:stats",
    ("GET", "/api/v1/nodes/metrics"): "cluster:stats",  # matches the /{node_id}/metrics prefix
    # P1-6: config hot reload — ADMIN only.
    ("POST", "/api/v1/config/reload"): "user:manage",
    # KV read (USER may query its own tenant; writes go over cluster-internal cluster_token).
    # GET /api/kv/find/{model_name} — path-param, matched by the prefix logic below.
    ("GET", "/api/kv/find"): "kv:read",
    ("GET", "/api/v1/kv/find"): "kv:read",
    # Inference proxy
    ("POST", "/v1/chat/completions"): "chat:complete",
    # #179: cluster model inventory (gateway /v1/models aggregation) — read-only, VIEWER-readable.
    ("GET", "/v1/models"): "task:list",
    # User management (ADMIN only)
    ("POST", "/api/v1/users"): "user:manage",
    ("GET", "/api/v1/users"): "user:manage",
    ("DELETE", "/api/v1/users"): "user:manage",
    ("POST", "/api/v1/users/tokens"): "user:manage",
    ("DELETE", "/api/v1/users/tokens"): "user:manage",
    # P1-6 (audit §3.4): cluster-internal routes — cluster_token only (leader/standby/agent mutual trust);
    # user tokens are always rejected. The CLUSTER_INTERNAL sentinel is in no role's permission set
    # → user tokens are necessarily denied. Cluster tokens return "" early in _enforce_user_rbac
    # (role is None) and never reach this function, so they are unaffected.
    ("POST", "/api/ha/vote"): "CLUSTER_INTERNAL",
    ("POST", "/api/ha/sync-tasks"): "CLUSTER_INTERNAL",
    ("POST", "/api/ha/sync-state"): "CLUSTER_INTERNAL",
    ("POST", "/api/ha/heartbeat"): "CLUSTER_INTERNAL",
    ("POST", "/api/nodes/register"): "CLUSTER_INTERNAL",
    ("POST", "/api/v1/nodes/register"): "CLUSTER_INTERNAL",
    ("POST", "/api/nodes/heartbeat"): "CLUSTER_INTERNAL",
    ("POST", "/api/sync/incremental"): "CLUSTER_INTERNAL",
    ("POST", "/api/join"): "CLUSTER_INTERNAL",
    ("POST", "/api/nodes/approve"): "CLUSTER_INTERNAL",
    ("POST", "/api/nodes/reject"): "CLUSTER_INTERNAL",
    ("POST", "/api/kv/register"): "CLUSTER_INTERNAL",
    ("POST", "/api/kv/sync"): "CLUSTER_INTERNAL",
    # issue #52 cross-node guard contract — auth for the 3 primitive routes.
    # Audit chain segments contain cross-tenant events → cluster-internal only (guard pulls with cluster_token, not
    # user tokens).
    ("GET", "/api/v1/audit/chain"): "CLUSTER_INTERNAL",
    # Rule epoch read — USER/VIEWER readable (guard reconcile baseline, no tenant leak).
    ("GET", "/api/v1/rules/epoch"): "cluster:stats",
    # Rule epoch advance — ADMIN only (cluster rule change, highly sensitive).
    ("POST", "/api/v1/rules/epoch/advance"): "user:manage",
    # Epoch broadcast receiver (standby/agent) — cluster-internal.
    ("POST", "/api/rules/epoch"): "CLUSTER_INTERNAL",
    # Confirm relay — cluster-internal (agent/guard holds cluster_token + MAC).
    ("POST", "/api/confirm"): "CLUSTER_INTERNAL",
    # Confirm aggregate query — cluster-internal only (guard holds cluster_token).
    ("GET", "/api/v1/confirms"): "CLUSTER_INTERNAL",
}

# P1-5 (audit §3.4): health/docs/root — any token allowed (auth middleware already exempts them; double insurance here).
# Cluster-internal pure node-level routes (agent side) do not go through master user-RBAC and are not listed here.
_USER_EXEMPT_PATHS = frozenset(
    {
        "/api/health",
        "/health",
        "/docs",
        "/openapi.json",
        "/redoc",
        "/",
        "/favicon.ico",
    }
)


# User-plane path authorization — look up the permission required for (method, path), check the role holds it.
#
# P1-5 (audit §3.4) fail-closed: unregistered paths no longer default to allow (the old fail-open let a user
# token call any unregistered route). Health/docs exempt paths pass via whitelist; everything else unregistered
# → deny (a user token should never reach cluster-internal routes; deny on arrival, let the caller be told to use
# cluster_token).
# CLUSTER_INTERNAL sentinel = cluster_token only; user tokens are denied in every role.
#
def check_user_path_access(role: UserRole, path: str, method: str = "GET") -> bool:
    if path in _USER_EXEMPT_PATHS:
        return True
    perm = _USER_PATH_PERMISSION_MAP.get((method, path))
    if perm is None:
        # Path prefix matching (sub-paths with ids, e.g. /api/v1/users/<id>)
        for (m, p), pm in _USER_PATH_PERMISSION_MAP.items():
            if m == method and (path == p or path.startswith(p + "/")):
                perm = pm
                break
    # F2 / P2-8 (audit §3.4): dynamic task sub-path /api/tasks/{task_id}/<op> — op is at the tail, not a fixed prefix.
    # Prefix matching cannot reach it (path=/api/tasks/ghost/cancel does not start with /api/tasks/cancel/).
    # Decide by task parent path + tail op jointly: after splitting /api/tasks|/api/v1/tasks:
    #   - POST tail op (cancel/migrate/degrade) → its own write permission (USER/ADMIN, VIEWER denied)
    #   - GET tail op (progress/timeline) or plain {task_id} detail → parent read permission task:list (VIEWER readable)
    #   - other unknown ops → perm stays None → fail-closed deny below (P1-5, non-whitelisted does not inherit allow)
    # Old F2 covered only cancel/migrate/degrade (3 ops); GET read sub-paths (progress/timeline) were unregistered
    # → fell to fail-closed (or the route never called RBAC at all; see master_server's added _enforce_user_rbac).
    # P2-8 completion: full tail-op coverage — write ops get their own permission, read ops inherit parent task:list.
    if perm is None and (path.startswith("/api/tasks/") or path.startswith("/api/v1/tasks/")):
        tail = path.rsplit("/", 1)[-1]
        if method in ("POST", "PUT", "DELETE"):
            op_perm = {
                "cancel": "task:cancel",
                "migrate": "task:migrate",
                "degrade": "task:degrade",
            }.get(tail)
            if op_perm is not None:
                perm = op_perm
        else:  # GET — read sub-path (progress/timeline) or plain {task_id} detail → parent read permission
            perm = "task:list"
    if perm is None:
        # P1-5: fail-closed — deny user tokens on unregistered paths (no longer default-allow).
        logger.warning(f"用户 RBAC 未登记路径, fail-closed 拒绝: {method} {path} role={role.value}")
        return False
    if perm == "CLUSTER_INTERNAL":
        # Only reachable with cluster_token; user tokens are denied in every role.
        logger.warning(f"集群内部路由拒用户令牌: {method} {path} role={role.value}")
        return False
    allowed = _USER_ROLE_PERMISSIONS.get(role, frozenset())
    return perm in allowed
