# User token store — multi-tenant per-user API auth (GAP-8, Phase F1).
#
# Enterprise multi-tenant/remote-access blocker: the old implementation had a single cluster-shared Bearer
# token, all callers shared one identity, no per-user auth, no RBAC, and task.user was client-reported and
# forgeable. This module adds the user layer:
#
# - User records persist at `~/.fusion/multi-node/users.json` (100% local, no cloud), FUSION_USERS_FILE override.
# - Secrets stored only as scrypt hashes (hashlib.scrypt, stdlib, no new deps); plaintext tokens returned once at
# issuance.
# - Token format fmu_<userid>_<secret> — BearerAuthMiddleware routes fmu_-prefixed tokens to this store for validation.
# - Multi-active tokens (rotation): one user may hold several valid tokens; rotate issues new without retiring old,
# revoke retires old.
#
# Design constraints:
# - Orthogonal to NodeRole (node identity): UserRole governs user-plane RBAC (ADMIN/USER/VIEWER).
# - Local file atomic write (tmp + os.replace), 0600 perms, load failure never raises (degrade to empty store +
# warning).
# - Cluster-internal HTTP (master→agent dispatch, agent heartbeat, cross-node KV) still uses cluster_token, never user
# tokens.

from __future__ import annotations

import hashlib
import json
import logging
import os
import secrets
import threading
from dataclasses import dataclass, field
from pathlib import Path

from fusion_multi_node.security.permission import UserRole

logger = logging.getLogger(__name__)

_USER_ID_PATTERN_LEN = 64
_SCRYPT_N = 16384
_SCRYPT_R = 8
_SCRYPT_P = 1
_SCRYPT_DKLEN = 32
_TOKEN_PREFIX = "fmu_"


# Compute the default path lazily — not frozen at module import (HOME may be monkeypatched by tests; same as audit_log).
def _default_users_path() -> Path:
    return Path.home() / ".fusion" / "multi-node" / "users.json"


@dataclass
class UserToken:
    tid: str
    token_hash: str  # scrypt hex
    salt: str  # hex
    created_at: float = 0.0
    label: str = ""


@dataclass
class UserRecord:
    user_id: str
    role: UserRole
    token_hash: str  # account-level password hash (used by create_user password; token hashes live in tokens)
    salt: str
    tokens: list[UserToken] = field(default_factory=list)
    created_at: float = 0.0


def _hash_secret(secret: str, salt: bytes | None = None) -> tuple[str, str]:
    if salt is None:
        salt = secrets.token_bytes(16)
    dk = hashlib.scrypt(
        secret.encode("utf-8"),
        salt=salt,
        n=_SCRYPT_N,
        r=_SCRYPT_R,
        p=_SCRYPT_P,
        dklen=_SCRYPT_DKLEN,
    )
    return dk.hex(), salt.hex()


def _hash_token_secret(secret: str, salt: bytes) -> str:
    dk = hashlib.scrypt(
        secret.encode("utf-8"),
        salt=salt,
        n=_SCRYPT_N,
        r=_SCRYPT_R,
        p=_SCRYPT_P,
        dklen=_SCRYPT_DKLEN,
    )
    return dk.hex()


# User store — file persistence, thread-safe, multi-active tokens.
#
# None-safe: when UserStore is None (no FUSION_USERS_FILE / users.json and no bootstrap)
# BearerAuthMiddleware falls back to the pure cluster_token path — single-tenant, zero-config, backward compatible.
#
class UserStore:
    def __init__(self, path: str | None = None):
        env_path = os.environ.get("FUSION_USERS_FILE", "").strip()
        if path:
            self._path = Path(path)
        elif env_path:
            self._path = Path(env_path)
        else:
            self._path = _default_users_path()
        self._lock = threading.RLock()
        self._users: dict[str, UserRecord] = {}
        self._load()

    @property
    def path(self) -> Path:
        return self._path

    def _load(self) -> None:
        if not self._path.exists():
            return
        try:
            with self._path.open("r", encoding="utf-8") as f:
                raw = json.load(f)
        except Exception as e:
            logger.warning(f"用户存储加载失败 (降级空库): {e}")
            self._users = {}
            return
        users: dict[str, UserRecord] = {}
        for uid, u in raw.items():
            try:
                role = UserRole(u["role"])
                rec = UserRecord(
                    user_id=uid,
                    role=role,
                    token_hash=u["token_hash"],
                    salt=u["salt"],
                    created_at=u.get("created_at", 0.0),
                    tokens=[
                        UserToken(
                            tid=t["tid"],
                            token_hash=t["token_hash"],
                            salt=t["salt"],
                            created_at=t.get("created_at", 0.0),
                            label=t.get("label", ""),
                        )
                        for t in u.get("tokens", [])
                    ],
                )
                users[uid] = rec
            except Exception as e:
                logger.warning(f"用户记录损坏跳过 {uid!r}: {e}")
        self._users = users
        logger.info(f"用户存储已加载: {len(self._users)} 用户 ({self._path})")

    def _save_locked(self) -> None:
        raw: dict[str, dict] = {}
        for uid, rec in self._users.items():
            raw[uid] = {
                "user_id": uid,
                "role": rec.role.value,
                "token_hash": rec.token_hash,
                "salt": rec.salt,
                "created_at": rec.created_at,
                "tokens": [
                    {
                        "tid": t.tid,
                        "token_hash": t.token_hash,
                        "salt": t.salt,
                        "created_at": t.created_at,
                        "label": t.label,
                    }
                    for t in rec.tokens
                ],
            }
        self._path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._path.with_suffix(self._path.suffix + ".tmp")
        # P1-26 (audit §6.4): flush+fsync before replace, so a crash before page-cache flush cannot lose the token
        # store (matches the config.py save pattern).
        with tmp.open("w", encoding="utf-8") as f:
            json.dump(raw, f, ensure_ascii=False, indent=2)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self._path)
        os.chmod(self._path, 0o600)

    def _save(self) -> None:
        with self._lock:
            self._save_locked()

    def list_users(self) -> list[dict]:
        with self._lock:
            return [
                {
                    "user_id": rec.user_id,
                    "role": rec.role.value,
                    "created_at": rec.created_at,
                    "token_count": len(rec.tokens),
                }
                for rec in self._users.values()
            ]

    def get_user(self, user_id: str) -> UserRecord | None:
        with self._lock:
            return self._users.get(user_id)

    def create_user(self, user_id: str, role: UserRole, password: str = "") -> UserRecord:
        import time

        if not user_id or len(user_id) > _USER_ID_PATTERN_LEN:
            raise ValueError(f"非法 user_id: {user_id!r}")
        if not all(c.isalnum() or c in "-_" for c in user_id):
            raise ValueError(f"非法 user_id (仅字母数字 _ -): {user_id!r}")
        with self._lock:
            if user_id in self._users:
                raise ValueError(f"用户已存在: {user_id!r}")
            h, salt = _hash_secret(password or secrets.token_urlsafe(16))
            rec = UserRecord(
                user_id=user_id,
                role=role,
                token_hash=h,
                salt=salt,
                created_at=time.time(),
            )
            self._users[user_id] = rec
            self._save_locked()
            logger.info(f"用户已创建: {user_id} 角色={role.value}")
            return rec

    def delete_user(self, user_id: str) -> bool:
        with self._lock:
            if user_id not in self._users:
                return False
            del self._users[user_id]
            self._save_locked()
            logger.info(f"用户已删除: {user_id}")
            return True

    def set_role(self, user_id: str, role: UserRole) -> bool:
        with self._lock:
            rec = self._users.get(user_id)
            if rec is None:
                return False
            rec.role = role
            self._save_locked()
            logger.info(f"用户角色变更: {user_id} → {role.value}")
            return True

    # Issues a token — returns the plaintext fmu_<uid>_<secret>, shown only once.
    def issue_token(self, user_id: str, label: str = "") -> str:
        import time

        with self._lock:
            rec = self._users.get(user_id)
            if rec is None:
                raise KeyError(f"用户不存在: {user_id!r}")
            tid = secrets.token_urlsafe(8)
            secret = secrets.token_urlsafe(24)
            salt = secrets.token_bytes(16)
            token_hash = _hash_token_secret(secret, salt)
            rec.tokens.append(
                UserToken(
                    tid=tid,
                    token_hash=token_hash,
                    salt=salt.hex(),
                    created_at=time.time(),
                    label=label,
                )
            )
            self._save_locked()
            logger.info(f"令牌已签发: user={user_id} tid={tid} label={label!r}")
            return f"{_TOKEN_PREFIX}{user_id}_{secret}"

    def revoke_token(self, user_id: str, tid: str) -> bool:
        with self._lock:
            rec = self._users.get(user_id)
            if rec is None:
                return False
            before = len(rec.tokens)
            rec.tokens = [t for t in rec.tokens if t.tid != tid]
            if len(rec.tokens) == before:
                return False
            self._save_locked()
            logger.info(f"令牌已吊销: user={user_id} tid={tid}")
            return True

    def revoke_all_tokens(self, user_id: str) -> int:
        with self._lock:
            rec = self._users.get(user_id)
            if rec is None:
                return 0
            n = len(rec.tokens)
            rec.tokens = []
            self._save_locked()
            logger.info(f"全部令牌已吊销: user={user_id} count={n}")
            return n

    # Rotation — issues a new token, keeps the old one (multi-active), returns the new plaintext. Revoking old tokens
    # is a separate call.
    def rotate_user_token(self, user_id: str, label: str = "") -> str:
        return self.issue_token(user_id, label=label or "rotated")

    # Validates fmu_<uid>_<secret> — returns (user_id, UserRole) on match, else None.
    #
    # Constant-time comparison (secrets.compare_digest), does not reveal which step failed.
    #
    def validate(self, token: str) -> tuple[str, UserRole] | None:
        if not token.startswith(_TOKEN_PREFIX):
            return None
        rest = token[len(_TOKEN_PREFIX) :]
        sep = rest.find("_")
        if sep <= 0:
            return None
        user_id = rest[:sep]
        secret = rest[sep + 1 :]
        if not user_id or not secret:
            return None
        with self._lock:
            rec = self._users.get(user_id)
            if rec is None:
                return None
            for t in rec.tokens:
                try:
                    salt = bytes.fromhex(t.salt)
                except ValueError:
                    continue
                candidate = _hash_token_secret(secret, salt)
                if secrets.compare_digest(candidate, t.token_hash):
                    return (user_id, rec.role)
            return None

    def is_empty(self) -> bool:
        with self._lock:
            return len(self._users) == 0

    # First-boot bootstrap — creates an ADMIN when no users exist, returns the first token plaintext. No-op with empty
    # return if users exist.
    def bootstrap_admin(self, user_id: str = "admin", password: str = "") -> str:
        with self._lock:
            if self._users:
                logger.debug("引导跳过: 用户库非空")
                return ""
        try:
            self.create_user(user_id, UserRole.ADMIN, password)
        except ValueError:
            # Already exists (concurrent) — issue directly
            pass
        return self.issue_token(user_id, label="bootstrap")


# Loads the user store — loads when FUSION_USERS_FILE is set or the default path exists.
#
# No user file and no bootstrap → returns None (middleware falls back to the pure cluster_token path).
# File exists but empty → returns a UserStore (is_empty True); still on the user-token path but rejects everything.
#
def load_user_store() -> UserStore | None:
    env_path = os.environ.get("FUSION_USERS_FILE", "").strip()
    default_exists = _default_users_path().exists()
    if not env_path and not default_exists:
        return None
    return UserStore()
