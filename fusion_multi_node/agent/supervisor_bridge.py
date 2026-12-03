# #73 SupervisorBridge — agent calls the fusion-sv CLI locally (process orchestration).
#
# fusion-sv (fusion-supervisor) manages local service lifecycle over a UDS (/tmp/fusion-sv.sock).
# agent and supervisor are co-located; calls shell out via the CLI `fusion-sv <op> [svc]`.
# Cross-node supervisor ops = master HTTP → peer agent → local shell-out.
#
# Offline safe: fusion-sv not installed (FileNotFoundError) → returns available=False, no crash
# (agent keeps serving inference). env FUSION_SV_BIN overrides the binary path (default fusion-sv).

from __future__ import annotations

import json
import logging
import os
import subprocess

logger = logging.getLogger(__name__)

# Allowlist of permitted supervisor ops (blocks injection of unknown ops).
_SUPERVISOR_OPS = {"status", "drain", "rollout", "shutdown", "backup"}


# Local fusion-sv CLI wrapper.
class SupervisorBridge:
    def __init__(self, bin_path: str | None = None, default_timeout: float = 10.0):
        self._bin = bin_path or os.environ.get("FUSION_SV_BIN", "fusion-sv")
        self._default_timeout = default_timeout

    # Run `fusion-sv <op> [svc]`, parse the output.
    #
    # Returns:
    # - success: {"ok": True, "op": op, "svc": svc, "output": <parsed>, "available": True}
    # - fusion-sv not installed: {"ok": False, "available": False, "error": "fusion-sv not installed"}
    # - unknown op: {"ok": False, "available": True, "error": "unknown op"}
    # - execution failure: {"ok": False, "available": True, "error": <msg>, "returncode": N}
    # output parsing: status output tries JSON parsing, falls back to plain text.
    #
    def call(self, op: str, svc: str = "", timeout: float | None = None) -> dict:
        if op not in _SUPERVISOR_OPS:
            logger.warning(f"#73 supervisor 拒未知 op: {op!r}")
            return {"ok": False, "available": True, "error": f"unknown op: {op}", "op": op}
        cmd = [self._bin, op]
        if svc:
            cmd.append(svc)
        to = timeout if timeout is not None else self._default_timeout
        logger.info(f"#73 supervisor 调用: {' '.join(cmd)} (timeout={to}s)")
        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=to,
            )
        except FileNotFoundError:
            logger.debug(f"#73 fusion-sv 未安装 ({self._bin}), supervisor 不可用")
            return {
                "ok": False,
                "available": False,
                "error": "fusion-sv not installed",
                "op": op,
                "svc": svc,
            }
        except subprocess.TimeoutExpired:
            logger.warning(f"#73 supervisor 调用超时: {op} ({to}s)")
            return {
                "ok": False,
                "available": True,
                "error": f"timeout after {to}s",
                "op": op,
                "svc": svc,
            }
        if proc.returncode != 0:
            logger.warning(f"#73 supervisor 调用失败: {op} rc={proc.returncode} stderr={proc.stderr.strip()[:200]}")
            return {
                "ok": False,
                "available": True,
                "error": proc.stderr.strip() or f"exit {proc.returncode}",
                "returncode": proc.returncode,
                "op": op,
                "svc": svc,
            }
        raw = proc.stdout.strip()
        parsed: object = raw
        if op == "status" and raw:
            try:
                parsed = json.loads(raw)
            except (json.JSONDecodeError, ValueError):
                parsed = raw
        logger.info(f"#73 supervisor 调用成功: {op} rc=0")
        return {
            "ok": True,
            "available": True,
            "op": op,
            "svc": svc,
            "output": parsed,
        }

    # Lightweight probe of fusion-sv availability (status call, 3s timeout). Feeds the heartbeat's supervisor_available.
    #
    # available=True means the binary exists and is executable (does not require the status business call to be ok —
    # supervisor running but with one unhealthy service still counts as available; heartbeat only reports reachability).
    #
    def ping(self) -> bool:
        r = self.call("status", timeout=3.0)
        return bool(r.get("available"))
