# Fusion-Multi-Node utility functions.

from __future__ import annotations

import logging
import os
import re
import sys
from logging.handlers import RotatingFileHandler
from pathlib import Path
from urllib.parse import quote


# Configure the logging system.
#
# P1-16 (audit §6.4): console-only by default (StreamHandler, compatible with the test's 1-handler assertion).
# When env FUSION_MULTINODE_LOG_FILE is set, a RotatingFileHandler (10MB×5 cap) is added,
# keeping on-disk app logs bounded — no more unbounded disk filling under crash-restart loops.
# start.sh / launchd plist set this env.
#
def setup_logger(
    name: str = "fusion_multi_node",
    level: int = logging.INFO,
    verbose: bool = False,
) -> logging.Logger:
    if verbose:
        level = logging.DEBUG

    logger = logging.getLogger(name)
    logger.setLevel(level)
    logger.handlers.clear()

    if verbose:
        fmt = "[%(asctime)s] %(levelname)-8s %(name)s:%(lineno)d - %(message)s"
    else:
        fmt = "%(levelname)-8s %(message)s"
    formatter = logging.Formatter(fmt, datefmt="%H:%M:%S")

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)
    logger.addHandler(handler)

    log_file = os.environ.get("FUSION_MULTINODE_LOG_FILE")
    if log_file:
        try:
            log_path = Path(log_file)
            log_path.parent.mkdir(parents=True, exist_ok=True)
            file_handler = RotatingFileHandler(
                log_path,
                maxBytes=10 * 1024 * 1024,
                backupCount=5,
                encoding="utf-8",
            )
            file_handler.setFormatter(formatter)
            file_handler.setLevel(level)
            logger.addHandler(file_handler)
        except OSError as e:
            # A failing file handler must not block startup — still return the console logger; this warning is visible
            # after startup.
            sys.stderr.write(f"[setup_logger] RotatingFileHandler 建失败 ({log_file}): {e}\n")
            sys.stderr.flush()
    else:
        # P1-27 (audit §6.4): no log file configured + direct CLI start (not start.sh/launchd/docker — all three set
        # LOG_FILE env)
        # → stdout only, no crash stack trace anywhere. Prompt ops to set the env or use a managed launch method.
        sys.stderr.write(
            "[setup_logger] 未配 FUSION_MULTINODE_LOG_FILE, 日志仅输出 stdout 不落盘; "
            "生产建议用 start.sh / launchd / docker-compose (均自动设此 env), 或手动 export 该 env\n"
        )
        sys.stderr.flush()

    return logger


# Get the data directory.
def get_data_dir() -> Path:
    data_dir = Path.home() / ".fusion" / "multi-node"
    data_dir.mkdir(parents=True, exist_ok=True)
    return data_dir


# Get the log directory.
def get_log_dir() -> Path:
    log_dir = get_data_dir() / "logs"
    log_dir.mkdir(exist_ok=True)
    return log_dir


_HOST_RE = re.compile(r"^[a-zA-Z0-9._-]+$")


# Build an HTTP URL — unified host/port/path validation, prevents injection via concatenation.
#
# - host allows only letters/digits/._-
# - port range 1-65535
# - path must start with /, path segments are URL-encoded automatically
#
def build_url(host: str, port: int, path: str, scheme: str = "http") -> str:
    if not _HOST_RE.match(host):
        raise ValueError(f"非法 host: {host!r}")
    if not (1 <= port <= 65535):
        raise ValueError(f"非法 port: {port}")
    if not path.startswith("/"):
        path = "/" + path
    encoded = "/".join(quote(seg, safe="") for seg in path.split("/"))
    return f"{scheme}://{host}:{port}{encoded}"
