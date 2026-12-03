# #82 resident node schedule host — hosts scheduled tasks on a resident node, work survives shutdown.
#
# Motivation (insight/fusion-cowork-vs-anthropic-1021.md §7.2 #6): Cowork cloud-resident execution
# ("keep running with the lid closed") vs local APScheduler depending on the machine being on. This module gives the
# resident node agent its own schedule host: cowork/users register ScheduleSpecs via AgentServer /api/schedules;
# the agent event loop triggers local execution when due (execute_task chain: dedup/sandbox/concurrency gates),
# persists run records to disk, tasks keep running while the laptop is offline,
# and results are fetched via /api/schedules/{id} afterwards.
#
# Design constraints:
# - Only resident nodes (config.resident) accept them — /api/schedules on non-resident nodes always 403.
# - Schedulable task types are inference/embedding only (model-serving; plugin/test are not open to scheduled triggers,
# preventing operator commands from being replayed on a timer).
# - Persistence: schedules.json atomic write (tmp+replace+fsync), both schedules + run records stored;
# restored on agent restart. interval-type re-arms from now+every_seconds after restart (missed ticks are not caught up,
# storm guard); daily/weekly naturally continue from the next matching time.
# - All operations inside a single event loop, lock-free; file IO moved off the event loop via asyncio.to_thread.

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

# Task types that can be scheduled — model-serving only. Command-type plugin/test/supervisor_rpc etc. are not open,
# preventing timers from replaying operator commands (#82 security boundary).
SCHEDULABLE_TASK_TYPES = {"inference", "embedding"}

_SCHEDULE_KINDS = {"interval", "daily", "weekly"}

# Per-schedule run record ring cap — prevents unbounded memory on long-running resident nodes.
_MAX_RUNS_PER_SCHEDULE = 50

# interval lower bound — below this counts as a config error (hot loop).
_MIN_INTERVAL_SECONDS = 60


# Scheduled task spec — kind tri-state: interval (every_seconds) / daily (at) / weekly (weekday+at).
@dataclass
class ScheduleSpec:
    schedule_id: str
    kind: str
    every_seconds: int = 0
    at: str = ""
    weekday: int = -1
    task_type: str = "inference"
    model_name: str = ""
    params: dict[str, Any] = field(default_factory=dict)
    timeout_seconds: float = 300.0
    enabled: bool = True

    # Validate fields; raise ValueError on invalid (server layer converts to 400).
    def validate(self) -> None:
        if self.kind not in _SCHEDULE_KINDS:
            raise ValueError(f"kind 须为 {_SCHEDULE_KINDS} 之一, 得到 {self.kind!r}")
        if self.task_type not in SCHEDULABLE_TASK_TYPES:
            raise ValueError(f"task_type 须为 {SCHEDULABLE_TASK_TYPES} 之一, 得到 {self.task_type!r}")
        if self.kind == "interval":
            if self.every_seconds < _MIN_INTERVAL_SECONDS:
                raise ValueError(f"interval every_seconds 须 >= {_MIN_INTERVAL_SECONDS}")
        else:
            if not self._parse_at():
                raise ValueError(f"daily/weekly 须提供 HH:MM 格式 at, 得到 {self.at!r}")
            if self.kind == "weekly" and not (0 <= self.weekday <= 6):
                raise ValueError(f"weekly weekday 须 0(周一)-6(周日), 得到 {self.weekday}")

    def _parse_at(self) -> tuple[int, int] | None:
        try:
            parts = self.at.split(":")
            if len(parts) != 2:
                return None
            hh, mm = int(parts[0]), int(parts[1])
            if 0 <= hh <= 23 and 0 <= mm <= 59:
                return (hh, mm)
            return None
        except (ValueError, AttributeError):
            return None

    # Compute the next trigger time (epoch seconds, same source as now). Deterministic and directly tied to now.
    def next_run_at(self, now: float | None = None) -> float:
        now = now if now is not None else time.time()
        if self.kind == "interval":
            return now + self.every_seconds
        hh, mm = self._parse_at() or (0, 0)
        now_dt = time.localtime(now)
        # Rebuild today's at time from struct_time fields (mktime local timezone, same source as time.time()).
        base = time.mktime(
            (
                now_dt.tm_year,
                now_dt.tm_mon,
                now_dt.tm_mday,
                hh,
                mm,
                0,
                now_dt.tm_wday,
                now_dt.tm_yday,
                -1,
            )
        )
        if base > now:
            return base
        # Today already passed → tomorrow (daily) / next matching weekday (weekly)
        if self.kind == "daily":
            return base + 86400
        # weekly: weekday 0=Monday (same convention as time.localtime tm_wday, 0=Monday)
        days_ahead = (self.weekday - now_dt.tm_wday) % 7
        if days_ahead == 0 and base > now:
            return base
        if days_ahead == 0:
            days_ahead = 7
        return base + days_ahead * 86400

    def to_dict(self) -> dict[str, Any]:
        return {
            "schedule_id": self.schedule_id,
            "kind": self.kind,
            "every_seconds": self.every_seconds,
            "at": self.at,
            "weekday": self.weekday,
            "task_type": self.task_type,
            "model_name": self.model_name,
            "params": self.params,
            "timeout_seconds": self.timeout_seconds,
            "enabled": self.enabled,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> ScheduleSpec:
        return cls(
            schedule_id=d.get("schedule_id", ""),
            kind=d.get("kind", ""),
            every_seconds=int(d.get("every_seconds", 0)),
            at=d.get("at", ""),
            weekday=int(d.get("weekday", -1)),
            task_type=d.get("task_type", "inference"),
            model_name=d.get("model_name", ""),
            params=dict(d.get("params", {})),
            timeout_seconds=float(d.get("timeout_seconds", 300.0)),
            enabled=bool(d.get("enabled", True)),
        )


# Single-trigger record — full task result stored (incl. inference output); ring cap prevents unbounded growth.
@dataclass
class ScheduleRun:
    seq: int
    task_id: str
    status: str
    started_at: float
    finished_at: float = 0.0
    error: str = ""
    result: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "task_id": self.task_id,
            "status": self.status,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "error": self.error,
            "result": self.result,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> ScheduleRun:
        return cls(
            seq=int(d.get("seq", 0)),
            task_id=d.get("task_id", ""),
            status=d.get("status", "failed"),
            started_at=float(d.get("started_at", 0.0)),
            finished_at=float(d.get("finished_at", 0.0)),
            error=d.get("error", ""),
            result=dict(d.get("result", {})),
        )


# Resident node schedule host — register/trigger/record/persist, single-threaded lock-free inside the event loop.
#
# executor contract: async (task: dict) -> dict — pass NodeAgent.execute_task directly.
# Task body aligns with the execute_task consumption contract {task_id, type, model, params}.
#
class ScheduleHost:
    def __init__(
        self,
        resident: bool,
        executor: Callable[[dict[str, Any]], Awaitable[dict[str, Any]]],
        store_path: Path | None = None,
        tick_seconds: float = 5.0,
    ):
        self._resident = resident
        self._executor = executor
        self._store_path = store_path or Path.home() / ".fusion" / "multi-node" / "schedules.json"
        self._tick_seconds = max(tick_seconds, 1.0)
        self._schedules: dict[str, ScheduleSpec] = {}
        self._next_run: dict[str, float] = {}
        self._runs: dict[str, list[ScheduleRun]] = {}
        self._seq: dict[str, int] = {}
        self._loop_task: asyncio.Task | None = None
        self._running = False

    # ── Register/query (synchronous in-memory ops) ──

    # Register or overwrite (same id = PATCH). Raises ValueError on validation failure.
    def register(self, spec: ScheduleSpec) -> dict[str, Any]:
        if not self._resident:
            raise PermissionError("not_resident")
        spec.validate()
        if not spec.schedule_id:
            spec.schedule_id = f"sched-{uuid.uuid4().hex[:8]}"
        # params must be JSON-serializable — persistence prerequisite; unserializable payloads rejected at registration.
        try:
            json.dumps(spec.params)
        except (TypeError, ValueError) as e:
            raise ValueError(f"params 不可 JSON 序列化: {e}") from e
        self._schedules[spec.schedule_id] = spec
        self._seq.setdefault(spec.schedule_id, 0)
        self._runs.setdefault(spec.schedule_id, [])
        self._next_run[spec.schedule_id] = spec.next_run_at()
        logger.info(f"#82 注册定时任务: {spec.schedule_id} kind={spec.kind} task_type={spec.task_type}")
        self.save()
        return spec.to_dict()

    def remove(self, schedule_id: str) -> bool:
        if schedule_id not in self._schedules:
            return False
        self._schedules.pop(schedule_id, None)
        self._next_run.pop(schedule_id, None)
        self._runs.pop(schedule_id, None)
        self._seq.pop(schedule_id, None)
        logger.info(f"#82 移除定时任务: {schedule_id}")
        self.save()
        return True

    def list_schedules(self) -> list[dict[str, Any]]:
        return [{**s.to_dict(), "next_run_at": self._next_run.get(sid, 0.0)} for sid, s in self._schedules.items()]

    def get(self, schedule_id: str) -> dict[str, Any] | None:
        spec = self._schedules.get(schedule_id)
        if spec is None:
            return None
        return {
            **spec.to_dict(),
            "next_run_at": self._next_run.get(schedule_id, 0.0),
            "runs": [r.to_dict() for r in self._runs.get(schedule_id, [])],
        }

    # Enable/disable — disabled does not trigger but keeps the registration (cowork pause semantics).
    def set_enabled(self, schedule_id: str, enabled: bool) -> dict[str, Any] | None:
        spec = self._schedules.get(schedule_id)
        if spec is None:
            return None
        spec.enabled = enabled
        self._next_run[schedule_id] = spec.next_run_at() if enabled else 0.0
        self.save()
        return spec.to_dict()

    # ── Persistence ──

    # Atomic persist (tmp+replace+fsync). File IO runs synchronously at register/remove, outside the trigger path;
    # the trigger loop never persists (in-memory append only, flushed at stop/load), so the event loop is not blocked.
    #
    def save(self) -> None:
        try:
            self._store_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._store_path.with_suffix(self._store_path.suffix + ".tmp")
            payload = {
                "schedules": [s.to_dict() for s in self._schedules.values()],
                "runs": {sid: [r.to_dict() for r in runs] for sid, runs in self._runs.items()},
                "saved_at": time.time(),
            }
            with open(tmp, "w") as f:
                json.dump(payload, f, ensure_ascii=False)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self._store_path)
            logger.debug(f"#82 定时任务落盘: {len(self._schedules)} schedules → {self._store_path}")
        except Exception as e:
            logger.error(f"#82 定时任务落盘失败: {e}")

    # Startup restore. Corrupt file warns and starts empty. Returns the restored count.
    #
    # interval-type: next_run = now + every_seconds (missed ticks across restart are not caught up).
    # daily/weekly: take the next matching time. disabled stays disabled.
    #
    def load(self) -> int:
        if not self._store_path.exists():
            return 0
        try:
            data = json.loads(self._store_path.read_text())
        except Exception as e:
            logger.error(f"#82 定时任务恢复读盘失败: {e}")
            return 0
        now = time.time()
        restored = 0
        for d in data.get("schedules", []):
            try:
                spec = ScheduleSpec.from_dict(d)
                spec.validate()
            except Exception as e:
                logger.warning(f"#82 定时任务恢复跳过 {d.get('schedule_id', '?')}: {e}")
                continue
            self._schedules[spec.schedule_id] = spec
            self._seq.setdefault(spec.schedule_id, 0)
            self._next_run[spec.schedule_id] = spec.next_run_at(now)
            restored += 1
        for sid, runs in data.get("runs", {}).items():
            if sid not in self._schedules:
                continue
            try:
                self._runs[sid] = [ScheduleRun.from_dict(r) for r in runs][-_MAX_RUNS_PER_SCHEDULE:]
                if self._runs[sid]:
                    self._seq[sid] = max(r.seq for r in self._runs[sid])
            except Exception as e:
                logger.warning(f"#82 运行记录恢复跳过 {sid}: {e}")
        logger.info(f"#82 定时任务恢复: {restored} schedules ({self._store_path})")
        return restored

    # ── Trigger loop ──

    def start(self) -> None:
        if self._loop_task is not None and not self._loop_task.done():
            return
        self._running = True
        self._loop_task = asyncio.create_task(self._loop())
        logger.info(f"#82 调度宿主启动: tick={self._tick_seconds}s schedules={len(self._schedules)}")

    async def stop(self) -> None:
        self._running = False
        if self._loop_task and not self._loop_task.done():
            self._loop_task.cancel()
            try:
                await self._loop_task
            except asyncio.CancelledError:
                pass
        self._loop_task = None
        self.save()
        logger.info("#82 调度宿主停止")

    # Due trigger — single-threaded event loop; fire awaits executor (execute_task), concurrency gate as backstop.
    async def _loop(self) -> None:
        while self._running:
            try:
                now = time.time()
                due = [
                    sid
                    for sid, spec in self._schedules.items()
                    if spec.enabled and self._next_run.get(sid, float("inf")) <= now
                ]
                for sid in due:
                    await self._fire(sid, now)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"#82 调度循环异常: {e}")
            await asyncio.sleep(self._tick_seconds)

    # Trigger once — build the task body → executor (execute_task) → record the run result → re-arm the next round.
    async def _fire(self, schedule_id: str, now: float) -> None:
        spec = self._schedules.get(schedule_id)
        if spec is None:
            self._next_run.pop(schedule_id, None)
            return
        self._seq[schedule_id] = self._seq.get(schedule_id, 0) + 1
        seq = self._seq[schedule_id]
        task_id = f"{schedule_id}-{seq:06d}"
        run = ScheduleRun(seq=seq, task_id=task_id, status="running", started_at=now)
        task = {
            "task_id": task_id,
            "type": spec.task_type,
            "model": spec.model_name,
            "params": dict(spec.params),
        }
        logger.info(f"#82 触发定时任务: {schedule_id} seq={seq} task_id={task_id}")
        try:
            result = await self._executor(task)
        except Exception as e:
            result = {"error": str(e)}
            logger.error(f"#82 定时任务执行异常: {task_id}: {e}")
        run.finished_at = time.time()
        if result.get("error"):
            run.status = "failed"
            run.error = result.get("error", "")
        else:
            run.status = "completed"
            run.result = result
        runs = self._runs.setdefault(schedule_id, [])
        runs.append(run)
        if len(runs) > _MAX_RUNS_PER_SCHEDULE:
            del runs[:-_MAX_RUNS_PER_SCHEDULE]
        # Re-arm: counted from the trigger time (interval drift accumulation is acceptable; daily/weekly next match).
        # Multiple missed ticks trigger once (dedup via the due set), no catch-up storm.
        self._next_run[schedule_id] = spec.next_run_at()
        logger.info(f"#82 定时任务完成: {task_id} status={run.status} 耗时 {run.finished_at - run.started_at:.1f}s")
