"""Queue of periods to run through the full pipeline, one at a time (admin).

The state lives in ``pipeline_queue.json`` in the cache dir, so a paused or
interrupted queue survives a backend restart. The queue yields to every other
pipeline: before each period it waits until nothing else runs (the daily
refresh first of all, also manual admin runs and the startup run). A period
interrupted by the daily refresh or by Pause stays queued and runs again later;
the pipelines skip what is already cached, so it continues where it stopped.
A failed period (e.g. the LLM is down) pauses the queue with a note; a restart
tries it again, while a queue paused by hand stays paused.
"""

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Literal

from loguru import logger

from pspcz_analyzer.fileio import write_json_atomic

FILENAME = "pipeline_queue.json"
POLL_SECONDS = 30.0

RunResult = Literal["done", "cancelled", "failed"]


@dataclass
class QueueState:
    """Persisted queue state.

    Attributes:
        pending: Periods still to run, in order.
        done: Periods finished by this queue.
        current: Period running now, or None.
        paused: Paused by the admin or by a failure.
        note: Why the queue paused (empty when paused by hand or running).
    """

    pending: list[int] = field(default_factory=list)
    done: list[int] = field(default_factory=list)
    current: int | None = None
    paused: bool = False
    note: str = ""


class PeriodQueue:
    """Runs queued periods with ``run_period`` whenever ``busy`` says nothing else runs."""

    def __init__(
        self,
        cache_dir: Path,
        run_period: Callable[[int], Awaitable[RunResult]],
        busy: Callable[[], bool],
        cancel_period: Callable[[int], object],
        is_complete: Callable[[int], bool] = lambda _p: False,
    ) -> None:
        self._path = cache_dir / FILENAME
        self._run_period = run_period
        self._busy = busy
        self._cancel_period = cancel_period
        self._is_complete = is_complete
        self._task: asyncio.Task | None = None
        self.state = self._load()

    def _load(self) -> QueueState:
        """State from disk (empty queue when missing or unreadable)."""
        if not self._path.exists():
            return QueueState()
        try:
            state = QueueState(**json.loads(self._path.read_text("utf-8")))
        except (OSError, ValueError, TypeError):
            logger.opt(exception=True).warning("[queue] Cannot read {}, starting empty", self._path)
            return QueueState()
        state.current = None  # whatever ran before a restart is still pending
        if state.note:  # paused by a failure, not by the admin
            state.paused, state.note = False, ""
        return state

    def _save(self) -> None:
        write_json_atomic(asdict(self.state), self._path)

    @property
    def running(self) -> bool:
        """Whether the queue loop is active (it may be waiting for other pipelines)."""
        return self._task is not None and not self._task.done()

    def start(self, periods: list[int]) -> None:
        """Replace the queue with ``periods`` (run newest first) and start it."""
        self.state = QueueState(pending=sorted(set(periods), reverse=True))
        self._save()
        logger.info("[queue] Queued periods {}", self.state.pending)
        self.ensure_running()

    def add(self, periods: list[int]) -> None:
        """Append periods to the queue (kept newest first) and start it if not paused."""
        self.state.pending = sorted(set(self.state.pending) | set(periods), reverse=True)
        self._save()
        logger.info("[queue] Queued periods {}", self.state.pending)
        self.ensure_running()

    def pause(self, note: str = "") -> None:
        """Stop after cancelling the running period; it stays queued."""
        self.state.paused = True
        self.state.note = note
        self._save()
        if self.state.current is not None:
            self._cancel_period(self.state.current)
        logger.info("[queue] Paused{}", f": {note}" if note else "")

    def resume(self) -> None:
        """Continue a paused queue (also used at backend startup)."""
        self.state.paused = False
        self.state.note = ""
        self._save()
        self.ensure_running()

    def clear(self) -> None:
        """Drop the queue; a running period is cancelled."""
        current = self.state.current
        self.state = QueueState()
        self._save()
        if current is not None:
            self._cancel_period(current)

    async def stop(self) -> None:
        """Stop the loop on shutdown; queued periods stay on disk."""
        if self.running and self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)

    def ensure_running(self) -> None:
        """Start the loop when periods are queued and the queue is not paused."""
        if self.state.pending and not self.state.paused and not self.running:
            self._task = asyncio.create_task(self._loop(), name="period-queue")

    async def _loop(self) -> None:
        """Run pending periods until the queue is empty or paused."""
        while self.state.pending and not self.state.paused:
            if self._busy():
                await asyncio.sleep(POLL_SECONDS)
                continue
            period = self.state.pending[0]
            if await asyncio.to_thread(self._is_complete, period):
                logger.info("[queue] Period {} already complete, skipped", period)
                self._finish(period, "done")
                continue
            self.state.current = period
            self._save()
            logger.info("[queue] Period {} started ({} queued)", period, len(self.state.pending))
            result = await self._run_period(period)
            self._finish(period, result)
        logger.info(
            "[queue] Stopped ({} queued, paused={})", len(self.state.pending), self.state.paused
        )

    def _finish(self, period: int, result: RunResult) -> None:
        """Book one run: done leaves the queue, failed pauses it, cancelled stays."""
        self.state.current = None
        match result:
            case "done":
                if period in self.state.pending:
                    self.state.pending.remove(period)
                self.state.done.append(period)
                logger.info("[queue] Period {} done", period)
            case "failed":
                self.state.paused = True
                self.state.note = f"Period {period} failed (LLM down or an error, see logs)"
                logger.warning("[queue] {}", self.state.note)
            case "cancelled":
                logger.info("[queue] Period {} interrupted, stays queued", period)
        self._save()
