"""Tests for the admin period queue and the LLM issue log."""

import asyncio
from pathlib import Path

import polars as pl
import pytest

from pspcz_analyzer.config import PERIOD_ORGAN_IDS
from pspcz_analyzer.services import llm_issues, period_queue
from pspcz_analyzer.services.data_service import DataService
from pspcz_analyzer.services.period_queue import PeriodQueue, RunResult
from pspcz_analyzer.services.period_runs import PeriodRunsMixin


def _queue(tmp_path: Path, results: dict[int, list[RunResult]], busy: list[bool]) -> PeriodQueue:
    """Queue whose runs return the next scripted result per period."""

    async def run(period: int) -> RunResult:
        return results[period].pop(0)

    return PeriodQueue(tmp_path, run, lambda: busy.pop(0) if busy else False, lambda _p: None)


async def _drain(q: PeriodQueue) -> None:
    q.ensure_running()
    if q._task is not None:
        await asyncio.wait_for(q._task, timeout=2)


@pytest.fixture(autouse=True)
def _fast_poll(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(period_queue, "POLL_SECONDS", 0.001)


@pytest.mark.asyncio
async def test_runs_newest_first_and_retries_interrupted(tmp_path: Path) -> None:
    q = _queue(tmp_path, {9: ["done"], 10: ["cancelled", "done"]}, busy=[True, False])
    q.start([9, 10])
    await _drain(q)
    assert q.state.done == [10, 9]
    assert q.state.pending == []


@pytest.mark.asyncio
async def test_failure_pauses_and_resume_continues(tmp_path: Path) -> None:
    q = _queue(tmp_path, {10: ["failed", "done"], 9: ["done"]}, busy=[])
    q.start([10, 9])
    await _drain(q)
    assert q.state.paused and "10" in q.state.note
    assert q.state.pending == [10, 9]
    q.resume()
    await _drain(q)
    assert q.state.done == [10, 9]


@pytest.mark.asyncio
async def test_restart_continues_after_a_failure(tmp_path: Path) -> None:
    q = _queue(tmp_path, {10: ["failed"]}, busy=[])
    q.start([10, 8])
    await _drain(q)
    assert q.state.paused
    again = _queue(tmp_path, {10: ["done"], 8: ["done"]}, busy=[])
    assert again.state.pending == [10, 8]
    assert again.state.current is None
    await _drain(again)
    assert again.state.done == [10, 8]


def test_restart_keeps_a_queue_paused_by_hand(tmp_path: Path) -> None:
    q = _queue(tmp_path, {}, busy=[])
    q.state.pending = [10, 8]
    q.pause()
    again = _queue(tmp_path, {}, busy=[])
    assert again.state.paused
    assert again.state.pending == [10, 8]


def test_startup_run_leaves_queued_periods_to_the_queue(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Both ran them: the queue waited for the startup run and then did the same again."""
    svc = DataService(tmp_path)
    svc._tisky = pl.DataFrame(
        {"id_obdobi": [PERIOD_ORGAN_IDS[p] for p in (10, 9, 8)], "ct": [1] * 3}
    )
    started: list[list[int]] = []
    monkeypatch.setattr(
        svc.tisk_pipeline,
        "start_all_periods",
        lambda periods, on_complete: started.append([p for p, _ in periods]),
    )
    svc.start_all_tisk_pipelines()
    svc.queue.state.pending = [9, 8]
    svc.start_all_tisk_pipelines()
    svc.queue.state.pending = [10, 9, 8]
    svc.start_all_tisk_pipelines()
    assert started == [[10, 9, 8], [10]]


def test_llm_issues_record_and_clear(tmp_path: Path) -> None:
    llm_issues.record(tmp_path, 10, "briefs", "LLM unavailable")
    llm_issues.record(tmp_path, 10, "llm_summarize", "LLM unavailable")
    issues = llm_issues.load(tmp_path)
    assert set(issues) == {"10:tisk_classify", "10:amendment_summarize"}
    # any stage of the same retry pipeline clears it
    llm_issues.clear(tmp_path, 10, "classify_and_summarize")
    assert set(llm_issues.load(tmp_path)) == {"10:amendment_summarize"}


@pytest.mark.asyncio
async def test_add_keeps_order_and_skips_complete(tmp_path: Path) -> None:
    ran: list[int] = []

    async def run(period: int) -> RunResult:
        ran.append(period)
        return "done"

    q = PeriodQueue(tmp_path, run, lambda: False, lambda _p: None, lambda p: p == 9)
    q.state.paused = True
    q.add([8])
    q.add([10, 9])
    assert q.state.pending == [10, 9, 8]
    q.resume()
    await _drain(q)
    assert ran == [10, 8]  # 9 was already complete
    assert q.state.done == [10, 9, 8]


def test_period_run_without_llm_fails(tmp_path: Path) -> None:
    """A period whose stages skipped the LLM is not booked done (the queue pauses on it)."""
    runs = PeriodRunsMixin()
    runs.cache_dir = tmp_path
    assert runs._llm_result(10) == "done"
    llm_issues.record(tmp_path, 10, "briefs", "LLM unavailable")
    assert runs._llm_result(9) == "done"
    assert runs._llm_result(10) == "failed"
