"""Tests for the admin log search and the LLM request stats."""

import pytest

from pspcz_analyzer.admin.log_stream import LogEntry, _source, search_entries
from pspcz_analyzer.services.llm.health import FailureCounter, LLMUnavailable


def _e(msg: str, level: str = "INFO", no: int = 20, t: str = "2026-11-28 10:00:00") -> LogEntry:
    return LogEntry(t, level, no, _source(msg, "pspcz_analyzer.services.x"), msg)


def test_source_from_tag_or_module() -> None:
    assert _source("[tisk pipeline] Started", "a.b") == "tisk pipeline"
    assert _source("no tag here", "pspcz_analyzer.services.coverage") == "coverage"


def test_search_words_level_source_newest_first() -> None:
    entries = [
        _e("[queue] Period 9 started"),
        _e("[llm] test completion failed after 60.0 s: ReadTimeout", "WARNING", 30),
        _e("[queue] Period 9 failed (LLM down)", "WARNING", 30),
        _e("[tisk pipeline] Period 10 complete"),
    ]
    assert [e.message for e in search_entries(entries, "period 9")] == [
        "[queue] Period 9 failed (LLM down)",
        "[queue] Period 9 started",
    ]
    assert len(search_entries(entries, min_level=30)) == 2
    assert [e.source for e in search_entries(entries, source="llm")] == ["llm"]
    assert len(search_entries(entries, limit=1)) == 1


def test_failure_counter_stats() -> None:
    c = FailureCounter(2)
    c.started()
    assert c.snapshot()["in_flight"] == 1
    c.finished()
    c.ok()
    c.rejected("HTTP 400")
    c.probed(False, 1.23, "ReadTimeout")
    s = c.snapshot()
    assert (s["in_flight"], s["ok"], s["rejected"], s["in_a_row"]) == (0, 1, 1, 0)
    assert s["last_failure"] == "rejected: HTTP 400"
    assert s["last_probe"]["seconds"] == 1.2
    c.failed("[t]", "ConnectError")
    with pytest.raises(LLMUnavailable):
        c.failed("[t]", "ConnectError")
    assert c.snapshot()["in_a_row"] == 2
    c.reset()
    assert c.snapshot()["failed"] == 0
