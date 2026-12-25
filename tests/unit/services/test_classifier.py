"""Tests for what the tisk topic classifier asks the LLM and when it saves."""

from pathlib import Path

import polars as pl
import pytest

from pspcz_analyzer.config import TISKY_META_DIR
from pspcz_analyzer.fileio import write_parquet_atomic
from pspcz_analyzer.services.cancellation import PipelineCancelled
from pspcz_analyzer.services.tisk import classifier
from pspcz_analyzer.services.tisk.classifier import classify_and_save


class _FakeLLM:
    """Minimal LLM client stand-in: always available, never called."""

    model = "fake-model"

    def is_available(self) -> bool:
        return True


def _patch_classifier(monkeypatch) -> list[int]:
    """Fake the LLM client, per-tisk classification, and parquet writes.

    Returns:
        List that records the DataFrame height for every atomic write.
    """
    writes: list[int] = []
    monkeypatch.setattr(classifier, "create_llm_client", lambda: _FakeLLM())
    monkeypatch.setattr(
        classifier, "write_parquet_atomic", lambda df, path: writes.append(df.height)
    )
    monkeypatch.setattr(
        classifier,
        "_classify_single_tisk",
        lambda ct, text_path, llm, use_ai, i, total, existing_record=None, cancel_check=None: {
            "ct": ct,
            "topic": '["téma"]',
            "topic_en": '["topic"]',
            "summary": "souhrn",
            "summary_en": "summary",
            "source": "llm:fake-model",
        },
    )
    return writes


class TestClassifyAndSaveBatching:
    """classify_and_save must flush parquet now and then, not per tisk."""

    def test_short_run_saves_once(self, tmp_path: Path, monkeypatch) -> None:
        writes = _patch_classifier(monkeypatch)
        text_paths = {ct: tmp_path / f"{ct}.txt" for ct in range(1, 31)}

        topic_map, summary_map, summary_en_map = classify_and_save(9, text_paths, tmp_path)

        assert writes == [30]
        assert len(topic_map) == 30
        assert topic_map[1] == ["téma"]
        assert len(summary_map) == 30
        assert len(summary_en_map) == 30

    def test_no_writes_when_nothing_to_process(self, tmp_path: Path, monkeypatch) -> None:
        writes = _patch_classifier(monkeypatch)

        classify_and_save(9, {}, tmp_path)

        assert writes == []

    def test_progress_callback_fires_per_item(self, tmp_path: Path, monkeypatch) -> None:
        _patch_classifier(monkeypatch)
        text_paths = {ct: tmp_path / f"{ct}.txt" for ct in range(1, 4)}
        callbacks: list[tuple[int, int]] = []

        classify_and_save(
            9, text_paths, tmp_path, progress_callback=lambda i, t: callbacks.append((i, t))
        )

        assert callbacks == [(1, 3), (2, 3), (3, 3)]


def _row(ct: int, summary: str) -> dict:
    return {
        "ct": ct,
        "topic": '["téma"]',
        "topic_en": '["topic"]',
        "summary": summary,
        "summary_en": summary,
        "source": "llm:fake-model",
    }


def test_only_tisky_without_output_are_asked_and_a_stopped_run_keeps_every_row(
    tmp_path: Path, monkeypatch
) -> None:
    """The daily refresh sent all active bills again and dropped their rows until redone."""
    parquet = tmp_path / TISKY_META_DIR / "10" / "topic_classifications.parquet"
    write_parquet_atomic(pl.DataFrame([_row(1, "hotovo"), _row(2, ""), _row(3, "")]), parquet)
    asked: list[int] = []

    def classify(ct: int, *_a: object, **_k: object) -> dict:
        asked.append(ct)
        if ct == 3:
            raise PipelineCancelled(10)
        return _row(ct, "nové")

    monkeypatch.setattr(classifier, "create_llm_client", lambda: _FakeLLM())
    monkeypatch.setattr(classifier, "_classify_single_tisk", classify)
    with pytest.raises(PipelineCancelled):
        classify_and_save(10, {ct: tmp_path / f"{ct}.txt" for ct in (1, 2, 3)}, tmp_path)

    assert sorted(asked) == [2, 3]
    rows = pl.read_parquet(parquet).sort("ct")
    assert rows["summary"].to_list() == ["hotovo", "nové", ""]
