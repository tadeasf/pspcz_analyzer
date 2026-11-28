"""Tests for the per-period coverage counted from cache files."""

import json
from pathlib import Path

import polars as pl

from pspcz_analyzer.config import PERIOD_ORGAN_IDS
from pspcz_analyzer.services.coverage import period_coverage

TEXT = "Text zákona. " * 40  # above MIN_TEXT_BYTES


def _cache(tmp_path: Path) -> Path:
    """Period 10 with 3 tisky: two bills with text, one scanned PDF."""
    (tmp_path / "parquet").mkdir()
    pl.DataFrame(
        {"ct": [1, 2, 3], "id_druh": [1, 2, 9], "id_obdobi": [PERIOD_ORGAN_IDS[10]] * 3}
    ).write_parquet(tmp_path / "parquet" / "tisky_v2.parquet")
    pl.DataFrame({"id_hlasovani": [11, 12]}).write_parquet(
        tmp_path / "parquet" / "hl_hlasovani_10.parquet"
    )
    pdf, text = tmp_path / "tisky_pdf" / "10", tmp_path / "tisky_text" / "10"
    pdf.mkdir(parents=True)
    text.mkdir(parents=True)
    for ct in (1, 2, 3):
        (pdf / f"{ct}.pdf").write_bytes(b"%PDF")
    (text / "1.txt").write_text(TEXT)
    (text / "1_2.txt").write_text(TEXT)  # one version pair: 1 -> 1/2
    (text / "2.txt").write_text(TEXT)
    (text / "3.txt").write_text("")  # scan without a text layer
    meta = tmp_path / "tisky_meta" / "10"
    (meta / "briefs").mkdir(parents=True)
    pl.DataFrame({"ct": [1, 2], "topic": ["", ""], "summary": ["s", ""]}).write_parquet(
        meta / "topic_classifications.parquet"
    )
    (meta / "briefs" / "1.json").write_text(json.dumps({"status": "warning"}))
    steno = tmp_path / "vote_steno" / "10"
    (steno / "checks").mkdir(parents=True)
    (steno / "1.json").write_text(json.dumps({"11": {"status": "ok"}}))
    return tmp_path


def test_counts_done_and_missing(tmp_path: Path) -> None:
    cov = period_coverage(_cache(tmp_path), 10)
    got = {m.key: (m.done, m.total) for m in cov.metrics}
    assert got == {
        "texts": (2, 2),
        "classify": (1, 2),
        "briefs": (1, 2),
        "diffs": (0, 1),
        "vote_steno": (1, 2),
        "amendments": (0, 0),
    }
    assert cov.missing == 1 + 1 + 1 + 1
    assert not cov.complete
    assert any("OCR" in n for n in cov.handler_notes)  # the scan is a note, not missing


def test_unmatched_old_steno_is_a_note_not_missing(tmp_path: Path) -> None:
    cache = _cache(tmp_path)
    (cache / "vote_steno" / "10" / "1.json").unlink()
    cov = period_coverage(cache, 10)
    steno = next(m for m in cov.metrics if m.key == "vote_steno")
    assert steno.missing == 0
    assert any("steno format" in n for n in cov.handler_notes)


def test_unprocessed_period(tmp_path: Path) -> None:
    cov = period_coverage(_cache(tmp_path), 9)
    assert not cov.processed and cov.metrics == [] and not cov.complete
