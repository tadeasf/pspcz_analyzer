"""Version diffs: which pairs of texts go to the LLM."""

from pathlib import Path

import pytest

from pspcz_analyzer.config import TISKY_META_DIR, TISKY_TEXT_DIR, TISKY_VERSION_DIFFS_DIR
from pspcz_analyzer.fileio import write_text_atomic
from pspcz_analyzer.services.tisk import version_service
from pspcz_analyzer.services.tisk.version_service import _drop_later_diffs


class _LLM:
    def is_available(self) -> bool:
        return True


def test_only_new_pairs_are_compared(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The daily refresh compared all pairs of active bills again, with the same texts."""
    compared: list[tuple[int, int]] = []

    def compare(llm, path_old, path_new, ct1_old, ct1_new, period, ct) -> dict[str, str]:
        compared.append((ct1_old, ct1_new))
        return {"cs": f"{ct1_old} a {ct1_new}", "en": ""}

    monkeypatch.setattr(version_service, "VERSION_DIFF_MAX_PAIRS", 0)
    monkeypatch.setattr(version_service, "create_llm_client", _LLM)
    monkeypatch.setattr(version_service, "_compare_version_pair_bilingual", compare)
    texts = tmp_path / TISKY_TEXT_DIR / "10"
    diffs = tmp_path / TISKY_META_DIR / "10" / TISKY_VERSION_DIFFS_DIR

    def run() -> dict[str, str]:
        compared.clear()
        return version_service.analyze_version_diffs_sync(10, [7], tmp_path)[0]

    for name in ("7", "7_1", "7_3"):
        write_text_atomic("text", texts / f"{name}.txt")
    run()
    assert sorted(compared) == [(0, 1), (1, 3)]
    assert run() == {"7_1": "0 a 1", "7_3": "1 a 3"}
    assert compared == []

    # version 2 failed to download at first: the diff of 3 must not stay against 1
    write_text_atomic("text", texts / "7_2.txt")
    _drop_later_diffs(diffs, 7, 2)
    assert run() == {"7_1": "0 a 1", "7_2": "1 a 2", "7_3": "2 a 3"}
    assert sorted(compared) == [(1, 2), (2, 3)]
