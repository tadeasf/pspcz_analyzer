"""llm_map: ordered results, errors raised at the caller; save_along: partial saves."""

import pytest

from pspcz_analyzer.services.llm import helpers, llm_map, save_along


def test_results_keep_the_input_order() -> None:
    assert list(llm_map(lambda x: x * 2, range(20))) == [x * 2 for x in range(20)]


def test_worker_error_is_raised_to_the_caller() -> None:
    def fail_on_3(x: int) -> int:
        if x == 3:
            raise RuntimeError("stop")
        return x

    with pytest.raises(RuntimeError, match="stop"):
        list(llm_map(fail_on_3, range(10)))


def _saves_of(results: object) -> tuple[list[int], list[list[int]]]:
    """Results taken from ``save_along`` and what each save stored."""
    taken: list[int] = []
    saves: list[list[int]] = []
    for x in save_along(results, lambda: saves.append(list(taken))):  # type: ignore[arg-type]
        taken.append(x)
    return taken, saves


def test_saves_once_at_the_end_of_a_short_run() -> None:
    assert _saves_of(iter([1, 2, 3])) == ([1, 2, 3], [[1, 2, 3]])
    assert _saves_of(iter([])) == ([], [])


def test_saves_during_a_long_run(monkeypatch) -> None:
    monkeypatch.setattr(helpers, "SAVE_EVERY_SECONDS", 0)
    assert _saves_of(iter([1, 2])) == ([1, 2], [[1], [1, 2]])


def test_a_stopped_run_stores_what_it_finished() -> None:
    def work(x: int) -> int:
        if x == 2:
            raise RuntimeError("stop")
        return x

    taken: list[int] = []
    saves: list[list[int]] = []
    with pytest.raises(RuntimeError, match="stop"):
        for x in save_along(llm_map(work, range(5)), lambda: saves.append(list(taken))):
            taken.append(x)
    assert saves == [[0, 1]]
