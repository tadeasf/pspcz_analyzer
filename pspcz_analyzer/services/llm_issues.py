"""LLM work that did not happen, kept until a later run does it (admin alert).

A stage that skips the LLM (it was unavailable) or a pipeline stopped by
``LLMUnavailable`` records an issue in ``llm_issues.json`` in the cache dir:
``{"<period>:<pipeline_type>": {period, pipeline_type, stage, reason, at}}``.
``pipeline_type`` is the admin pipeline that redoes the work (``tisk_classify``,
``tisk_diffs``, ``amendment_summarize``), so the dashboard alert can offer a
retry. A stage clears its issue when it starts with the LLM available.
"""

import json
import threading
from datetime import UTC, datetime
from pathlib import Path

from loguru import logger

from pspcz_analyzer.fileio import write_json_atomic

FILENAME = "llm_issues.json"
# Pipeline stage (PipelineStage / AmendmentStage value or name) -> admin pipeline that redoes it
RETRY_PIPELINE: dict[str, str] = {
    "classify_and_summarize": "tisk_classify",
    "consolidate_topics": "tisk_classify",
    "briefs": "tisk_classify",
    "vote_steno": "tisk_classify",
    "analyze_diffs": "tisk_diffs",
    "llm_summarize": "amendment_summarize",
}
_lock = threading.Lock()


def _path(cache_dir: Path) -> Path:
    return cache_dir / FILENAME


def load(cache_dir: Path) -> dict[str, dict]:
    """All open issues (empty when the file is missing or unreadable)."""
    path = _path(cache_dir)
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        logger.opt(exception=True).warning("[llm issues] Cannot read {}", path)
        return {}


def record(cache_dir: Path, period: int, stage: str, reason: str) -> None:
    """Remember that ``stage`` of ``period`` ran without the LLM.

    Args:
        cache_dir: Base cache directory.
        period: Electoral period.
        stage: Key of RETRY_PIPELINE.
        reason: Short human-readable cause.
    """
    pipeline_type = RETRY_PIPELINE[stage]
    with _lock:
        issues = load(cache_dir)
        issues[f"{period}:{pipeline_type}"] = {
            "period": period,
            "pipeline_type": pipeline_type,
            "stage": stage,
            "reason": reason,
            "at": datetime.now(UTC).isoformat(timespec="seconds"),
        }
        write_json_atomic(issues, _path(cache_dir))
    logger.warning("[llm issues] Period {} {}: {}", period, stage, reason)


def clear(cache_dir: Path, period: int, stage: str) -> None:
    """Forget the issue of the pipeline that redoes ``stage`` (the LLM is back)."""
    key = f"{period}:{RETRY_PIPELINE[stage]}"
    with _lock:
        issues = load(cache_dir)
        if issues.pop(key, None) is not None:
            write_json_atomic(issues, _path(cache_dir))
