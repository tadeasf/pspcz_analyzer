"""Topic classification and consolidation for parliamentary prints."""

from collections.abc import Callable
from pathlib import Path

import polars as pl
from loguru import logger

from pspcz_analyzer.config import TISKY_META_DIR
from pspcz_analyzer.fileio import write_parquet_atomic
from pspcz_analyzer.services import llm_issues
from pspcz_analyzer.services.llm import (
    LLMClient,
    create_llm_client,
    deserialize_topics,
    llm_map,
    serialize_topics,
)

# How many newly classified tisky to accumulate before flushing the parquet.
# Writing after every single tisk rewrites the whole period file – O(n²) I/O
# that turns re-classification of a large cache into hours. Batching keeps
# crash-resume cheap (at most this many classifications are redone).
_SAVE_EVERY_TISKS = 25


def classify_and_save(
    period: int,
    text_paths: dict[int, Path],
    cache_dir: Path,
    progress_callback: Callable[[int, int], None] | None = None,
    cancel_check: Callable[[], None] | None = None,
    force_cts: set[int] | None = None,
) -> tuple[dict[int, list[str]], dict[int, str], dict[int, str]]:
    """Run topic classification on extracted texts, save parquet, return maps.

    Uses LLM when available (free-form topics), falls back to keyword matching.
    Saves periodically (every _SAVE_EVERY_TISKS new records, plus once at the
    end) and resumes from where it left off. Smart caching: tisks with topics
    but no summary are re-processed for summaries only (2 LLM calls instead of 4).

    Args:
        force_cts: Tisk numbers to fully re-classify + re-summarize even if
            already cached (used by the daily refresh for active bills).

    Returns (topic_map, summary_map, summary_en_map).
    """
    force_cts = force_cts or set()
    meta_dir = cache_dir / TISKY_META_DIR / str(period)
    meta_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = meta_dir / "topic_classifications.parquet"

    # Load existing records to resume from (if any)
    existing: dict[int, dict] = {}
    if parquet_path.exists():
        df = pl.read_parquet(parquet_path)
        for row in df.iter_rows(named=True):
            existing[row["ct"]] = row

    # Figure out which tisky still need processing:
    # - completely new (not in existing)
    # - partially done (has topics but no summary)
    remaining: dict[int, Path] = {}
    incomplete: dict[int, dict] = {}
    for ct, p in text_paths.items():
        if ct in force_cts:
            # Forced re-run: re-classify + re-summarize from scratch
            remaining[ct] = p
        elif ct not in existing:
            remaining[ct] = p
        elif not existing[ct].get("summary"):
            # Has record but missing summary – needs re-processing
            remaining[ct] = p
            incomplete[ct] = existing[ct]

    llm = create_llm_client()
    use_ai = llm.is_available()
    if use_ai:
        llm_issues.clear(cache_dir, period, "classify_and_summarize")
    elif remaining:
        llm_issues.record(
            cache_dir,
            period,
            "classify_and_summarize",
            f"LLM unavailable, {len(remaining)} tisky classified by keywords only",
        )
    total = len(text_paths)
    fully_done = sum(1 for ct in existing if ct not in incomplete and ct not in force_cts)

    if fully_done > 0 or incomplete:
        logger.info(
            "[tisk pipeline] Resuming: {} fully done, {} need summaries, {} new – {} total",
            fully_done,
            len(incomplete),
            len(remaining) - len(incomplete),
            total,
        )

    # Start from fully-done existing records (forced cts are rebuilt below)
    records = [row for ct, row in existing.items() if ct not in incomplete and ct not in force_cts]

    if use_ai:
        logger.info(
            "[tisk pipeline] LLM available ({}), using AI classification + summarization ({} to process)",
            llm.model,
            len(remaining),
        )
    else:
        logger.warning(
            "[tisk pipeline] LLM not available, skipping classification ({} unprocessed tisks)",
            len(remaining),
        )
        # Without LLM, return whatever we have cached
        return _build_topic_summary_maps(records, period)

    numbered = list(enumerate(sorted(remaining.items()), fully_done + 1))

    def _one(item: tuple[int, tuple[int, Path]]) -> dict:
        i, (ct, text_path) = item
        if cancel_check:
            cancel_check()
        return _classify_single_tisk(
            ct,
            text_path,
            llm,
            use_ai,
            i,
            total,
            existing_record=incomplete.get(ct),
            cancel_check=cancel_check,
        )

    new_since_save = 0
    for (i, _item), record in zip(numbered, llm_map(_one, numbered), strict=True):
        records.append(record)
        new_since_save += 1

        # Periodic atomic save (the frontend may read this parquet at any
        # moment) so a crash redoes at most _SAVE_EVERY_TISKS classifications
        if new_since_save >= _SAVE_EVERY_TISKS:
            write_parquet_atomic(pl.DataFrame(records), parquet_path)
            new_since_save = 0

        if progress_callback is not None:
            progress_callback(i, total)

    # Flush any records not yet written
    if new_since_save:
        write_parquet_atomic(pl.DataFrame(records), parquet_path)

    # Build return maps from all records (existing + new)
    return _build_topic_summary_maps(records, period)


def _classify_single_tisk(
    ct: int,
    text_path: Path,
    llm: LLMClient,
    use_ai: bool,
    i: int,
    total: int,
    existing_record: dict | None = None,
    cancel_check: Callable[[], None] | None = None,
) -> dict:
    """Classify a single tisk via LLM and return its record dict.

    Smart caching: if existing_record has topics but no summary, only
    generates the summary (2 LLM calls). If nothing exists, does a
    combined classify+summarize call (2 LLM calls instead of 4).
    """
    text = text_path.read_text(encoding="utf-8")
    source = "unclassified"

    # Check what we already have from a previous run
    has_topics = bool(
        existing_record and existing_record.get("topic") and existing_record["topic"] != "[]"
    )
    has_summary = bool(existing_record and existing_record.get("summary"))

    topics: list[str] = []
    topics_en: list[str] = []
    summary = ""
    summary_en = ""

    if use_ai:
        if has_topics and not has_summary:
            # Topics already cached – only generate summaries
            topics = deserialize_topics(existing_record["topic"])  # type: ignore[index]
            topics_en = deserialize_topics(existing_record.get("topic_en", "[]"))  # type: ignore[arg-type]
            source = existing_record.get("source", f"llm:{llm.model}")  # type: ignore[union-attr]
            logger.info(
                "[tisk pipeline] [{}/{}] tisk ct={} has topics, generating summaries only ...",
                i,
                total,
                ct,
            )
            if cancel_check:
                cancel_check()
            summaries = llm.summarize_bilingual(text, "")
            summary = summaries["cs"]
            summary_en = summaries["en"]
        else:
            # No cached data – do combined classify+summarize (2 calls instead of 4)
            logger.info(
                "[tisk pipeline] [{}/{}] AI classify+summarize tisk ct={} (bilingual) ...",
                i,
                total,
                ct,
            )
            if cancel_check:
                cancel_check()
            topics, topics_en, summary, summary_en = llm.classify_and_summarize_bilingual(text, "")
            if topics:
                source = f"llm:{llm.model}"
        logger.info(
            "[tisk pipeline] [{}/{}] tisk ct={} -> topics={} topics_en={} "
            "summary={}chars summary_en={}chars ({})",
            i,
            total,
            ct,
            topics or "(none)",
            topics_en or "(none)",
            len(summary),
            len(summary_en),
            source,
        )

    return {
        "ct": ct,
        "topic": serialize_topics(topics),
        "topic_en": serialize_topics(topics_en),
        "summary": summary,
        "summary_en": summary_en,
        "source": source,
    }


def consolidate_topics(
    period: int,
    cache_dir: Path,
    cancel_check: Callable[[], None] | None = None,
) -> tuple[dict[int, list[str]], dict[int, str], dict[int, str]]:
    """Run LLM-powered topic deduplication after classification.

    Reads the parquet, collects all unique topic labels, asks the LLM to
    consolidate similar ones, applies the mapping, and re-writes the parquet.

    Returns updated (topic_map, summary_map, summary_en_map).
    """
    meta_dir = cache_dir / TISKY_META_DIR / str(period)
    parquet_path = meta_dir / "topic_classifications.parquet"
    consolidated_marker = meta_dir / "topics_consolidated.done"

    if not parquet_path.exists():
        logger.warning("[tisk pipeline] No parquet to consolidate for period {}", period)
        return {}, {}, {}

    df = pl.read_parquet(parquet_path)
    records = df.to_dicts()

    # If consolidation was already done, just return the maps from the parquet
    if consolidated_marker.exists():
        logger.info(
            "[tisk pipeline] Topics already consolidated for period {}, skipping",
            period,
        )
        return _build_topic_summary_maps(records, period, log=False)

    # Collect all unique topic labels (Czech and English)
    all_topics_cs: set[str] = set()
    all_topics_en: set[str] = set()
    for r in records:
        for t in deserialize_topics(r.get("topic", "")):
            all_topics_cs.add(t)
        for t in deserialize_topics(r.get("topic_en", "")):
            all_topics_en.add(t)

    unique_topics_cs = sorted(all_topics_cs)
    unique_topics_en = sorted(all_topics_en)

    if len(unique_topics_cs) <= 10 and len(unique_topics_en) <= 10:
        logger.info(
            "[tisk pipeline] Only {} CS + {} EN unique topics for period {}, skipping consolidation",
            len(unique_topics_cs),
            len(unique_topics_en),
            period,
        )
        consolidated_marker.touch()
        return _build_topic_summary_maps(records, period, log=False)

    llm = create_llm_client()
    if not llm.is_available():
        llm_issues.record(
            cache_dir, period, "consolidate_topics", "LLM unavailable, topic consolidation skipped"
        )
        return _build_topic_summary_maps(records, period, log=False)

    logger.info(
        "[tisk pipeline] Consolidating topics for period {}: {} CS + {} EN unique topics",
        period,
        len(unique_topics_cs),
        len(unique_topics_en),
    )
    if cancel_check:
        cancel_check()
    mapping_cs, mapping_en = llm.consolidate_topics_bilingual(unique_topics_cs, unique_topics_en)

    # Count how many actually changed
    changed_cs = sum(1 for old, new in mapping_cs.items() if old != new)
    changed_en = sum(1 for old, new in mapping_en.items() if old != new)
    logger.info(
        "[tisk pipeline] Consolidated topics for period {}: CS {} -> {} ({} remapped), EN {} -> {} ({} remapped)",
        period,
        len(unique_topics_cs),
        len(set(mapping_cs.values())),
        changed_cs,
        len(unique_topics_en),
        len(set(mapping_en.values())),
        changed_en,
    )

    # Apply mappings to all records
    for r in records:
        old_topics = deserialize_topics(r.get("topic", ""))
        new_topics = _apply_topic_mapping(old_topics, mapping_cs)
        r["topic"] = serialize_topics(new_topics)

        old_topics_en = deserialize_topics(r.get("topic_en", ""))
        new_topics_en = _apply_topic_mapping(old_topics_en, mapping_en)
        r["topic_en"] = serialize_topics(new_topics_en)

    # Re-write parquet (atomic – the frontend may read it at any moment)
    write_parquet_atomic(pl.DataFrame(records), parquet_path)

    # Write marker so we don't re-consolidate on next startup
    consolidated_marker.touch()

    return _build_topic_summary_maps(records, period)


def _apply_topic_mapping(topics: list[str], mapping: dict[str, str]) -> list[str]:
    """Apply a consolidation mapping to a list of topics, deduplicating."""
    new_topics = [mapping.get(t, t) for t in topics]
    seen: set[str] = set()
    deduped: list[str] = []
    for t in new_topics:
        if t not in seen:
            seen.add(t)
            deduped.append(t)
    return deduped


def _build_topic_summary_maps(
    records: list[dict],
    period: int,
    log: bool = True,
) -> tuple[dict[int, list[str]], dict[int, str], dict[int, str]]:
    """Build topic, summary, and summary_en maps from classification records.

    English topics are not returned here – consumers read the ``topic_en``
    parquet column through TiskCacheManager.topic_en_cache instead.
    """
    topic_map: dict[int, list[str]] = {}
    summary_map: dict[int, str] = {}
    summary_en_map: dict[int, str] = {}
    for r in records:
        parsed = deserialize_topics(r.get("topic", ""))
        if parsed:
            topic_map[r["ct"]] = parsed
        if r.get("summary"):
            summary_map[r["ct"]] = r["summary"]
        if r.get("summary_en"):
            summary_en_map[r["ct"]] = r["summary_en"]

    if log:
        classified = len(topic_map)
        ai_count = sum(1 for r in records if r.get("source", "").startswith(("ollama", "llm:")))
        logger.info(
            "[tisk pipeline] Classified {}/{} tisky for period {} (AI: {}, keyword: {})",
            classified,
            len(records),
            period,
            ai_count,
            classified - ai_count,
        )

    return topic_map, summary_map, summary_en_map
