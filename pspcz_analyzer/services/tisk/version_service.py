"""Sub-tisk version downloading and LLM diff analysis."""

import json
import time
from collections.abc import Callable
from dataclasses import asdict
from pathlib import Path

import pymupdf
from loguru import logger

from pspcz_analyzer.config import (
    PSP_REQUEST_DELAY,
    TISKY_META_DIR,
    TISKY_TEXT_DIR,
    TISKY_VERSION_DIFFS_DIR,
    VERSION_DIFF_MAX_PAIRS,
)
from pspcz_analyzer.fileio import write_text_atomic
from pspcz_analyzer.services import llm_issues
from pspcz_analyzer.services.llm import LLMClient, create_llm_client, llm_map
from pspcz_analyzer.services.tisk.io import (
    SubTiskVersion,
    download_subtisk_pdf,
    scrape_all_subtisk_documents,
)

pymupdf.TOOLS.mupdf_display_warnings(False)
pymupdf.TOOLS.mupdf_display_errors(False)


def download_subtisk_versions_sync(
    period: int,
    ct_numbers: list[int],
    cache_dir: Path,
    cancel_check: Callable[[], None] | None = None,
    progress_callback: Callable[[int, int], None] | None = None,
    force_active: bool = False,
    active_cts: set[int] | None = None,
) -> dict[int, list[dict]]:
    """Download all sub-tisk versions (CT1=0..N) for tisky in a period.

    Caches scan results as JSON per-ct so restarts skip already-processed tisky.

    Args:
        force_active: When True, re-scan cached cts in *active_cts* so daily
            refresh discovers newly published amendment/version PDFs.
        active_cts: Tisk numbers whose bills are still active (non-terminal).

    Returns:
        {ct: [SubTiskVersion dicts]} dict.
    """
    # JSON cache dir for sub-tisk scan results
    scan_dir = cache_dir / TISKY_META_DIR / str(period) / "subtisk_versions"
    scan_dir.mkdir(parents=True, exist_ok=True)

    result: dict[int, list[dict]] = {}
    total = len(ct_numbers)
    scraped = 0

    for i, ct in enumerate(ct_numbers, 1):
        if cancel_check:
            cancel_check()
        scan_cache = scan_dir / f"{ct}.json"

        # Load from JSON cache if available (unless force-refreshing an active bill)
        force = force_active and active_cts is not None and ct in active_cts
        if scan_cache.exists() and not force:
            try:
                data = json.loads(scan_cache.read_text(encoding="utf-8"))
                if data:  # non-empty means this ct has sub-versions
                    result[ct] = data
                if progress_callback:
                    progress_callback(i, total)
                continue
            except Exception:
                logger.debug("Bad cache for ct={}, re-scraping", ct)

        if i % 50 == 0 or i == 1:
            logger.info(
                "[tisk pipeline] Scraping sub-tisk versions for period {}: {}/{}",
                period,
                i,
                total,
            )

        # Scrape sub-tisk pages to find versions
        versions_data = scrape_all_subtisk_documents(period, ct)
        scraped += 1

        if len(versions_data) <= 1:
            # Only CT1=0 or nothing – save empty list to cache so we don't re-scrape
            scan_cache.write_text("[]", encoding="utf-8")
            time.sleep(PSP_REQUEST_DELAY)
            if progress_callback:
                progress_callback(i, total)
            continue

        text_dir = cache_dir / TISKY_TEXT_DIR / str(period)
        version_dicts = []

        for v in versions_data:
            if v.idd and v.ct1 > 0:  # CT1=0 is already downloaded by main pipeline
                pdf = download_subtisk_pdf(period, ct, v.ct1, v.idd, cache_dir)
                time.sleep(PSP_REQUEST_DELAY)

                # Extract text if PDF downloaded
                if pdf and _extract_subtisk_text(pdf, text_dir, ct, v):
                    _drop_later_diffs(scan_dir.parent / TISKY_VERSION_DIFFS_DIR, ct, v.ct1)

            vd = asdict(v)
            version_dicts.append(vd)

        # Save scan result to cache (even if version_dicts is just CT1=0)
        scan_cache.write_text(
            json.dumps(version_dicts, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        if version_dicts:
            result[ct] = version_dicts

        if progress_callback:
            progress_callback(i, total)

    logger.info(
        "[tisk pipeline] Sub-tisk versions for period {}: {} cached, {} new, {} with multiple versions",
        period,
        total - scraped,
        scraped,
        len(result),
    )
    return result


def _drop_later_diffs(diff_dir: Path, ct: int, ct1: int) -> None:
    """Remove diffs of versions after ``ct1``, whose text came late: they compare without it."""
    for path in diff_dir.glob(f"{ct}_*.txt"):
        version = path.stem.split("_")[1]
        if version.isdigit() and int(version) > ct1:
            path.unlink()


def _extract_subtisk_text(pdf: Path, text_dir: Path, ct: int, v: SubTiskVersion) -> bool:
    """Extract text from a sub-tisk PDF and update the version's flags.

    Returns:
        Whether a new text was stored.
    """
    new = False
    txt_dest = text_dir / f"{ct}_{v.ct1}.txt"
    txt_dest.parent.mkdir(parents=True, exist_ok=True)
    if not txt_dest.exists():
        try:
            doc = pymupdf.open(pdf)
            pages = [str(page.get_text()) for page in doc]
            doc.close()
            text = "\n\n".join(pages)
            if text.strip():
                write_text_atomic(text, txt_dest)
                v.has_text = new = True
        except Exception:
            logger.opt(exception=True).warning(
                "Failed to extract text from {}",
                pdf.name,
            )
    else:
        v.has_text = True
    v.has_pdf = True
    return new


def analyze_version_diffs_sync(
    period: int,
    ct_numbers: list[int],
    cache_dir: Path,
    progress_callback: Callable[[int, int], None] | None = None,
    cancel_check: Callable[[], None] | None = None,
) -> tuple[dict[str, str], dict[str, str]]:
    """Run LLM comparison on consecutive sub-tisk versions that have no diff yet.

    Returns ({"{ct}_{ct1}": diff_cs}, {"{ct}_{ct1}": diff_en}).
    """
    llm = create_llm_client()
    if not llm.is_available():
        llm_issues.record(
            cache_dir, period, "analyze_diffs", "LLM unavailable, version diffs skipped"
        )
        return {}, {}
    llm_issues.clear(cache_dir, period, "analyze_diffs")

    text_dir = cache_dir / TISKY_TEXT_DIR / str(period)
    diff_dir = cache_dir / TISKY_META_DIR / str(period) / TISKY_VERSION_DIFFS_DIR
    diff_dir.mkdir(parents=True, exist_ok=True)

    # Phase 1 – collect version texts and count total pairs
    ct_versions: list[tuple[int, list[tuple[int, Path]]]] = []
    total_pairs = 0
    for ct in ct_numbers:
        if not text_dir.exists():
            continue
        versions = _collect_version_texts(text_dir, ct)
        if len(versions) < 2:
            continue
        # Cap: keep only the N+1 most recent versions (= N pairs)
        if VERSION_DIFF_MAX_PAIRS > 0 and len(versions) > VERSION_DIFF_MAX_PAIRS + 1:
            versions = versions[-(VERSION_DIFF_MAX_PAIRS + 1) :]
        ct_versions.append((ct, versions))
        total_pairs += len(versions) - 1

    # Phase 2 – compare with per-pair progress tracking
    result: dict[str, str] = {}
    result_en: dict[str, str] = {}

    if progress_callback:
        progress_callback(0, total_pairs)

    pairs = [(ct, v[j], v[j + 1]) for ct, v in ct_versions for j in range(len(v) - 1)]

    def _one(pair: tuple[int, tuple[int, Path], tuple[int, Path]]) -> tuple[str, str, str]:
        ct, (ct1_old, path_old), (ct1_new, path_new) = pair
        if cancel_check:
            cancel_check()
        diff_key = f"{ct}_{ct1_new}"
        diff_file = diff_dir / f"{diff_key}.txt"
        diff_file_en = diff_dir / f"{diff_key}_en.txt"
        # Check cache – both CS and EN
        if diff_file.exists():
            en = diff_file_en.read_text(encoding="utf-8") if diff_file_en.exists() else ""
            return diff_key, diff_file.read_text(encoding="utf-8"), en
        summaries = _compare_version_pair_bilingual(
            llm, path_old, path_new, ct1_old, ct1_new, period, ct
        )
        if summaries["cs"]:
            write_text_atomic(summaries["cs"], diff_file)
        if summaries["en"]:
            write_text_atomic(summaries["en"], diff_file_en)
        return diff_key, summaries["cs"], summaries["en"]

    for pairs_done, (diff_key, cs, en) in enumerate(llm_map(_one, pairs), 1):
        if cs:
            result[diff_key] = cs
        if en:
            result_en[diff_key] = en
        if progress_callback:
            progress_callback(pairs_done, total_pairs)

    logger.info(
        "[tisk pipeline] Version diffs for period {}: {} comparisons",
        period,
        len(result),
    )
    return result, result_en


def _collect_version_texts(text_dir: Path, ct: int) -> list[tuple[int, Path]]:
    """Find all text versions for a tisk, sorted by CT1 number."""
    versions: list[tuple[int, Path]] = []
    base_txt = text_dir / f"{ct}.txt"
    if base_txt.exists():
        versions.append((0, base_txt))
    for txt_path in sorted(text_dir.glob(f"{ct}_*.txt")):
        parts = txt_path.stem.split("_")
        if len(parts) == 2:
            try:
                ct1 = int(parts[1])
                versions.append((ct1, txt_path))
            except ValueError:
                continue
    versions.sort(key=lambda x: x[0])
    return versions


def _compare_version_pair_bilingual(
    llm: LLMClient,
    path_old: Path,
    path_new: Path,
    ct1_old: int,
    ct1_new: int,
    period: int,
    ct: int,
) -> dict[str, str]:
    """Compare two consecutive version texts using LLM, bilingual output."""
    text_old = path_old.read_text(encoding="utf-8")
    text_new = path_new.read_text(encoding="utf-8")

    logger.info(
        "[tisk pipeline] Comparing versions CT1={} vs CT1={} for tisk {}/{} (bilingual)",
        ct1_old,
        ct1_new,
        period,
        ct,
    )
    return llm.compare_versions_bilingual(
        text_old,
        text_new,
        ct1_old,
        ct1_new,
    )
