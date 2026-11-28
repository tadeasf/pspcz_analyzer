"""What the cache already holds per period: texts, AI outputs, steno, amendments.

Counted from cache files only (no period load, no LLM), for the admin
coverage table and for the period queue to skip finished periods. ``missing``
counts only work a pipeline run can do. What the current parsers cannot do
(PDFs without a text layer, steno of an older format) is not missing: it gets
a note that the period needs a special parser handler.
"""

import os
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path

import polars as pl
from loguru import logger

from pspcz_analyzer.config import (
    PARQUET_DIR,
    PERIOD_ORGAN_IDS,
    TISKY_META_DIR,
    TISKY_PDF_DIR,
    TISKY_TEXT_DIR,
    TISKY_VERSION_DIFFS_DIR,
    VERSION_DIFF_MAX_PAIRS,
)
from pspcz_analyzer.services import llm_issues
from pspcz_analyzer.services.amendments.cache_manager import load_amendments
from pspcz_analyzer.services.speeches import VOTE_STENO_DIR
from pspcz_analyzer.services.tisk.brief import BRIEF_DRUHY, load_briefs
from pspcz_analyzer.services.vote_steno import CHECKS_DIR, load_vote_steno

MIN_TEXT_BYTES = 200  # less extracted text than this = a scan without a text layer


@dataclass
class Metric:
    """One counted output: ``done`` of ``total`` (``total - done`` is missing)."""

    key: str
    label: str
    done: int
    total: int
    detail: str = ""

    @property
    def missing(self) -> int:
        """Items a pipeline run still has to do."""
        return max(0, self.total - self.done)

    @property
    def percent(self) -> int | None:
        """Share done, None when there is nothing to do."""
        return round(100 * self.done / self.total) if self.total else None


@dataclass
class PeriodCoverage:
    """Coverage of one period.

    Attributes:
        period: Electoral period.
        tisky: Tisk numbers psp.cz lists for the period.
        processed: Whether a pipeline has run for it (texts exist).
        metrics: Counted outputs, in pipeline order.
        handler_notes: Parts the current parsers cannot handle.
        llm_issues: Open LLM issues of the period (services/llm_issues).
    """

    period: int
    tisky: int
    processed: bool
    metrics: list[Metric] = field(default_factory=list)
    handler_notes: list[str] = field(default_factory=list)
    llm_issues: list[dict] = field(default_factory=list)

    @property
    def missing(self) -> int:
        """All work still missing."""
        return sum(m.missing for m in self.metrics)

    @property
    def complete(self) -> bool:
        """Processed and nothing missing (the queue skips it)."""
        return self.processed and self.missing == 0


def _period_tisky(cache_dir: Path, period: int) -> pl.DataFrame:
    """``ct, id_druh`` of the period's tisky (empty before the first download)."""
    path = cache_dir / PARQUET_DIR / "tisky_v2.parquet"
    if not path.exists():
        return pl.DataFrame({"ct": [], "id_druh": []})
    return (
        pl.read_parquet(path, columns=["ct", "id_druh", "id_obdobi"])
        .filter(pl.col("id_obdobi") == PERIOD_ORGAN_IDS[period], pl.col("ct").is_not_null())
        .select("ct", "id_druh")
        .unique("ct")
    )


def _texts(cache_dir: Path, period: int, cts: set[int]) -> tuple[set[int], set[int]]:
    """``(tisky with text, tisky whose PDF has no text layer)``."""
    pdf_dir = cache_dir / TISKY_PDF_DIR / str(period)
    text_dir = cache_dir / TISKY_TEXT_DIR / str(period)
    with_pdf = {ct for ct in cts if (pdf_dir / f"{ct}.pdf").exists()}
    with_text = {
        ct
        for ct in cts
        if (text_dir / f"{ct}.txt").exists()
        and (text_dir / f"{ct}.txt").stat().st_size >= MIN_TEXT_BYTES
    }
    return with_text, with_pdf - with_text


def _classified(cache_dir: Path, period: int, cts: set[int]) -> int:
    """Tisky among ``cts`` with topics and a summary."""
    path = cache_dir / TISKY_META_DIR / str(period) / "topic_classifications.parquet"
    if not path.exists():
        return 0
    df = pl.read_parquet(path)
    if "summary" not in df.columns:
        return 0
    done = df.filter(pl.col("summary").fill_null("") != "").get_column("ct").to_list()
    return len(cts & {int(ct) for ct in done})


def _diff_pairs(cache_dir: Path, period: int, cts: set[int]) -> tuple[int, int]:
    """``(compared version pairs, pairs to compare)``, as version_service picks them."""
    text_dir = cache_dir / TISKY_TEXT_DIR / str(period)
    diff_dir = cache_dir / TISKY_META_DIR / str(period) / TISKY_VERSION_DIFFS_DIR
    # one directory listing instead of a glob per tisk (quadratic on big periods)
    by_ct: dict[int, list[int]] = defaultdict(list)
    for name in os.listdir(text_dir) if text_dir.is_dir() else []:
        ct_s, sep, rest = name.removesuffix(".txt").partition("_")
        if sep and name.endswith(".txt") and ct_s.isdigit() and rest.isdigit():
            by_ct[int(ct_s)].append(int(rest))
    diffs = set(os.listdir(diff_dir)) if diff_dir.is_dir() else set()
    done = total = 0
    for ct in cts:
        versions = sorted(by_ct.get(ct, []))
        if not versions:
            continue
        chain = [0, *versions]
        if VERSION_DIFF_MAX_PAIRS > 0:
            chain = chain[-(VERSION_DIFF_MAX_PAIRS + 1) :]
        for new in chain[1:]:
            total += 1
            done += f"{ct}_{new}.txt" in diffs
    return done, total


def _vote_steno(cache_dir: Path, period: int) -> tuple[int, int, bool]:
    """``(votes with a record, votes, steno crawled)``."""
    votes_path = cache_dir / PARQUET_DIR / f"hl_hlasovani_{period}.parquet"
    votes = (
        pl.scan_parquet(votes_path).select(pl.len()).collect().item() if votes_path.exists() else 0
    )
    crawled = (cache_dir / VOTE_STENO_DIR / str(period) / CHECKS_DIR).exists()
    return len(load_vote_steno(cache_dir, period)), votes, crawled


def _amendments(cache_dir: Path, period: int) -> tuple[int, int, int, bool]:
    """``(letters with summary, letters with own text, bills, parsed)``."""
    if not (cache_dir / "amendments" / str(period) / "amendments.parquet").exists():
        return 0, 0, 0, False
    bills = load_amendments(cache_dir, period).values()
    letters = [
        a
        for b in bills
        for a in b.amendments
        if a.letter and a.amendment_text and not a.is_final_vote and not a.is_withdrawn
    ]
    return sum(1 for a in letters if a.summary), len(letters), len(bills), True


def _metrics(cache_dir: Path, period: int, tisky: pl.DataFrame, cov: PeriodCoverage) -> None:
    """Count every output of the period into ``cov``."""
    cts = {int(ct) for ct in tisky.get_column("ct").to_list()}
    bills = {int(r[0]) for r in tisky.iter_rows() if r[1] in BRIEF_DRUHY}
    with_text, scans = _texts(cache_dir, period, cts)
    if scans:
        cov.handler_notes.append(
            f"{len(scans)} PDFs have no text layer (scans): needs an OCR handler"
        )
    briefs = load_briefs(cache_dir, period)
    warned = sum(1 for ct, b in briefs.items() if ct in bills and b.get("status") == "warning")
    brief_done = len(bills & with_text & set(briefs))
    diffs_done, diffs_total = _diff_pairs(cache_dir, period, with_text)
    steno_done, votes, crawled = _vote_steno(cache_dir, period)
    if crawled and votes and not steno_done:
        cov.handler_notes.append(
            "Steno crawled but no vote matched: needs a handler for this steno format"
        )
        votes = 0  # not missing: the parser cannot do it yet
    letters_done, letters, n_bills, parsed = _amendments(cache_dir, period)
    if parsed and not n_bills:
        cov.handler_notes.append(
            "No third reading found in the steno: needs a handler for this steno format"
        )
    cov.metrics = [
        Metric("texts", "Texts from PDF", len(with_text), len(with_text), f"{len(cts)} tisky"),
        Metric(
            "classify",
            "Topics + summary",
            _classified(cache_dir, period, with_text),
            len(with_text),
        ),
        Metric(
            "briefs",
            "AI briefs (bills)",
            brief_done,
            len(bills & with_text),
            f"{warned} with warning" if warned else "",
        ),
        Metric("diffs", "Version diffs", diffs_done, diffs_total),
        Metric("vote_steno", "Vote questions (steno)", steno_done, votes),
        Metric(
            "amendments", "Amendment letter summaries", letters_done, letters, f"{n_bills} laws"
        ),
    ]


def period_coverage(cache_dir: Path, period: int) -> PeriodCoverage:
    """Coverage of one period from the cache files.

    Args:
        cache_dir: Base cache directory.
        period: Electoral period.

    Returns:
        The counted coverage; a period without a download is empty and not processed.
    """
    tisky = _period_tisky(cache_dir, period)
    processed = (cache_dir / TISKY_TEXT_DIR / str(period)).exists()
    cov = PeriodCoverage(period=period, tisky=tisky.height, processed=processed)
    cov.llm_issues = [i for i in llm_issues.load(cache_dir).values() if i["period"] == period]
    if not processed:
        return cov
    try:
        _metrics(cache_dir, period, tisky, cov)
    except (OSError, ValueError, pl.exceptions.PolarsError):
        logger.opt(exception=True).warning("[coverage] Cannot count period {}", period)
        cov.handler_notes.append("Coverage could not be counted (see logs)")
    return cov


def all_coverage(cache_dir: Path) -> list[PeriodCoverage]:
    """Coverage of every period, newest first."""
    return [period_coverage(cache_dir, p) for p in sorted(PERIOD_ORGAN_IDS, reverse=True)]
