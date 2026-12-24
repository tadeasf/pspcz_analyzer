"""Amendment candidate identification.

Functions for ensuring tisk history data exists and identifying
third-reading agenda items that likely had amendment votes.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date, datetime
from pathlib import Path

import polars as pl
from loguru import logger

from pspcz_analyzer.config import (
    TERMINAL_TISK_STATUSES,
    TISKY_HISTORIE_DIR,
    TISKY_META_DIR,
)
from pspcz_analyzer.models.amendment_models import BillAmendmentData
from pspcz_analyzer.models.enums import VoteOutcome
from pspcz_analyzer.models.tisk_models import PeriodData, TiskInfo
from pspcz_analyzer.services.tisk.cache_manager import TiskCacheManager
from pspcz_analyzer.services.tisk.io import HISTORY_PARSER_VERSION
from pspcz_analyzer.services.tisk.metadata_scraper import scrape_histories_sync


def _ensure_tisk_histories(
    period: int,
    period_data: PeriodData,
    cache_dir: Path,
    refresh_active: bool = False,
    cancel_check: Callable[[], None] | None = None,
) -> None:
    """Ensure tisk history data exists and is loaded into memory.

    The amendment candidate identification requires tisk.history.stages
    to detect third-reading bills. If the tisk pipeline hasn't scraped
    histories yet, do it now as a prerequisite. Always loads the cached
    histories into in-memory TiskInfo objects.

    Args:
        period: Electoral period number.
        period_data: Loaded period data with tisk_lookup.
        cache_dir: Base cache directory.
        refresh_active: When True, re-scrape histories of active (non-terminal)
            bills so newly third-read bills enter the candidate set during the
            daily refresh.
        cancel_check: Optional cancellation hook raised between tisky.
    """
    hist_dir = cache_dir / TISKY_META_DIR / str(period) / TISKY_HISTORIE_DIR
    needs_scrape = not hist_dir.exists() or not any(hist_dir.glob("*.json"))

    if needs_scrape:
        ct_numbers = sorted({t.ct for t in period_data.tisk_lookup.values() if t.ct})
        if not ct_numbers:
            return

        logger.info(
            "[amendment pipeline] No tisk history data found for period {}, "
            "scraping {} tisk histories as prerequisite...",
            period,
            len(ct_numbers),
        )
        scrape_histories_sync(period, ct_numbers, cache_dir, cancel_check=cancel_check)

    # Always load histories into in-memory TiskInfo objects
    cache_mgr = TiskCacheManager(cache_dir)
    cache_mgr.invalidate(period)
    history_map = cache_mgr.load_history_cache(period)

    # Re-scrape histories that are stale (missing amendment sub-tisk data or
    # parsed by an older parser) or,
    # during a daily refresh, still active (so new third readings are detected).
    stale_cts = [
        ct
        for ct, h in history_map.items()
        if (h.amendment_tisk_idd is None and h.stages)
        or h.parser_version < HISTORY_PARSER_VERSION
        or (refresh_active and h.current_status not in TERMINAL_TISK_STATUSES)
    ]
    if stale_cts:
        logger.info(
            "[amendment pipeline] Re-scraping {} tisk histories for period {} "
            "(stale or active refresh)",
            len(stale_cts),
            period,
        )
        refreshed = scrape_histories_sync(period, stale_cts, cache_dir, force_active=refresh_active)
        history_map.update(refreshed)

    loaded = 0
    for tisk in period_data.tisk_lookup.values():
        hist = history_map.get(tisk.ct)
        if hist is not None:
            tisk.history = hist
            loaded += 1

    logger.info(
        "[amendment pipeline] Tisk histories: {} loaded into memory for period {}",
        loaded,
        period,
    )


def _parse_day(text: str | None) -> date | None:
    """Parse "23. 9. 2026" (history) or "23.09.2026" (votes); None if unparseable."""
    try:
        return datetime.strptime((text or "").replace(" ", ""), "%d.%m.%Y").date()
    except ValueError:
        return None


def _third_readings(tisk: TiskInfo) -> list[tuple[int | None, date | None]] | None:
    """(sitting number, date) of each of the tisk's 3rd readings; None if it had none."""
    if not (tisk.history and tisk.history.stages):
        return None
    readings = [
        (s.session_number, _parse_day(s.date))
        for s in tisk.history.stages
        if s.stage_type == "3_cteni"
    ]
    return readings or None


def _third_reading_match(
    readings: list[tuple[int | None, date | None]], schuze: int, vote_days: list[str]
) -> str | None:
    """How an agenda item matches a 3rd reading of its tisk (#93).

    Without this check, every agenda item of a bill that ever had a 3rd
    reading (e.g. its 1st reading) with more than one vote became a candidate.

    Returns:
        "day" when it had a vote on a 3rd-reading day, "undated" when a 3rd
        reading has neither sitting nor date (old behaviour), "sitting" when
        only the sitting number matches (psp.cz history dates can be wrong,
        e.g. tisk 56; but the 2nd and 3rd reading can share a sitting, so the
        caller uses it only if no agenda item of the tisk matched by day),
        None otherwise.
    """
    days = {_parse_day(d) for d in vote_days}
    if any(day is not None and day in days for _, day in readings):
        return "day"
    if any(session is None and day is None for session, day in readings):
        return "undated"
    if any(session == schuze for session, _ in readings):
        return "sitting"
    return None


def _identify_third_reading_bods(
    period_data: PeriodData,
) -> list[tuple[int, int, int, str]]:
    """Identify agenda items that likely had third-reading amendment votes.

    Looks for (schuze, bod) pairs where:
    - There's a tisk with legislative history showing 3. čtení
    - There are multiple votes on the same (schuze, bod)
    - At least one of them took place on a 3rd-reading day

    Args:
        period_data: Loaded period data with tisk_lookup.

    Returns:
        List of (schuze, bod, ct, tisk_nazev) tuples.
    """
    # Group votes by (schuze, bod) and find those with multiple votes
    void_ids = period_data.void_votes.get_column("id_hlasovani")
    votes = period_data.votes.filter(~pl.col("id_hlasovani").is_in(void_ids))

    vote_counts = (
        votes.group_by(["schuze", "bod"])
        .agg(
            pl.col("id_hlasovani").count().alias("n_votes"),
            pl.col("datum").cast(pl.Utf8).unique().alias("days"),
        )
        .filter(pl.col("n_votes") > 1)  # Multiple votes = likely amendments
    )

    matches: list[tuple[str, int, int, int, str]] = []
    for row in vote_counts.iter_rows(named=True):
        schuze = row["schuze"]
        bod = row["bod"]
        tisk = period_data.get_tisk(schuze, bod)
        if tisk is None:
            continue
        readings = _third_readings(tisk)
        kind = _third_reading_match(readings, schuze, row["days"]) if readings else None
        if kind is not None:
            matches.append((kind, schuze, bod, tisk.ct, tisk.nazev))

    # The history names the sitting the reading began in and the day it ended on. When they
    # are two sittings (8/138: 20th and 24th), both hold votes on the amendments.
    day_sittings: dict[int, set[int]] = {}
    for kind, schuze, _, ct, _ in matches:
        if kind == "day":
            day_sittings.setdefault(ct, set()).add(schuze)
    candidates = [
        (schuze, bod, ct, nazev)
        for kind, schuze, bod, ct, nazev in matches
        if kind != "sitting" or schuze not in day_sittings.get(ct, set())
    ]

    logger.info(
        "[amendment pipeline] Identified {} candidates from {} tisk entries for period {}",
        len(candidates),
        len(period_data.tisk_lookup),
        period_data.period,
    )
    return candidates


_OFFICIAL_RESULTS: dict[str | None, str] = {
    VoteOutcome.PASSED: "accepted",
    VoteOutcome.REJECTED: "rejected",
}


def _resolve_vote_ids(
    amendments: list[BillAmendmentData],
    period_data: PeriodData,
) -> None:
    """Resolve vote_number (cislo) to id_hlasovani and the official result.

    Mutates the AmendmentVote objects in-place. A match is only accepted when
    the official vote belongs to the same agenda item (bod) – guarding against
    steno spans overshooting into a neighbouring bod; votes with bod=0 are
    unassigned in psp.cz data and are accepted. Unresolved votes are recorded
    in the bill's parse_warnings so the gap is visible instead of silent.

    Args:
        amendments: List of bill amendment data with parsed votes.
        period_data: Period data containing the votes DataFrame.
    """
    has_bod_column = "bod" in period_data.votes.columns
    for bill in amendments:
        schuze_votes = period_data.votes.filter(pl.col("schuze") == bill.schuze)

        all_amends = list(bill.amendments)
        if bill.final_vote:
            all_amends.append(bill.final_vote)

        for amend in all_amends:
            if amend.vote_number == 0:
                continue
            match = schuze_votes.filter(pl.col("cislo") == amend.vote_number)
            if match.height == 0:
                continue
            row = match.row(0, named=True)
            official_bod = row.get("bod") if has_bod_column else None
            if official_bod not in (None, 0, bill.bod):
                bill.parse_warnings.append(
                    f"Vote {amend.vote_number} officially belongs to bod "
                    f"{official_bod}, not bod {bill.bod} – left unlinked"
                )
                logger.warning(
                    "Bill {}/{} (period {}): vote {} officially belongs to "
                    "bod {} (expected bod {}) – left unlinked",
                    bill.schuze,
                    bill.bod,
                    bill.period,
                    amend.vote_number,
                    official_bod,
                    bill.bod,
                )
                continue
            amend.id_hlasovani = row["id_hlasovani"]
            official = _OFFICIAL_RESULTS.get(row.get("vysledek"), amend.result)
            if amend.result in ("accepted", "rejected") and amend.result != official:
                bill.parse_warnings.append(
                    f"Vote {amend.vote_number}: steno read as {amend.result}, officially {official}"
                )
            amend.result = official

        unresolved = [a for a in all_amends if a.vote_number > 0 and a.id_hlasovani is None]
        if unresolved:
            vote_numbers = ", ".join(str(a.vote_number) for a in unresolved)
            bill.parse_warnings.append(
                f"{len(unresolved)} amendment vote(s) not resolved to vote IDs "
                f"(session {bill.schuze}, votes: {vote_numbers})"
            )
            logger.warning(
                "Bill {}/{} (period {}): {} amendment vote(s) could not be "
                "resolved to id_hlasovani (votes: {})",
                bill.schuze,
                bill.bod,
                bill.period,
                len(unresolved),
                vote_numbers,
            )
