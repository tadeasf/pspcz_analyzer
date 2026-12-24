"""Amendment PDF download, parsing, and merge with steno data.

Functions for downloading amendment PDFs, parsing their structure,
and merging PDF-parsed amendments with steno-parsed vote data.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from string import ascii_letters

from loguru import logger

from pspcz_analyzer.models.amendment_models import AmendmentVote, BillAmendmentData
from pspcz_analyzer.models.tisk_models import PeriodData
from pspcz_analyzer.services.amendment_letters import (
    in_doubt,
    is_committee_name,
    names_submitter,
    surname_stem,
)
from pspcz_analyzer.services.amendments.pdf_parser import PdfAmendment, parse_amendment_pdf
from pspcz_analyzer.services.tisk.io import (
    download_subtisk_pdf,
    extract_text_from_pdf,
    scrape_all_subtisk_documents,
)
from pspcz_analyzer.services.tisk.io.history_scraper import TiskHistory


def _download_amendment_pdf(
    period: int,
    ct: int,
    amendment_ct1: int | None,
    amendment_idd: int | None,
    cache_dir: Path,
) -> str:
    """Download amendment sub-tisk PDF and extract text.

    Uses the known CT1/idd from history scraping if available,
    otherwise falls back to iterating sub-tisk versions.

    Args:
        period: Electoral period number.
        ct: Tisk number.
        amendment_ct1: Known amendment sub-tisk CT1 (from history).
        amendment_idd: Known idd for direct download (from history).
        cache_dir: Base cache directory.

    Returns:
        Extracted PDF text, or empty string on failure.
    """
    # Fast path: download directly using known CT1/idd
    if amendment_ct1 is not None and amendment_idd is not None:
        pdf_path = download_subtisk_pdf(period, ct, amendment_ct1, amendment_idd, cache_dir)
        if pdf_path is not None:
            text = extract_text_from_pdf(pdf_path)
            if text.strip():
                return text

    # Fallback: iterate sub-tisk versions
    try:
        versions = scrape_all_subtisk_documents(period, ct)
    except Exception:
        logger.warning("[amendment pipeline] Failed to scrape sub-tisk versions for ct={}", ct)
        return ""

    # Filter for amendment sub-versions (CT1 >= 2) with downloadable PDFs
    amendment_versions = [v for v in versions if v.ct1 >= 2 and v.idd is not None]
    if not amendment_versions:
        return ""

    texts: list[str] = []
    for ver in amendment_versions:
        pdf_path = download_subtisk_pdf(period, ct, ver.ct1, ver.idd, cache_dir)  # type: ignore[arg-type]
        if pdf_path is None:
            continue
        text = extract_text_from_pdf(pdf_path)
        if text.strip():
            texts.append(text)

    return "\n\n---\n\n".join(texts)


def _pdf_download_and_parse(
    bills: list[BillAmendmentData],
    period: int,
    cache_dir: Path,
    period_data: PeriodData,
    cancel_check: Callable[[], None] | None = None,
) -> tuple[dict[int, list[PdfAmendment]], dict[int, str]]:
    """Download amendment PDFs and parse their structure.

    Groups bills by CT to avoid duplicate downloads. Populates
    bill.amendment_tisk_ct1 and bill.amendment_tisk_idd.

    Args:
        bills: List of bill amendment data.
        period: Electoral period number.
        cache_dir: Base cache directory.
        period_data: Period data with tisk_lookup for history access.
        cancel_check: Optional cancellation hook raised between downloads.

    Returns:
        Tuple of (ct -> list[PdfAmendment], ct -> raw PDF text).
    """
    pdf_data: dict[int, list[PdfAmendment]] = {}
    ct_texts: dict[int, str] = {}

    # Build ct -> TiskHistory lookup from period_data
    ct_history: dict[int, TiskHistory] = {}
    for tisk in period_data.tisk_lookup.values():
        if tisk.history is not None:
            ct_history[tisk.ct] = tisk.history

    # Collect unique CTs
    unique_cts = sorted({bill.ct for bill in bills})

    for ct in unique_cts:
        if cancel_check:
            cancel_check()
        history = ct_history.get(ct)
        amendment_ct1 = history.amendment_tisk_ct1 if history else None
        amendment_idd = history.amendment_tisk_idd if history else None

        text = _download_amendment_pdf(period, ct, amendment_ct1, amendment_idd, cache_dir)
        ct_texts[ct] = text

        if text:
            parsed = parse_amendment_pdf(text)
            pdf_data[ct] = parsed
        else:
            pdf_data[ct] = []

    # Populate bill-level metadata fields (not the large PDF text)
    for bill in bills:
        history = ct_history.get(bill.ct)
        if history:
            bill.amendment_tisk_ct1 = history.amendment_tisk_ct1
            bill.amendment_tisk_idd = history.amendment_tisk_idd

    extracted = sum(1 for t in ct_texts.values() if t)
    parsed_count = sum(1 for p in pdf_data.values() if p)
    logger.info(
        "[amendment pipeline] PDFs: {}/{} CTs have text, {}/{} parsed into amendments",
        extracted,
        len(unique_cts),
        parsed_count,
        len(unique_cts),
    )

    return pdf_data, ct_texts


def _pop_numeric_variants(
    steno_by_letter: dict[str, list[AmendmentVote]],
    pdf_letter: str,
    labels: list[str],
) -> list[AmendmentVote]:
    """Pop ALL steno amendments matching numeric variants of a PDF letter.

    E.g., PDF letter "A" matches steno "A1", "A2", "A3" – every entry under
    those keys is returned (a key can hold several entries, e.g. revotes).

    Args:
        steno_by_letter: Mutable dict of steno amendment lists keyed by letter.
        pdf_letter: PDF amendment letter (e.g. "A").
        labels: The letter's parts in the document, some are lettered ("AA", "AB").

    Returns:
        List of matching steno AmendmentVote objects (may be empty).
    """
    matches: list[AmendmentVote] = []
    keys_to_pop = [
        key
        for key in sorted(steno_by_letter.keys())
        if key.startswith(pdf_letter)
        and (key[len(pdf_letter) :].replace(".", "").isdigit() or key in labels)
    ]
    for key in keys_to_pop:
        matches.extend(steno_by_letter.pop(key))
    return matches


def _pop_letter(
    steno_by_letter: dict[str, list[AmendmentVote]],
    letter_key: str,
) -> AmendmentVote | None:
    """Pop the first steno entry for a letter key, if any.

    Args:
        steno_by_letter: Mutable dict of steno amendment lists keyed by letter.
        letter_key: Uppercase, stripped letter key.

    Returns:
        The first AmendmentVote under the key, or None; empty keys are deleted.
    """
    entries = steno_by_letter.get(letter_key)
    if not entries:
        return None
    entry = entries.pop(0)
    if not entries:
        del steno_by_letter[letter_key]
    return entry


def _committee_stem(name: str) -> str:
    """Distinctive word of a committee name: "hospodářského výboru" -> "hospod"."""
    words = name.lower().split()
    if "pro" in words and words.index("pro") + 1 < len(words):
        return words[words.index("pro") + 1][:6]
    return next((w[:6] for w in words if not w.startswith("výbor")), "")


def _assign_committee_letters(
    steno_by_letter: dict[str, list[AmendmentVote]], pdf_amendments: list[PdfAmendment]
) -> None:
    """Give letter-less steno votes on "návrh hospodářského výboru" the committee's letter.

    Args:
        steno_by_letter: Mutable steno lookup by letter ("" holds letter-less entries).
        pdf_amendments: Letters of the consolidated amendment document.
    """
    loose = steno_by_letter.get("", [])
    committees = sum(any(map(is_committee_name, p.submitter_names)) for p in pdf_amendments)
    for pdf in pdf_amendments:
        key = pdf.letter.strip().upper()
        names = " ".join(pdf.submitter_names).lower()
        if key in steno_by_letter or not any(map(is_committee_name, pdf.submitter_names)):
            continue
        for s in loose:
            stems = [_committee_stem(n) for n in s.submitter_names if is_committee_name(n)]
            # "pozměňovací návrh výborový" when only one committee has a letter
            said = any(st and st in names or st == "výboro" and committees == 1 for st in stems)
            if s.vote_number and not s.is_procedure and said:
                s.letter = key
                s.match_source = "committee_name"
                loose.remove(s)
                steno_by_letter[key] = [s]
                break


def _missing_parts(pdf: PdfAmendment, named: list[AmendmentVote]) -> list[AmendmentVote]:
    """Numbered parts of a letter the steno never names, when it does name others.

    The steno votes on "I2", so "I" is split into numbered amendments and the document's
    I.1 is one too. A letter voted on as a whole ("B" with points B.1, B.2) has no parts.

    Args:
        pdf: Letter of the consolidated amendment document.
        named: Steno entries matched to that letter.

    Returns:
        One unvoted entry per missing part.
    """
    key = pdf.letter.strip().upper()
    have = {k.strip().upper() for a in named for k in [a.letter, *a.grouped_with]}
    if key in have:
        return []
    ours = [k for k in have if k.startswith(key)]
    parts = [s.label.replace(".", "") for s in pdf.sub_amendments]
    numbered = [k for labels in pdf.documents.values() for k in labels]
    # numbers given by number_by_order can differ from the ones the House uses
    by_order = set(pdf.labels[1:]) <= set(numbered)
    if not by_order or all(any(_overlap(k, n) for n in numbered) for k in ours):
        parts += [k for k in pdf.labels[1:] if not any(_overlap(k, p) for p in parts)]
    return [
        _pdf_entry(pdf, part)
        for part in dict.fromkeys(parts)
        if not any(_overlap(part.upper(), k) for k in have)
    ]


def _overlap(a: str, b: str) -> bool:
    """Whether two parts are the same or one holds the other ("D2" and "D2.1")."""
    return f"{a}.".startswith(f"{b}.") or f"{b}.".startswith(f"{a}.")


def _pdf_entry(pdf: PdfAmendment, letter: str) -> AmendmentVote:
    """An unvoted entry (``vote_number=0`` keeps it out of vote-ID resolution)."""
    return AmendmentVote(
        letter=letter,
        vote_number=0,
        result="",
        amendment_text=pdf.raw_text,
        submitter_names=list(pdf.submitter_names),
        pdf_submitter_names=list(pdf.submitter_names),
    )


def _assign_submitter_letters(merged: list[AmendmentVote]) -> None:
    """Give a letter-less steno vote the only open letter its named submitter has.

    "návrh pod označením 1 poslankyně Kateřiny Stojanové" (#134) can only be I1 when no
    other letter Stojanová submitted (also as a co-submitter) is without a vote.

    Args:
        merged: Entries of one bill, mutated in place.
    """
    votes = [
        a
        for a in merged
        if a.vote_number
        and a.submitter_names
        and not (a.letter or a.is_leg_tech or a.is_procedure or a.is_revote)
    ]
    for vote in votes:
        # "návrh Mašek, Kořanová" is Kořanová's F9 (8/756)
        opened = [
            a
            for a in merged
            if not (a.vote_number or a.is_withdrawn or a.is_unvotable)
            and any(names_submitter(n, a) for n in vote.submitter_names)
        ]
        stem = surname_stem(vote.submitter_names[0])
        same = [v for v in votes if surname_stem(v.submitter_names[0]) == stem]
        if len(opened) != 1 or len(same) != 1:
            continue
        _take_letter(vote, opened[0], merged)


def _correct_letters_by_submitter(merged: list[AmendmentVote], labels: set[str]) -> None:
    """Move a vote on a letter already voted on to the open letter of the MP it names.

    "návrh poslance Bendla označený jako B4" after the vote on Smetana's B4 is Bendl's E4
    (9/72); "pod písmenem E pana poslance Výborného" after Chvojka's E is his F (8/1116).

    Args:
        merged: Entries of one bill, mutated in place.
        labels: Letters of the amendment document and their numbered parts.
    """
    votes = [a for a in merged if a.vote_number and a.letter]
    seen: set[str] = set()
    for vote in sorted(votes, key=lambda a: a.vote_number):
        letter = vote.letter
        names = [n for n in vote.submitter_names if not is_committee_name(n)]
        if (
            names
            # "A1" said after the vote on the whole A, when the document has no A1 (it has A8 in
            # 8/992/459: "drobnosti vůči pozměňovacím návrhům pana kolegy Válka")
            and (letter in seen or letter[0] in seen and letter not in labels)
            and not (vote.grouped_with or any(names_submitter(n, vote) for n in names))
        ):
            opened = [
                a
                for a in merged
                if not (a.vote_number or a.is_withdrawn or a.is_unvotable)
                and any(names_submitter(n, a) for n in names)
            ]
            number = letter.lstrip(ascii_letters)
            same = [a for a in opened if number and a.letter.lstrip(ascii_letters) == number]
            if len(found := same or opened) == 1:
                _take_letter(vote, found[0], merged)
        seen.update([letter, vote.letter, *vote.grouped_with])


def _take_letter(vote: AmendmentVote, pdf: AmendmentVote, merged: list[AmendmentVote]) -> None:
    """Put a steno vote in the place of the document's unvoted letter."""
    vote.letter = pdf.letter
    vote.match_source = "submitter_name"
    vote.amendment_text = pdf.amendment_text
    vote.pdf_submitter_names = pdf.pdf_submitter_names
    vote.is_revote, vote.original_vote_number = False, None
    merged.remove(vote)
    merged[merged.index(pdf)] = vote


def join_readings(bills: list[BillAmendmentData]) -> None:
    """Drop the unvoted copies of letters when the 3rd reading of a bill spans sittings.

    Every entry of the bill got all letters of the document. A letter voted on in one
    sitting is not "not voted" in the other; one voted in neither stays once, in the entry
    with an unassigned vote that can be on it (its fate is unknown), else in the one with the
    final vote.

    Args:
        bills: List of bill amendment data (mutated in-place).
    """
    by_ct: dict[int, list[BillAmendmentData]] = {}
    for bill in bills:
        by_ct.setdefault(bill.ct, []).append(bill)
    for entries in by_ct.values():
        if len(entries) < 2:
            continue
        keep = max(entries, key=lambda b: b.final_vote is not None)
        decided = {
            k.strip().upper()
            for b in entries
            for a in b.amendments
            if a.vote_number or a.is_withdrawn or a.is_unvotable
            for k in [a.letter, *a.grouped_with]
            if k
        }
        # the numbered parts of a letter are known only where some of them were voted on
        undecided: dict[str, AmendmentVote] = {}
        for bill in (keep, *entries):
            for a in bill.amendments:
                key = a.letter.strip().upper()
                if not (a.vote_number or a.is_withdrawn or a.is_unvotable):
                    if not _is_decided(key, decided | undecided.keys()):
                        undecided[key] = a
        entry_of = {
            k: next((b for b in (keep, *entries) if in_doubt(a, b)), keep)
            for k, a in undecided.items()
        }
        for bill in entries:
            bill.amendments = [
                a for a in bill.amendments if a.vote_number or a.is_withdrawn or a.is_unvotable
            ] + [a for k, a in undecided.items() if entry_of[k] is bill]


def _is_decided(letter: str, decided: set[str]) -> bool:
    """Whether a letter or one of its parts ("A1", "AB"; "AA" can be the 27th letter) is decided."""
    return any(
        k == letter
        or k.startswith(letter)
        and (k[len(letter)].isdigit() or len(k) == 2 and k[1] != letter)
        for k in decided
    )


def _merge_pdf_and_steno(
    bills: list[BillAmendmentData],
    pdf_data: dict[int, list[PdfAmendment]],
) -> None:
    """Merge PDF-parsed amendment structure with steno-parsed vote data.

    For each bill:
    - PDF amendments with matching steno data: copy vote info from steno,
      text/name from PDF
    - PDF-only amendments (no matching steno): create unvoted AmendmentVote
    - Steno-only leftovers (oral amendments): keep as-is

    Args:
        bills: List of bill amendment data (mutated in-place).
        pdf_data: Mapping of ct -> list[PdfAmendment].
    """
    total_pdf_matched = 0
    total_pdf_only = 0
    total_steno_only = 0

    for bill in bills:
        pdf_amendments = pdf_data.get(bill.ct, [])
        if not pdf_amendments:
            continue

        # Only surface PDF-only amendments when steno linked at least one vote for
        # this bill – otherwise a wholesale steno failure would dump the entire PDF
        # as unvoted rows.
        has_steno_votes = any(a.vote_number for a in bill.amendments)

        if not has_steno_votes:
            # PDF amendments exist but steno parsing found no recorded votes –
            # don't dump them as rows, but remember the count for the UI.
            bill.unlinked_amendment_count = len(pdf_amendments)

        # Build steno lookup by letter (uppercase, stripped). A letter key can
        # hold several entries – letter-less entries ("") and same-letter
        # revotes – so keep them all in a list; a match consumes the first.
        steno_by_letter: dict[str, list[AmendmentVote]] = {}
        for amend in bill.amendments:
            key = amend.letter.strip().upper()
            steno_by_letter.setdefault(key, []).append(amend)
        _assign_committee_letters(steno_by_letter, pdf_amendments)

        merged: list[AmendmentVote] = []

        for pdf_amend in pdf_amendments:
            pdf_key = pdf_amend.letter.strip().upper()

            # Try exact match first: every vote on the letter, a repeated one and variants too
            steno_matches = steno_by_letter.pop(pdf_key, [])

            # Try numeric variants: "A" matches steno "A1", "A2", "A3"
            if not steno_matches:
                steno_matches = _pop_numeric_variants(steno_by_letter, pdf_key, pdf_amend.labels)

                # "F3, B3 a C3 jsou nehlasovatelné", but C is one document without parts (8/910)
                one_text = pdf_amend.labels == [pdf_key] and len(pdf_amend.documents) == 1
                if one_text and [a.is_unvotable for a in steno_matches] == [True]:
                    steno_matches[0].letter = pdf_key

            # Also check grouped_with: pull grouped letters into the en-bloc
            # match so they are merged with the PDF text – previously they
            # were popped and silently discarded.
            for s in list(steno_matches):
                for grouped_letter in s.grouped_with:
                    gl = grouped_letter.strip().upper()
                    # Extract base letter (e.g. "F2" -> "F")
                    base = gl.rstrip("0123456789.")
                    grouped_entry = _pop_letter(steno_by_letter, base) if base else None
                    if grouped_entry is not None and grouped_entry not in steno_matches:
                        steno_matches.append(grouped_entry)

            if steno_matches:
                missing = _missing_parts(pdf_amend, steno_matches)
                total_pdf_only += len(missing)
                # Enrich all matching steno entries with PDF data.
                # All matches get raw_text – steno "E1" means the entire
                # letter E section, typically voted en bloc.
                for steno_item in steno_matches:
                    steno_item.amendment_text = pdf_amend.raw_text
                    steno_item.pdf_submitter_names = list(pdf_amend.submitter_names)
                    if not steno_item.submitter_names and pdf_amend.submitter_names:
                        steno_item.submitter_names = list(pdf_amend.submitter_names)
                    total_pdf_matched += 1
                merged += sorted(steno_matches + missing, key=lambda a: a.letter)
            elif has_steno_votes:
                # PDF-only: a submitted amendment we couldn't tie to a recorded
                # vote. Surface it as an unvoted entry (vote_number=0 keeps it out
                # of vote-ID resolution) so the bill shows its full amendment list.
                merged.append(_pdf_entry(pdf_amend, pdf_key))
                total_pdf_only += 1
            else:
                # No steno votes at all for this bill → don't dump the PDF.
                total_pdf_only += 1

        # Append steno-only leftovers (oral amendments not in PDF), including
        # letter-less entries and unconsumed duplicate letters.
        for entries in steno_by_letter.values():
            for steno_leftover in entries:
                merged.append(steno_leftover)
                total_steno_only += 1

        _correct_letters_by_submitter(merged, {k for p in pdf_amendments for k in p.labels})
        _assign_submitter_letters(merged)
        bill.amendments = merged

    logger.info(
        "[amendment pipeline] Merge: {} PDF+steno matched, {} PDF-only, {} steno-only",
        total_pdf_matched,
        total_pdf_only,
        total_steno_only,
    )
