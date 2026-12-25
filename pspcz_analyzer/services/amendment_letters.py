"""Amendment letters: the counting unit for amendments (#93, #103).

One row per letter of the consolidated amendment document, with its fate and
the side that submitted it. Legislative-technical fixes are not letters, a
re-vote replaces the original result instead of adding a letter, variants of one
letter ("A1, varianta I") count as accepted when one of them passed, and grouped
votes ("E1 a F2") give one letter each. Votes without a letter are counted
separately as votes we could not assign.
"""

import re

from pspcz_analyzer.models.amendment_models import AmendmentVote, BillAmendmentData
from pspcz_analyzer.services.affiliation import amendment_driver
from pspcz_analyzer.utils.text import strip_diacritics

COMMITTEE = "committee"
SIDES = ("opposition", "government", "mixed", COMMITTEE, "unknown")
# "pending" = the bill's 3rd reading has not been voted yet (BillAmendmentData.is_pending)
FATES = ("accepted", "rejected", "not_voted", "withdrawn", "pending", "unknown")


# The letter's header names all co-submitters
_SUBMITTER_HEADER_CHARS = 600


def surname_stem(name: str) -> str:
    """Start of the surname that survives declension: "Kateřiny Stojanové" -> "Stojan".

    Without diacritics: "Staňka" is "Staněk".
    """
    surname = strip_diacritics(name.split()[-1])
    return surname[: max(4, len(surname) - 3)]


def names_submitter(name: str, amend: AmendmentVote) -> bool:
    """Whether a name said in the steno is among the submitters in a letter's header."""
    stem = surname_stem(name)
    # not the rapporteur, who signs the document after its last letter
    header, *_ = amend.amendment_text[:_SUBMITTER_HEADER_CHARS].partition("V Praze")
    header = strip_diacritics(header)
    # "Pávka" is "Pávek"
    return bool(re.search(rf"\b{re.escape(stem[:-1])}e?{re.escape(stem[-1])}", header))


def is_committee_name(name: str) -> bool:
    """Whether a submitter is a committee ("Hospodářský výbor"), not Marek Výborný."""
    return bool(re.search(r"\bvýbor\b", name, re.IGNORECASE))


def _is_committee(amend: AmendmentVote) -> bool:
    """True when the amendment was submitted by a committee, not by MPs."""
    names = amend.pdf_submitter_names or amend.submitter_names
    return any(is_committee_name(n) for n in names)


def _fate(amend: AmendmentVote, bill_voted: bool, all_assigned: bool, pending: bool = False) -> str:
    """Fate of one amendment entry.

    Args:
        amend: The amendment entry.
        bill_voted: True when the final vote of the 3rd reading was found, or the reading
            ended before any vote on an amendment.
        all_assigned: True when every 3rd-reading vote is tied to a letter, so
            a letter without a vote really was not voted on.
        pending: True when the bill's 3rd reading has not been voted yet.

    Returns:
        One of FATES.
    """
    if amend.is_withdrawn:
        return "withdrawn"
    if amend.is_unvotable:
        return "not_voted"
    if pending:
        return "pending"
    if not amend.vote_number:
        return "not_voted" if bill_voted and all_assigned else "unknown"
    match amend.result:
        case "accepted" | "rejected":
            return amend.result
        case _:
            return "unknown"


def _certainty(amend: AmendmentVote, fate: str) -> str:
    """How sure the fate is (#100): certain, uncertain (vote matched by submitter) or undetermined."""
    if fate == "unknown":
        return "undetermined"
    if amend.vote_number and amend.match_source in ("committee_name", "submitter_name"):
        return "uncertain"
    return "certain"


def _side(amend: AmendmentVote, coalition: frozenset[str]) -> str:
    """Who submitted the amendment: one of SIDES."""
    if _is_committee(amend):
        return COMMITTEE
    return amendment_driver(amend.submitter_parties, coalition)


def _letter_keys(amend: AmendmentVote) -> list[str]:
    """All letters an entry stands for (its own plus the grouped ones)."""
    keys = [amend.letter, *amend.grouped_with]
    return [k.strip().upper() for k in keys if k.strip()]


def _revoted_keys(amend: AmendmentVote, letters: dict[str, dict]) -> list[str]:
    """Letters a letter-less re-vote repeats, found via the challenged vote number."""
    return [
        k
        for k, row in letters.items()
        if amend.original_vote_number and row["amend"].vote_number == amend.original_vote_number
    ]


def bill_letters(bill: BillAmendmentData, coalition: frozenset[str]) -> list[dict]:
    """Letters of one bill with fate and side, in document order.

    Args:
        bill: Amendment data of one bill.
        coalition: Government clubs at the bill's 3rd reading.

    Returns:
        One dict per letter with keys letter, amend, fate, side, voted_with.
    """
    bill_voted = bill.final_vote is not None or _only_procedure(bill)
    open_votes = [_named_in_document(v, bill) for v in _unassigned(bill)]
    letters: dict[str, dict] = {}
    for amend in bill.amendments:
        keys = _letter_keys(amend)
        if amend.is_revote and not keys:
            keys = _revoted_keys(amend, letters)
        if amend.is_leg_tech or amend.is_procedure or amend.is_final_vote or not keys:
            continue
        for key in keys:
            all_assigned = not any(_can_concern(names, amend) for names in open_votes)
            fate = _fate(amend, bill_voted, all_assigned, bill.is_pending)
            # "A1, varianta I" and "A1, varianta II" are two votes on A1: one passed is enough
            if (
                key in letters
                and (letters[key]["amend"].vote_number or not amend.vote_number)
                and not amend.is_revote
                and not (fate == "accepted" and letters[key]["fate"] == "rejected")
            ):
                continue
            letters[key] = {
                "letter": key,
                "amend": amend,
                "fate": fate,
                "certainty": _certainty(amend, fate),
                "side": _side(amend, coalition),
                "voted_with": [k for k in keys if k != key],
            }
    return list(letters.values())


def _only_procedure(bill: BillAmendmentData) -> bool:
    """Whether the reading ended before any vote on an amendment (8/359 back to the 2nd reading)."""
    votes = [a for a in bill.amendments if a.vote_number]
    return bool(votes) and all(a.is_procedure or a.is_leg_tech for a in votes)


def _unassigned(bill: BillAmendmentData) -> list[AmendmentVote]:
    """Votes of the 3rd reading we could not tie to any letter."""
    return [
        a
        for a in bill.amendments
        if a.vote_number
        and not _letter_keys(a)
        and not (a.is_leg_tech or a.is_procedure or a.is_revote)
    ]


def unassigned_votes(bill: BillAmendmentData) -> int:
    """Number of votes of the 3rd reading we could not tie to any letter."""
    return len(_unassigned(bill))


def in_doubt(amend: AmendmentVote, bill: BillAmendmentData) -> bool:
    """Whether a vote of the 3rd reading we could not tie to any letter can be on this one."""
    return any(_can_concern(_named_in_document(v, bill), amend) for v in _unassigned(bill))


def _named_in_document(vote: AmendmentVote, bill: BillAmendmentData) -> list[str]:
    """MPs a vote without a letter names; empty unless all of them submitted some letter."""
    names = [n for n in vote.submitter_names if not is_committee_name(n)]
    in_document = all(any(names_submitter(n, a) for a in bill.amendments) for n in names)
    return names if in_document else []


def _can_concern(names: list[str], amend: AmendmentVote) -> bool:
    """Whether a vote without a letter can be the vote on this letter.

    "Návrh pana poslance Onderky" is on one of Onderka's letters; the others are not in doubt.

    Args:
        names: ``_named_in_document`` of the vote; without names it can be any letter.
        amend: The letter.
    """
    return not names or any(names_submitter(n, amend) for n in names)


def tally(letters: list[dict]) -> dict:
    """Submitted / accepted counts per side, plus fate counts.

    Fate counts always add up to the total.

    Args:
        letters: Output of bill_letters (one or many bills concatenated).

    Returns:
        Dict with total, accepted, by_side {side: {submitted, accepted}}, by_fate.
    """
    by_side = {s: {"submitted": 0, "accepted": 0} for s in SIDES}
    by_fate = dict.fromkeys(FATES, 0)
    for row in letters:
        by_side[row["side"]]["submitted"] += 1
        by_side[row["side"]]["accepted"] += row["fate"] == "accepted"
        by_fate[row["fate"]] += 1
    return {
        "total": len(letters),
        "accepted": by_fate["accepted"],
        "by_side": by_side,
        "by_fate": by_fate,
    }
