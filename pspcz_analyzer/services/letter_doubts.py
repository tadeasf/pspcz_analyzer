"""Second opinion on amendment letters: the steno parser vs. the vote question.

The letter of a vote is read twice from the same steno: by the rules of
``amendments/steno_parser`` and by the language model that writes the vote question
(``vote_steno``). Where the two name different letters, the fate is shown as uncertain
and the vote is listed on /admin/quality. A question corrected by an admin counts as
the model's, so a correction that confirms the parser removes the doubt.
"""

from pspcz_analyzer.models.amendment_models import BillAmendmentData
from pspcz_analyzer.models.tisk_models import PeriodData
from pspcz_analyzer.services.amendment_letters import bill_letters
from pspcz_analyzer.services.amendments.steno_withdrawals import named_letters


def _same(a: str, b: str) -> bool:
    """Whether two readings can mean one vote: equal, or one is a part of the other ("A", "A2")."""
    short, long = sorted((a, b), key=len)
    return long == short or (long.startswith(short) and not long[len(short)].isalpha())


def _model_letters(bill: BillAmendmentData, data: PeriodData, known: set[str]) -> dict[int, set]:
    """Vote number -> letters of the bill that the vote's question names."""
    votes = [*bill.amendments, *([bill.final_vote] if bill.final_vote else [])]
    out: dict[int, set] = {}
    for vote in votes:
        rec = data.vote_steno.get(vote.id_hlasovani or 0) or {}
        question = rec.get("question") or ""
        # the order of voting lists letters without voting on them; the kind can miss it (8/160)
        procedural = rec.get("kind") == "procedural" or "procedur" in question.lower()
        if rec.get("status") == "ok" and not procedural:
            named = {k.upper() for k in named_letters(question)}
            out[vote.vote_number] = named & known
    return out


def checked_letters(bill: BillAmendmentData, data: PeriodData) -> list[dict]:
    """``bill_letters`` of one bill with the letters the two readings disagree on.

    A voted letter is in doubt when the question of its vote names only other letters of
    the bill, a letter "not voted on" when the question of some vote names it.

    Args:
        bill: Amendment data of one bill.
        data: The period, for the vote questions and the coalition.

    Returns:
        Rows of ``bill_letters`` plus ``doubt``: None, or a dict with ``vote`` (number),
        ``id_hlasovani`` and ``model`` (letters the model read); such rows are "uncertain".
    """
    rows = bill_letters(bill, data.coalition_for_bill(bill))
    model = _model_letters(bill, data, {r["letter"] for r in rows})
    ids = {a.vote_number: a.id_hlasovani for a in bill.amendments}
    for row in rows:
        row["doubt"] = None
        amend = row["amend"]
        if row["fate"] in ("accepted", "rejected"):
            read = model.get(amend.vote_number, set())
            mine = [row["letter"], *row["voted_with"]]
            vote = (
                amend.vote_number
                if read and not any(_same(a, b) for a in read for b in mine)
                else 0
            )
        elif row["fate"] == "not_voted" and not amend.is_unvotable:
            vote = next((n for n, read in model.items() if row["letter"] in read), 0)
        else:
            continue
        if vote:
            row["certainty"] = "uncertain"
            row["doubt"] = {
                "vote": vote,
                "id_hlasovani": ids.get(vote),
                "model": sorted(model[vote]),
            }
    return rows
