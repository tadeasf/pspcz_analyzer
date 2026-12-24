"""Tests for the parser vs. vote question check of amendment letters."""

from pspcz_analyzer.admin.quality import quality_report
from pspcz_analyzer.models.amendment_models import AmendmentVote, BillAmendmentData
from pspcz_analyzer.models.tisk_models import PeriodData
from pspcz_analyzer.services.letter_doubts import checked_letters
from tests.fixtures.sample_data import make_period_data


def _vote(letter: str, number: int, **kw) -> AmendmentVote:
    return AmendmentVote(
        letter=letter, vote_number=number, id_hlasovani=number * 10 or None, result="accepted", **kw
    )


def _data(questions: dict[int, str], *votes: AmendmentVote, **rec: str) -> PeriodData:
    data = make_period_data()
    final = AmendmentVote(letter="", vote_number=99, result="accepted", is_final_vote=True)
    bill = BillAmendmentData(period=1, schuze=1, bod=1, ct=1, final_vote=final)
    bill.amendments = list(votes)
    data.amendment_data = {(1, 1): bill}
    data.vote_steno = {
        n * 10: {"status": "ok", "kind": "amendment", "question": q, **rec}
        for n, q in questions.items()
    }
    return data


def _doubts(data: PeriodData) -> dict[str, tuple[int, list[str]]]:
    rows = checked_letters(data.amendment_data[(1, 1)], data)
    assert all((r["certainty"] == "uncertain") == bool(r["doubt"]) for r in rows)
    return {r["letter"]: (r["doubt"]["vote"], r["doubt"]["model"]) for r in rows if r["doubt"]}


def test_other_letter_in_the_question_makes_the_fate_uncertain() -> None:
    data = _data(
        {5: "Schválit pozměňovací návrh H5?", 6: "Schválit návrh H5?"},
        _vote("H6", 5),
        _vote("H5", 6),
    )
    assert _doubts(data) == {"H6": (5, ["H5"])}
    (row,) = quality_report(data)["open_letters"]
    assert (row["letter"], row["doubt"]["id_hlasovani"]) == ("H6", 50)


def test_agreement_parts_and_false_letters_leave_it_certain() -> None:
    questions = {
        1: "Schválit návrhy výboru pod písmenem A?",  # A as a whole = its part A2
        2: "Zvýšit příspěvek ve stupni závislosti I?",  # a numeral, not letter I
        3: "Schválit pozměňovací návrh P8?",  # no such letter: a slip in the record
    }
    data = _data(
        questions, _vote("A2", 1), _vote("A", 4), _vote("B", 2), _vote("I", 5), _vote("C", 3)
    )
    assert _doubts(data) == {}


def test_letter_not_voted_but_named_by_a_question() -> None:
    votes = (_vote("A", 1), _vote("", 2, is_procedure=True), _vote("B", 0), _vote("C", 0))
    question = {2: "Přijmout pozměňovací návrh B?"}
    assert _doubts(_data(question, *votes)) == {"B": (2, ["B"])}
    assert _doubts(_data(question, *votes, kind="procedural")) == {}
    assert _doubts(_data(question, *votes, status="uncertain")) == {}
    assert _doubts(_data({2: "Schválit proceduru v pořadí návrhy B, C?"}, *votes)) == {}
