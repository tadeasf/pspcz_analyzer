"""Letters read from the document number, from lettered parts and from the procedure.

Each lead-in is shortened from a real 3rd reading; the comment says period/bill/vote.
"""

import pytest

from pspcz_analyzer.models.amendment_models import AmendmentVote, BillAmendmentData
from pspcz_analyzer.services.amendments.merger import (
    _assign_submitter_letters,
    _merge_pdf_and_steno,
    join_readings,
)
from pspcz_analyzer.services.amendments.pdf_parser import parse_amendment_pdf
from pspcz_analyzer.services.amendments.steno_parser import parse_steno_amendments
from tests.unit.test_steno_lead_ins import KNOWN, PASSED, START, TALLY


def _parse(*lead_ins: str, known: frozenset[str] = KNOWN, **kwargs) -> list[AmendmentVote]:
    steno = START + "".join(
        f"Prosím. {text}{TALLY.format(n=n)}{PASSED}" for n, text in enumerate(lead_ins, 1)
    )
    return parse_steno_amendments(steno, known_letters=known, **kwargs)[0]


@pytest.mark.parametrize(
    "lead_in",
    [
        "Stahuji svůj návrh, dokument číslo 2451. Hlasujeme o zpětvzetí návrhu.",  # 9/353/168
        "Bylo navrženo předkladatelkou stáhnout její návrh, sněmovní dokument 2451.",  # 9/716/96
    ],
)
def test_withdrawal_by_document_number(lead_in: str) -> None:
    votes = _parse(lead_in, documents={"2451": ["A9"]})
    assert [(a.letter, a.is_procedure, a.is_withdrawn) for a in votes] == [
        ("", True, False),
        ("A9", False, True),
    ]


def test_condition_met_by_an_earlier_vote() -> None:  # 9/491/73
    votes = _parse("Návrh D1.", "Bude-li schválen návrh D1, budeme hlasovat návrh B2 a návrh B4.")
    assert [a.letter for a in votes] == ["D1", "B2"]


def test_list_the_rapporteur_starts_again() -> None:  # 8/73/77
    (vote,) = _parse(
        "Navrhuji hlasovat A1 až A2... moment, A1 až A2, A3, A9. A ještě předtím B4, kvůli "
        "kterému jsme tu proceduru změnili. Rozumíme tedy té proceduře."
    )
    assert [vote.letter, *vote.grouped_with] == ["A1", "A2", "A3", "A9"]
    assert not vote.is_procedure


def test_numbered_lists_voted_at_once() -> None:  # 8/1008/87
    (vote,) = _parse("Takže nyní A1 a A2, dále B1 až B2, společně jedním hlasováním.")
    assert [vote.letter, *vote.grouped_with] == ["A1", "A2", "B1", "B2"]


def test_part_of_a_letter_voted_again() -> None:  # 8/756/110
    votes = _parse("Návrh G3, bod 1.", "Návrh G3, bod 4. Konkurenční s tím je D2. Takže teď G3.")
    assert [a.letter for a in votes] == ["G3", "G3"]


def test_identical_letter_is_only_a_comparison() -> None:  # 8/138/118, 9/894/10
    (vote,) = _parse("Návrh A1 výboru. Je totožný s pozměňovacím návrhem D2, který dal poslanec.")
    assert vote.letter == "A1"


def test_legislative_technical_letter_from_the_procedure() -> None:  # 9/750/68
    votes = _parse(
        "Nejprve legislativně technická změna pod písmenem A, pak C. Hlasujeme o proceduře.",
        "Hlasujeme o posunu účinnosti, což je ta legislativně technická změna.",
        "Návrh C.",
    )
    assert [a.letter for a in votes] == ["", "A", "C"]
    assert not votes[1].is_leg_tech


def test_legislative_technical_vote_before_the_parts() -> None:  # 8/73/74
    votes = _parse(
        "Legislativně technické úpravy k návrhu C2.", "Návrh C2.1.", known=KNOWN | {"C2", "C2.1"}
    )
    assert [(a.letter, a.is_leg_tech) for a in votes] == [("", True), ("C2.1", False)]


@pytest.mark.parametrize(("known", "letter"), [({"A"}, "A"), ({"A", "B"}, ""), ({"A35"}, "")])
def test_document_with_one_letter(known: set[str], letter: str) -> None:  # 9/653/110, 9/454/24
    (vote,) = _parse("Budeme hlasovat jeden pozměňovací návrh.", known=frozenset(known))
    assert vote.letter == letter


def test_amendment_read_after_the_mention_of_the_bill() -> None:  # 9/48/86
    votes = _parse(
        "Nejprve návrh a poté o zákonu jako celku, budeme hlasovat o zákonu jako celku. "
        "Pozměňovací návrh přednesený 11. ledna 2023 zní: nahrazují se slova.",
        "Budeme hlasovat o zákonu jako celku.",
    )
    assert [(a.is_final_vote, a.is_procedure) for a in votes] == [(False, False), (True, False)]


@pytest.mark.parametrize(
    ("lead_in", "header"),
    [
        ("Další pozměňovací návrh podal pan poslanec Igor Hendrych.", "Igor Hendrych"),  # 9/696/34
        (
            "O návrhu, ke kterému se přihlásila paní kolegyně Pavla Pivoňka Vaňková a další.",
            "Pavla Pivoňka Vaňková",
        ),  # 9/661/34
        ("O návrhu pana ministra a poslance Mariana Jurečky, který …", "Marian Jurečka"),  # 9/662
        ("Poslankyně Jana Pastuchová : Pozměňovací návrh také můj.", "Jana Pastuchová"),  # 9/796
    ],
)
def test_submitter_named_instead_of_the_letter(lead_in: str, header: str) -> None:
    (vote,) = _parse(lead_in)
    merged = [AmendmentVote(letter="B", vote_number=0, amendment_text=f"B. {header}"), vote]
    _assign_submitter_letters(merged)
    assert [(a.letter, a.vote_number, a.match_source) for a in merged] == [
        ("B", 1, "submitter_name")
    ]


LETTERED = """A. Pozměňovací návrhy obsažené v usnesení garančního ústavně-právního výboru č. 209
ze 41. schůze (tisk 728/4)
A.A. Dohoda
A.B.
Dovolání
A.C. Účinnost
B. Poslanec Jan Novák
SD 12
text
C. Poslanec Jakub Michálek
návrh doprovodného usnesení:
"""


def test_lettered_parts_of_a_committee_amendment() -> None:  # 9/728/57, 9/362/142
    pdfs = parse_amendment_pdf(LETTERED)
    assert [(p.letter, p.labels) for p in pdfs] == [("A", ["A", "AA", "AB", "AC"]), ("B", ["B"])]
    known = frozenset(k for p in pdfs for k in p.labels)
    votes = _parse("Návrh AA paní kolegyně.", "Návrhy A.B a A.C en bloc.", known=known)
    assert [[a.letter, *a.grouped_with] for a in votes] == [["AA"], ["AB", "AC"]]
    bill = BillAmendmentData(period=9, schuze=1, bod=1, ct=728, amendments=votes[:1])
    _merge_pdf_and_steno([bill], {728: pdfs})
    assert [(a.letter, a.vote_number) for a in bill.amendments] == [
        ("AA", 1),
        ("AB", 0),
        ("AC", 0),
        ("B", 0),
    ]


def test_unvoted_parts_stay_when_the_reading_spans_sittings() -> None:  # 8/138: C5 to C7
    def entry(schuze: int, votes: dict[str, int]) -> BillAmendmentData:
        rows = [AmendmentVote(letter=k, vote_number=n) for k, n in votes.items()]
        return BillAmendmentData(period=8, schuze=schuze, bod=1, ct=138, amendments=rows)

    first, second = entry(20, {"AB": 4, "C5": 5, "C1": 0}), entry(24, {"A": 0, "C": 0, "L": 36})
    second.final_vote = AmendmentVote(letter="", vote_number=37, is_final_vote=True)
    join_readings([first, second])
    assert [a.letter for a in first.amendments] == ["AB", "C5"]
    assert [a.letter for a in second.amendments] == ["L", "C1"]
