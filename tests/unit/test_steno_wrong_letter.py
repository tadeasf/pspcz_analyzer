"""Votes the steno gives a wrong letter to, and votes that are on no letter at all (#134)."""

import pytest

from pspcz_analyzer.models.amendment_models import AmendmentVote, BillAmendmentData
from pspcz_analyzer.services.amendment_letters import bill_letters, is_committee_name
from pspcz_analyzer.services.amendments.merger import _merge_pdf_and_steno
from pspcz_analyzer.services.amendments.pdf_parser import PdfAmendment, parse_amendment_pdf
from pspcz_analyzer.services.amendments.steno_parser import parse_steno_amendments

START = "Přistoupíme k hlasování o pozměňovacích návrzích. "
KNOWN = frozenset({"A", "B", "B1", "B2", "C", "D", "E", "E1", "E2", "G1", "H", "H1", "H2"})


def _vote(text: str, n: int, result: str = "přijat") -> str:
    return (
        f"{text} Zahajuji hlasování. Kdo je pro? Kdo je proti? "
        f"Hlasování číslo {n}, přihlášeno 165, pro 150, proti 2. Návrh byl {result}. "
    )


def _parse(steno: str, known: frozenset[str] = KNOWN) -> dict[int, AmendmentVote]:
    votes, _, _ = parse_steno_amendments(START + steno, known_letters=known)
    return {a.vote_number: a for a in votes if a.vote_number}


def _pdf(letter: str, name: str) -> PdfAmendment:
    return PdfAmendment(
        letter=letter, submitter_names=[name], raw_text=f"{letter}. Poslanec {name}\nText"
    )


def _fates(steno: str, pdfs: list[PdfAmendment]) -> dict[str, tuple[str, int]]:
    known = frozenset(p.letter for p in pdfs)
    votes, _, _ = parse_steno_amendments(START + steno, known_letters=known)
    bill = BillAmendmentData(period=8, schuze=1, bod=1, ct=1, tisk_nazev="", amendments=votes)
    _merge_pdf_and_steno([bill], {1: pdfs})
    return {
        r["letter"]: (r["fate"], r["amend"].vote_number) for r in bill_letters(bill, frozenset())
    }


def test_second_vote_on_a_letter_names_another_submitter() -> None:
    """8/1116: "E pana poslance Výborného" is his F, and Chvojka's E stays accepted."""
    fates = _fates(
        _vote("Návrh pana poslance Chvojky pod písmenem E. Stanovisko? (Souhlas.)", 1)
        + _vote(
            "Hlasujeme pozměňovací návrh pod písmenem E pana poslance Výborného. Stanovisko?",
            2,
            "zamítnut",
        ),
        [_pdf("E", "Jan Chvojka"), _pdf("F", "Marek Výborný")],
    )
    assert fates == {"E": ("accepted", 1), "F": ("rejected", 2)}


def test_repeated_vote_of_the_same_submitter_keeps_its_letter() -> None:
    fates = _fates(
        _vote("Návrh pana poslance Chvojky pod písmenem E. Stanovisko?", 1)
        + _vote("Znovu návrh pana poslance Chvojky pod písmenem E. Stanovisko?", 2, "zamítnut"),
        [_pdf("E", "Jan Chvojka"), _pdf("F", "Marek Výborný")],
    )
    assert fates["E"] == ("rejected", 2)
    assert fates["F"][1] == 0


@pytest.mark.parametrize(
    "lead_in",
    [
        "Budeme hlasovat o návrhu na přerušení 17. schůze na 3. června.",  # 10/82/50
        "Čeká nás procedurální hlasování o tom, že budeme jednat i po 21. hodině.",  # 8/605/146
        "Zahájím hlasování o zařazení bodu 335 jako první bod dnes.",  # 8/992/452
        "Nejprve budeme hlasovat o tom posledním protinávrhu.",  # 9/488/5
        "Navrhujeme, aby se nejdříve hlasovaly body B1 až B2 a potom D.",  # 8/1008/55
        "Budeme hlasovat o návrhu procedury. Omluvy: omlouvá se " + "Malá Taťána, " * 40 + "Nový.",
    ],
)
def test_motion_after_a_letter_was_mentioned_is_no_vote_on_it(lead_in: str) -> None:
    vote = _parse(f"{_vote('Návrh H.', 1)}{_vote(f'Mluvil jsem o návrhu C. {lead_in}', 2)}")[2]
    assert (vote.letter, vote.is_procedure) == ("", True)


def test_letter_said_of_a_later_vote_is_not_the_subject() -> None:
    """8/918: the vote is on Koten's proposal, C comes later."""
    vote = _parse(
        _vote(
            "Z tohoto hlasování vyplývá, že až budeme u návrhu C, tak budeme hlasovat o jeho původní "
            "podobě. A teď je před námi pozměňovací návrh pana poslance Kotena. Stanovisko?",
            1,
        )
    )[1]
    assert (vote.letter, vote.submitter_names) == ("", ["Kotena"])


def test_letters_as_amended_by_another_letter_are_voted_together() -> None:
    """9/410: G1 passes with the letters it amends; an already adopted one is not voted again."""
    votes = _parse(
        _vote("Návrh B1 až B2 ve znění pozměňovacího návrhu G1 poslance Tesaříka.", 1)
        + _vote("Návrh E1 a E2 ve znění přijatého pozměňovacího návrhu D.", 2)
    )
    assert [votes[1].letter, *votes[1].grouped_with] == ["B1", "B2", "G1"]
    assert [votes[2].letter, *votes[2].grouped_with] == ["E1", "E2"]


def test_variants_and_halves_of_a_letter() -> None:
    """8/1170: three variants of H1; 8/286: C1a rejected and C1b accepted."""
    votes = _parse(
        _vote("Návrh H1, kde jsou tři varianty. Nebudeme hlasovat orientačně. První.", 1)
        + _vote("Poslanec Marek Benda : Druhá varianta téhož je sedm členů.", 2)
        + _vote("Pokračujeme návrhem B1a.", 3, "zamítnut")
        + _vote("Pokračujeme návrhem B1b.", 4)
    )
    assert [votes[n].letter for n in (1, 2, 3, 4)] == ["H1", "H1", "B1", "B1"]
    assert not votes[4].is_revote


def test_skipped_letter_is_not_the_subject() -> None:
    known = frozenset({"B", "B20", "B21", "B82", "B83"})
    votes = _parse(
        _vote("Návrh B20 byl již hlasován, takže jsme u B21 pana kolegy Stanjury.", 1)
        + _vote("Návrh B82 je nehlasovatelný, takže B83 paní poslankyně Valachové.", 2),
        known,
    )
    assert [votes[n].letter for n in (1, 2)] == ["B21", "B83"]


def test_reading_that_ended_before_the_amendments() -> None:
    """8/359 went back to the 2nd reading: nobody voted on its letters."""
    bill = BillAmendmentData(
        period=8,
        schuze=40,
        bod=209,
        ct=359,
        tisk_nazev="",
        amendments=[
            AmendmentVote(letter="A", vote_number=0, result=""),
            AmendmentVote(letter="", vote_number=42, result="accepted", is_procedure=True),
        ],
    )
    assert bill_letters(bill, frozenset())[0]["fate"] == "not_voted"


def test_ninth_lettered_part_is_no_roman_numeral() -> None:
    """8/138: "A.I." after "A.H." is the part I of A, "F.I." alone is F1."""
    parts = "\n".join(f"A.{k}. Název\nText." for k in "ABCDEFGHI")
    text = f"A. Poslanec Jan Novák\n{parts}\nB. Poslanec Petr Malý\nB.I. Text\nB.II. Text\n"
    a, b = parse_amendment_pdf(text)
    assert a.labels[-1] == "AI"
    assert b.labels == ["B", "B1", "B2"]


def test_committee_is_not_marek_vyborny() -> None:
    assert is_committee_name("Hospodářský výbor")
    assert is_committee_name("Výbor pro bezpečnost")
    assert not is_committee_name("Marek Výborný")
