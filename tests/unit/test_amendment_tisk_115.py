"""Fates of tisk 115's amendments (#134): withdrawals, phantom letters, neighbouring bills."""

import pytest

from pspcz_analyzer.models.amendment_models import AmendmentVote, BillAmendmentData
from pspcz_analyzer.services.amendment_letters import bill_letters, unassigned_votes
from pspcz_analyzer.services.amendment_listing import _sd_numbers
from pspcz_analyzer.services.amendments.merger import _merge_pdf_and_steno
from pspcz_analyzer.services.amendments.pdf_parser import parse_amendment_pdf
from pspcz_analyzer.services.amendments.steno_parser import _parse_block, parse_steno_amendments
from pspcz_analyzer.services.amendments.steno_withdrawals import split_letters, withdrawn_letters

VOTE = (
    "Zahajuji hlasování. Kdo je pro? Kdo je proti? Hlasování číslo {n}, bylo přihlášeno 129. {r} "
)
YES, NO = "Návrh byl přijat.", "Návrh byl zamítnut."

# Shortened 3rd reading (37th sitting, 4. 12. 2026); votes 463 and 464 are tisk 46's
STENO_115 = "".join(
    [
        "První hlasování bude o pozměňovacích návrzích A1, A2. ",
        VOTE.format(n=463, r=YES),
        "Přikročíme k hlasování o celém návrhu zákona. ",
        VOTE.format(n=464, r="Návrh zákona byl schválen, vyslovili jsme s ním souhlas."),
        "Dostáváme se k bodu 144. Poslanec Jan Berki: Navrhuji stažení mého pozměňovacího návrhu "
        "označeného jako H1. Poslankyně Taťána Malá: Podpořte můj pozměňovací návrh C, který "
        "prodlužuje lhůty. Poslankyně Kateřina Stojanová: Beru zpět část návrhu, zpětvzetí se týká "
        "výhradně písmene A v bodě I2.9. Poslanec Karel Dvořák: Jednalo se o zpětvzetí návrhů "
        "poslance Berkiho označené pod písmeny H1 a H2, dále návrhy poslankyně Válkové označené pod "
        "písmeny F1, F2, F3 a F4 a části návrhu pod označením I2 poslankyně Stojanové. O zpětvzetí "
        "pozměňovacích návrhů musíme ve třetím čtení hlasovat. ",
        VOTE.format(n=466, r="Návrh na zpětvzetí pozměňovacích návrhů byl přijat."),
        "Na prvním místě bychom hlasovali o změně účinnosti podle § 95 odst. 2 jednacího řádu. ",
        VOTE.format(n=467, r=YES),
        "Další je pozměňovací návrh označený písmenem B, který předložil ministr Aleš Juchelka. ",
        VOTE.format(n=468, r=NO),
        "Další je návrh pod označením I2 poslankyně Kateřiny Stojanové. Oproti původnímu návrhu byl "
        "zúžen tím zpětvzetím, o kterém jsme již hlasovali. ",
        VOTE.format(n=469, r=YES),
        "Další je pozměňovací návrh pod písmenem C. Předkladatelkou je Taťána Malá. A pokud bude "
        "schválen, je nehlasovatelný další pozměňovací návrh pod označením D2. ",
        VOTE.format(n=470, r=YES),
        "Další pozměňovací návrh pod označením D2 je tedy tímto nehlasovatelný. A budeme se zabývat "
        "pozměňovacím návrhem pod označením D1 poslankyně Barbory Urbanové. ",
        VOTE.format(n=471, r=NO),
        "Další pozměňovací návrh pod písmenem E, předkladatel jsem já, Karel Dvořák. ",
        VOTE.format(n=473, r=NO),
        "Další pozměňovací návrh pod označením F5. Předkladatelkou je Helena Válková. ",
        VOTE.format(n=476, r=YES),
        "Další je návrh pana poslance Pláteníka pod označením A3, možnost pozastavení oprávnění. ",
        VOTE.format(n=477, r=NO),
        "Na sjetině mám pro, nezpochybňuji hlasování. Další máme pozměňovací návrh pod označením 1 "
        "poslankyně Kateřiny Stojanové. ",
        VOTE.format(n=478, r=YES),
        "Nezpochybňuji hlasování. Zbývá hlasovat o návrhu zákona jako celku. ",
        VOTE.format(n=479, r=YES),
        "Poslanec Novák: K dalšímu tisku stahuji pozměňovací návrh pod písmenem G.",
    ]
)

PDF_115 = """
A.
Poslanec Václav Pláteník
A.3.
SD 1581
text
B.
Poslanec Aleš Juchelka
text
C.
Poslankyně Taťána Malá
text
D.
Poslankyně Barbora Urbanová
D.1.
SD 1786
D.2.
SD 1787
E.
Poslanec Karel Dvořák
text
F.
Poslankyně Helena Válková
F.1.
SD 1784
F.2.
SD 1718
F.3.
SD 1719
F.4.
SD 1798
F.5.  Část druhá se vypouští.
G.
Poslankyně Renata Vesecká SD 1582
text
H.
Poslanec Jan Berki
H.1.
SD 1931
H.2.
SD 1928
I.
Poslankyně Olga Richterová
Spolupředkladateli PN I1 a I2 jsou Kateřina Stojanová a Irena Ferčíková Konečná.
I.1.
SD 1846
I.2.
SD 1919
"""


def _parse() -> list[AmendmentVote]:
    foreign = frozenset({463, 464})
    return parse_steno_amendments(STENO_115, 10, 37, 144, foreign_votes=foreign)[0]


@pytest.fixture
def bill() -> BillAmendmentData:
    parsed = _parse()
    bill = BillAmendmentData(
        period=10,
        schuze=37,
        bod=144,
        ct=115,
        amendments=[a for a in parsed if not a.is_final_vote],
        final_vote=next(a for a in parsed if a.is_final_vote),
    )
    _merge_pdf_and_steno([bill], {115: parse_amendment_pdf(PDF_115)})
    return bill


def test_every_letter_has_its_real_fate(bill: BillAmendmentData) -> None:
    rows = {x["letter"]: x for x in bill_letters(bill, frozenset())}
    assert {k: x["fate"] for k, x in rows.items()} == {
        "A3": "rejected",
        "B": "rejected",
        "C": "accepted",
        "D1": "rejected",
        "D2": "not_voted",
        "E": "rejected",
        "F1": "withdrawn",
        "F2": "withdrawn",
        "F3": "withdrawn",
        "F4": "withdrawn",
        "F5": "accepted",
        "G": "not_voted",
        "H1": "withdrawn",
        "H2": "withdrawn",
        "I1": "accepted",
        "I2": "accepted",
    }
    assert rows["A3"]["amend"].vote_number == 477
    assert rows["C"]["amend"].vote_number == 470
    assert unassigned_votes(bill) == 0
    assert bill.final_vote is not None and bill.final_vote.vote_number == 479


def test_letter_known_only_by_its_submitter_is_uncertain(bill: BillAmendmentData) -> None:
    i1 = next(x for x in bill_letters(bill, frozenset()) if x["letter"] == "I1")
    assert (i1["amend"].vote_number, i1["certainty"]) == (478, "uncertain")


def test_submitter_with_two_open_letters_is_not_guessed() -> None:
    pdf = parse_amendment_pdf(
        "A.\nPoslanec Jan Berki\ntext\nB.\nPoslanec Jan Berki\ntext\nC.\nPoslanec Petr Bendl\ntext"
    )
    votes = [
        AmendmentVote(letter="", vote_number=1, result="accepted", submitter_names=["Berkiho"]),
        AmendmentVote(letter="C", vote_number=2, result="accepted"),
    ]
    bill = BillAmendmentData(period=10, schuze=1, bod=1, ct=1, amendments=votes)
    _merge_pdf_and_steno([bill], {1: pdf})
    assert unassigned_votes(bill) == 1
    assert {a.letter: a.vote_number for a in bill.amendments} == {"A": 0, "B": 0, "C": 2, "": 1}


def test_votes_and_withdrawals_of_the_neighbouring_bills_are_left_out() -> None:
    parsed = _parse()
    assert not {463, 464} & {a.vote_number for a in parsed}
    assert "G" not in {a.letter for a in parsed if a.is_withdrawn}  # said after the final vote


@pytest.mark.parametrize(
    ("text", "letter"),
    [
        ("Pozměňovací návrh B4, bude-li tento schválen, je A4 nehlasovatelný.", "B4"),
        ("Návrh s označením A2. V případě schválení jsou nehlasovatelné návrhy C9 a N.", "A2"),
        ("Protože nebyl přijat návrh A, budeme nyní hlasovat o návrhu G (Pššt.)", "G"),
        ("Pozměňovací návrh vedený pod písmenem F1, navrhovatel Jan Jakob.", "F1"),
        ("Pozměňovací návrh C14 předložil poslanec Jurečka.", "C14"),
        ("Nyní návrh pod písmenem E. Vypouští se tím legislativně technickou úpravou.", "E"),
        ("Tak jsme u návrhu a předkladatel s ním souhlasí.", ""),
    ],
)
def test_letter_of_a_vote(text: str, letter: str) -> None:
    block = _parse_block(f"{text} Hlasování číslo 5. Návrh byl přijat.", frozenset({"A"}))
    assert (block.letter, block.is_leg_tech) == (letter, False)


def _fates(steno: str) -> dict[str, tuple[int, str]]:
    return {a.letter: (a.vote_number, a.result) for a in parse_steno_amendments(steno)[0]}


def test_repeated_vote_replaces_the_result() -> None:
    steno = (
        "Přikročíme k hlasování. Návrh pod písmenem D. Hlasování číslo 1. Návrh byl přijat. "
        "Ještě jsme neměli návrh B2. Znovu budeme hlasovat o pozměňovacím návrhu D. "
        "Hlasování číslo 2. Návrh byl zamítnut."
    )
    first, again = parse_steno_amendments(steno)[0]
    assert (first.letter, again.letter, again.is_revote) == ("D", "D", True)


def test_repeated_final_vote_does_not_change_the_last_letter() -> None:
    steno = (
        "Přikročíme k hlasování. Návrh pod písmenem F. Hlasování číslo 1. Návrh byl zamítnut. "
        "Zpochybňuji hlasování. Nyní budeme znovu hlasovat o zákonu jako celku. "
        "Hlasování číslo 2. Návrh zákona byl přijat."
    )
    assert _fates(steno) == {"F": (1, "rejected"), "": (2, "accepted")}


def test_legislative_technical_fix_of_a_letter_is_not_its_vote() -> None:
    steno = (
        "Přikročíme k hlasování. Legislativně technické úpravy k návrhu pod písmenem B1. "
        "Hlasování číslo 1. Návrh byl přijat. Návrh pod písmenem B1. Hlasování číslo 2. "
        "Návrh byl zamítnut. Tím se stal nehlasovatelným návrh B2, návrh C9 je tu také, o něm se "
        "nehlasuje. Dále návrh s označením A4. Hlasování číslo 3. Návrh byl přijat."
    )
    assert _fates(steno) == {
        "": (1, "accepted"),
        "B1": (2, "rejected"),
        "A4": (3, "accepted"),
        "B2": (0, ""),
    }


def test_a_vote_does_not_take_the_result_of_the_next_one() -> None:
    text = "Hlasování číslo 7 je zmatečné. Návrh A pana poslance. Hlasování číslo 8. Zamítnuto."
    block = _parse_block(text)
    assert (block.vote_number, block.result) == (8, "rejected")


def test_reading_out_the_procedure_is_not_the_final_vote() -> None:
    block = _parse_block(
        "Nejprve návrh A a nakonec návrh zákona jako celku. Dejte hlasovat o této proceduře. "
        "Hlasování číslo 5. Návrh byl přijat."
    )
    assert (block.is_procedure, block.is_final, block.letter) == (True, False, "")


def test_withdrawn_letters() -> None:
    assert withdrawn_letters("Stahuji návrhy pod písmeny B1 až B3 a C.") == ["B1", "B2", "B3", "C"]
    # the page footer: "Data agend PS (ke stažení)"
    assert withdrawn_letters("Nyní návrh A2 Data agend PS (ke stažení) Média") == []
    assert split_letters("A, B9 až B11 a C") == ["A", "B9", "B10", "B11", "C"]


def test_document_numbers_of_a_part_without_its_own() -> None:
    text = (
        "F.\nPoslankyně Helena Válková\nF.1.\nSD 1784\nF.4.\nSD 1798\nF.5.  Část druhá se vypouští."
    )
    assert _sd_numbers("F1", text) == ["1784"]
    assert _sd_numbers("F5", text) == []
    assert _sd_numbers("B7", "B. Poslanec Jiří Pospíšil\nSD 867\ntext") == ["867"]
