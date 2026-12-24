"""Which letter a lead-in puts to the vote, or none.

Each lead-in is shortened from a real 3rd reading; the key says period/bill/vote.
"""

import pytest

from pspcz_analyzer.models.amendment_models import AmendmentVote
from pspcz_analyzer.services.amendments.merger import _assign_submitter_letters
from pspcz_analyzer.services.amendments.steno_parser import parse_steno_amendments

START = "Přikročíme k hlasování. "
TALLY = " Zahajuji hlasování. Kdo je pro? Kdo je proti? Hlasování číslo {n}, přihlášeno 165, "
PASSED = "pro 150, proti 2. Návrh byl přijat. "
KNOWN = frozenset({"A", "A1", "A2", "A3", "A9", "B", "B1", "B2", "B4", "C", "D", "D1", "D2", "E"})
KNOWN |= {"E1", "F", "F2", "G", "G3", "H4"}
SEAM = (
    " *** Minulý Nahoru Další Související odkazy Zvukový záznam Hlavní menu Přehled obsahu .nby "
    "{ margin-bottom: 2px;} Nacházíte se: Digitální knihovna › 66. schůze › Středa 14. června 2023 "
    "Minulý Dolů Další (13.30 hodin) (pokračuje Klára Dostálová) "
)


def _parse(*lead_ins: str, **kwargs) -> list[AmendmentVote]:
    steno = START + "".join(
        f"Prosím. {text}{TALLY.format(n=n)}{PASSED}" for n, text in enumerate(lead_ins, 1)
    )
    return parse_steno_amendments(steno, known_letters=KNOWN, **kwargs)[0]


@pytest.mark.parametrize(
    ("lead_in", "letters"),
    [
        # another letter is only the reason, the condition or the comparison
        ("Návrh C. Nebyl přijat ani bod B1 ani B2, takže můžeme hlasovat celý.", ["C"]),  # 9/596/18
        ("Návrh D2. Je hlasovatelný celý, neboť B1 ani B2 nebylo přijato.", ["D2"]),  # 9/596/20
        ("Návrh B2. Bude-li přijat, stanou se nehlasovatelnými A1, čl. VIII, D2.", ["B2"]),  # /16
        (
            "S ohledem na to, že byl schválen návrh D1, budeme hlasovat návrh E1.",
            ["E1"],
        ),  # 9/491/74
        ("Takže A1 až A3. Budou-li přijaty, je nehlasovatelný D1.", ["A1", "A2", "A3"]),  # 9/573
        ("Hlasujeme o návrhu B1, jehož přijetím se stává nehlasovatelné B2.", ["B1"]),  # 8/580/280
        ("Navrhl, aby v případě, že projde návrh A3, padl návrh B4.", ["B4"]),  # 9/144/4
        ("Nyní B4, opět návrh výboru, stejné osoby jako u předchozího návrhu.", ["B4"]),  # 9/524/63
        ("Bod 48, stále stejná tematika - návrh B4.", ["B4"]),  # 9/410/92
        ("Dalším je návrh B4. My jsme u D1, D2? Hluboce se omlouvám.", ["B4"]),  # 9/715/358
        ("Návrh G byl stažen, tudíž následuje pozměňovací návrh B4 pana kolegy.", ["B4"]),  # 9/254
        ("To je návrh E, protože D byl stažen, a je to pana poslance.", ["E"]),  # 9/431/17
        ("Není hlasovatelný návrh G3 a můžeme hlasovat návrh A1.", ["A1"]),  # 9/800/49
        # voted although the chair first called it unvotable
        ("Návrh A3 je nehlasovatelný. Dobře, pojďme hlasovat o A3.", ["A3"]),  # 8/160/95
        # ways to name a letter
        ("Pozměňovací návrh poslance označený jako C. Zavádí změnu.", ["C"]),  # 9/410/77
        ("Jsme u G, což je kolega Polanský.", ["G"]),  # 8/206/312
        ("Poslanec Jiří Dolejš : E - kolega Feri, sleva na služby.", ["E"]),  # 8/206/294
        ("A dostáváme se k béčku, což je kolegyně Golasowská.", ["B"]),  # 8/206/307
        ("Budeme hlasovat body vyčleněné z balíku bodu A, usnesení A9.", ["A9"]),  # 9/289/174
        ("Dalším návrhem je FII, upřesnění pro znalce.", ["F2"]),  # 8/72/64
        ("Návrh B4 řeší služebnosti u vodních děl a jednorázové vypořádání.", ["B4"]),  # 9/569/47
        ("Návrh G3, doplnění důvodů pro zamítnutí registrace vozidel.", ["G3"]),  # 9/813/117
        ("Návrh B4 budeme hlasovat ve smyslu legislativně technické úpravy.", ["B4"]),  # 9/716/99
        # the procedure is behind us, a stance is asked for
        (
            "Přečetl hlasovací proceduru. Hlasujeme o návrhu B1. Stanovisko ministra?",
            ["B1"],
        ),  # 9/377
    ],
)
def test_the_voted_letter(lead_in: str, letters: list[str]) -> None:
    vote = _parse(lead_in)[0]
    assert [vote.letter, *vote.grouped_with] == letters
    assert not vote.is_procedure


@pytest.mark.parametrize(
    "lead_in",
    [
        "Návrhy A, B1. Hlasujeme o tom, zdali souhlasíme s procedurou.",  # 8/120/99
        "Návrh C. Teď rozhodneme o návrhu na zamítnutí.",  # 8/205/31
        "Hlasujeme o návrhu na jednání po 19. hodině.",  # 9/249/101
        "Hlasujeme protinávrh pana poslance na dvakrát 20 minut.",  # 9/312/9
        "Hlasujeme o změně zpravodaje.",  # 9/759/218
        "A poslední, stažení pozměňovacího návrhu Marka Nováka pod písmenem C.",  # 9/346/150
    ],
)
def test_votes_on_something_else_have_no_letter(lead_in: str) -> None:
    vote = _parse(lead_in)[0]
    assert (vote.letter, vote.is_procedure) == ("", True)


def test_page_seam_does_not_hide_the_lead_in() -> None:  # period 9, tisk 312, vote 16
    (vote,) = _parse(f"Nyní hlasujeme o přerušení jednání.{SEAM}Děkuji.")
    assert vote.is_procedure


@pytest.mark.parametrize(
    "words", ["hlasujeme o zákonu jakožto celku.", "hlasovat o návrhu zákona jako o celku."]
)
def test_other_words_for_the_final_vote(words: str) -> None:  # period 9, tisk 163 and 165
    assert [a.is_final_vote for a in _parse("Návrh A.", f"Nyní {words}")] == [False, True]


def test_mention_of_the_bill_as_a_whole_is_not_the_final_vote() -> None:  # 9/139, 9/704/269
    votes = _parse(
        "Nejprve návrh A1, nakonec hlasovat o zákonu jako celku. Takto si to schválíme.",
        "Návrh B1.",
        "Budeme hlasovat o zákonu jako celku.",
        "Doprovodné usnesení k písmenu G.",
    )
    assert [(a.letter, a.is_procedure, a.is_final_vote) for a in votes[:3]] == [
        ("", True, False),
        ("B1", False, False),
        ("", False, True),
    ]


def test_legislative_technical_vote_after_named_letters() -> None:  # period 8, tisk 205, vote 35
    (vote,) = _parse(
        "Úprava návrhu A1. Zahajuji hlasování o těchto legislativně technických úpravách."
    )
    assert (vote.letter, vote.is_leg_tech) == ("", True)


def test_repeated_vote_on_a_fixed_letter_keeps_it() -> None:  # period 9, tisk 488, vote 38
    votes = _parse(
        "Návrh B4.",
        "Zpochybňuji hlasování. Znovu hlasovat o návrhu B4, měněném legislativně technickou úpravou.",
    )
    assert [(a.letter, a.is_leg_tech, a.is_revote) for a in votes] == [
        ("B4", False, False),
        ("B4", False, True),
    ]


def test_document_number_without_the_word_document() -> None:  # 9/215/107, 8/391/340
    documents = {"944": ["C"], "3366": ["D1"]}
    votes = _parse(
        "Pozměňovací návrh 944 Zuzany Ožanové.", "Návrh je pod písmenem C3366.", documents=documents
    )
    assert [a.letter for a in votes] == ["C", "D1"]


def test_letters_of_a_bill_without_a_document() -> None:  # period 9, tisk 171 and 330
    steno = "Návrh H4, bod 1." + TALLY.format(n=1) + PASSED
    steno += "Dalším hlasováním je H4, bod 10." + TALLY.format(n=2) + PASSED
    assert [a.letter for a in parse_steno_amendments(START + steno)[0]] == ["H4", "H4"]


def test_rapporteurs_own_amendment() -> None:  # period 9, tisk 165, vote 172
    (vote,) = _parse("Poslanec Jan Kuchař : Druhým mým pozměňujícím návrhem je zajištění péče.")
    pdf = AmendmentVote(letter="C2", vote_number=0, amendment_text="C. Poslanec Jan Kuchař")
    merged = [pdf, vote]
    _assign_submitter_letters(merged)
    assert [(a.letter, a.vote_number) for a in merged] == [("C2", 1)]


def test_surname_with_a_changed_consonant() -> None:  # period 9, tisk 366, vote 83
    vote = AmendmentVote(letter="", vote_number=83, submitter_names=["Staňka"])
    merged = [AmendmentVote(letter="I", vote_number=0, amendment_text="I. Pavel Staněk"), vote]
    _assign_submitter_letters(merged)
    assert [(a.letter, a.vote_number) for a in merged] == [("I", 83)]
