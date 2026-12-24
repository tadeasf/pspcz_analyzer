"""Letters the steno names that were shown nowhere, or with the vote of another letter (#134).

Each case is shortened from a real 3rd reading; the comment says period/bill/vote.
"""

import pytest

from pspcz_analyzer.models.amendment_models import AmendmentVote
from pspcz_analyzer.services.amendments.steno_parser import (
    _unvotable_letters,
    parse_steno_amendments,
)

START = "Přistoupíme k hlasování o pozměňovacích návrzích. "
STANCE = " Stanovisko výboru? (Doporučující.)"


def _parse(*lead_ins: str, known: set[str] | None = None) -> list[AmendmentVote]:
    steno = START + "".join(
        f"{text}{STANCE} Zahajuji hlasování. Kdo je pro? Kdo je proti? Hlasování číslo {n}, "
        "přihlášeno 165, pro 150, proti 2. Návrh byl přijat. "
        for n, text in enumerate(lead_ins, 1)
    )
    return parse_steno_amendments(steno, known_letters=frozenset(known or ()))[0]


@pytest.mark.parametrize(
    ("sentence", "letters"),
    [
        ("Tudíž se stává nehlasovatelným návrhem pozměňovací návrh A2.", ["A2"]),  # 10/58
        (
            "Díky přijetí návrhu E7 se staly nehlasovatelné ty, které máte dva následující v "
            "hlasovací proceduře A14 a D3, takže bychom měli hlasovat návrh G.",  # 10/76
            ["E7", "A14", "D3"],  # E7 has a vote, so it gets no unvoted entry
        ),
        (
            "Díky přijetí E8 nebudeme hlasovat pozměňovací návrhy A3, A9 bod 1, A27 bod 2, které "
            "se staly nehlasovatelné, a jdeme na pozměňovací návrh B1.",  # 10/76
            ["A3"],
        ),
        ("Jelikož nebyl schválen D1, jsou nehlasovatelné návrhy D3 a D4.", ["D3", "D4"]),  # 8/286
        ("Tím pádem nebudeme hlasovat pozměňovací návrhy C1 a C6.", ["C1", "C6"]),  # 9/825
        ("Vzhledem k tomu, že byl F2 přijat, jsou G5.4 a G5.5 nehlasovatelné.", ["G5.4", "G5.5"]),
        ("Se body A a B2 a B3 staly nehlasovatelnými.", ["A", "B2", "B3"]),  # 8/516
        ("Tak jsou nehlasovatelné návrhy poslance Františka Váchy F1 a F2.", ["F1", "F2"]),  # 8/514
        ("Návrh F2.3 kolegy Tomáše Kohoutka je nehlasovatelný, protože prošel C14.", ["F2.3"]),
        ("Návrh pod písmenem E2.1 a ten se stal nehlasovatelný.", ["E2.1"]),  # 8/567
        ("Návrhy H6, H9 a H10 se teď nehlasují.", ["H6", "H9", "H10"]),  # 8/556
        ("Tímto se stal nehlasovatelným A2.59.", ["A2.59"]),  # 10/67
        ("Připomínám, že C1 III je nehlasovatelný.", []),  # 8/502: only a part of C1
        ("Je nehlasovatelný návrh A20 bez posledního bodu.", []),  # 9/883
        ("Chtěl bych vědět, proč jsou nehlasovatelné návrhy B1 a B2.", []),  # 8/204
        ("A9 se stal nehlasovatelným a pokračujeme k pozměňovacímu návrhu C.", ["A9"]),  # 8/535
    ],
)
def test_wordings_of_not_votable(sentence: str, letters: list[str]) -> None:
    assert _unvotable_letters(sentence) == letters


@pytest.mark.parametrize(
    ("lead_ins", "known", "letters"),
    [
        (  # 9/254/18: D2 is voted on, D1 is the reason
            ["Návrh D.", "Tím, že varianta D1 nebyla schválena, můžeme hlasovat variantu D2."],
            {"D", "D1", "D2"},
            ["D2"],
        ),
        (  # 8/76/59
            ["Návrh označený písmenem B2. Pro vaši informaci, jedná se o vypuštění bodu A4."],
            {"A", "A4", "B1", "B2"},
            ["B2"],
        ),
        (  # 8/410/151
            [
                "Tím, že jsme přijali návrh D6, stal se návrh A1 nehlasovatelným, tudíž bych "
                "přešel na další hlasování, a to návrhy A2 až A4 společně jedním hlasováním."
            ],
            {"A1", "A2", "A3", "A4", "D6"},
            ["A2", "A3", "A4"],
        ),
        (  # 8/630/118
            [
                "Návrh F3.",
                "Návrh F3 přijat nebyl, můžeme hlasovat návrhy A1, A3, A6 až A8. A6 je tím pádem "
                "hlasovatelný.",
            ],
            {"A1", "A3", "A6", "A7", "A8", "F3"},
            ["A1", "A3", "A6", "A7", "A8"],
        ),
        (  # 9/710/97
            ["Hlasuje se o návrhu F5, vyjma bodu F5.21, který je nehlasovatelný."],
            {"F5", "F5.21"},
            ["F5"],
        ),
        (["Návrhy pana poslance Sklenáka B1 plus B2."], {"B1", "B2"}, ["B1", "B2"]),  # 8/263/218
        (["Poslanec Jiří Navrátil : B8 bod 1 a E2."], {"B8", "E2"}, ["B8", "E2"]),  # 9/605/87
        # bills without the amendment document
        (["Návrh D1.", "Návrh je opět od kolegy Jurečky D2, odklad EET."], None, ["D2"]),  # 8/788
        (["Návrh B2.", "Návrhy pod písmenem B. Nejprve tedy B3."], None, ["B3"]),  # 9/242/98
        (["Poslanec Karel Rais : A3. Jde o prodloužení lhůty."], None, ["A3"]),  # 8/803/155
    ],
)
def test_letter_of_the_last_vote(
    lead_ins: list[str], known: set[str] | None, letters: list[str]
) -> None:
    vote = [a for a in _parse(*lead_ins, known=known) if a.vote_number][-1]
    assert [vote.letter, *vote.grouped_with] == letters


def test_withdrawn_letter_is_not_called_unvotable() -> None:  # 10/48 B3
    votes = _parse(
        "Hlasujeme o stažení návrhu B3.", "B3 se nehlasuje. Návrh B4.", known={"B3", "B4"}
    )
    assert [(a.is_withdrawn, a.is_unvotable) for a in votes if a.letter == "B3"] == [(True, False)]
