"""Votes announced in other words, stopped votes and letters read from the last periods' audit.

Each text is shortened from a real 3rd reading; the comment says period/bill/vote.
"""

import pytest

from pspcz_analyzer.models.amendment_models import AmendmentVote, BillAmendmentData
from pspcz_analyzer.services.amendment_letters import bill_letters, names_submitter
from pspcz_analyzer.services.amendments.steno_parser import parse_steno_amendments, void_votes

START = "Přikročíme k hlasování. "
KNOWN = frozenset({"A", "A1", "A2", "A7", "A12", "A13", "B", "C2", "D", "E", "E2", "F", "H", "I4"})
KNOWN |= {"J1", "J2", "K", "T"}


def _vote(lead_in: str, n: int) -> str:
    return (
        f"Prosím. {lead_in} Stanovisko? (Souhlas.) Zahajuji hlasování. Kdo je pro? "
        f"Hlasování číslo {n}, přihlášeno 165, pro 150, proti 2. Návrh byl přijat. "
    )


def _letters(
    steno: str,
    known_letters: frozenset[str] = KNOWN,
    own_votes: frozenset[int] = frozenset(),
    documents: dict[str, list[str]] | None = None,
) -> dict[int, list[str]]:
    votes, _, _ = parse_steno_amendments(
        START + steno, known_letters=known_letters, own_votes=own_votes, documents=documents
    )
    return {a.vote_number: [k for k in [a.letter, *a.grouped_with] if k] for a in votes}


@pytest.mark.parametrize(
    "announcement",
    [
        "Hlasování rovných 2, přihlášeno 187, pro 80, proti 94.",  # 8/205/500
        "V hlasování 2 je přihlášeno 178 poslanců, pro 81.",  # 8/205/320
        "(Z tabule: Hlasování číslo 2, pro 97, proti nikdo.)",  # 8/532/266
        "V tomto Hlasování číslo 2 bylo pro 9.",  # 8/531/43
    ],
)
def test_vote_announced_in_other_words(announcement: str) -> None:
    steno = (
        f"{_vote('Návrh A1.', 1)}Prosím. Návrh D. Kdo je pro? {announcement} {_vote('Návrh E.', 3)}"
    )
    assert _letters(steno, own_votes=frozenset({1, 2, 3})) == {1: ["A1"], 2: ["D"], 3: ["E"]}


@pytest.mark.parametrize(
    ("text", "number"),
    [
        ("Prohlásím Hlasování číslo 86) za zmatečné.", 86),  # 9/660
        ("Hlasování číslo 49 prohlašuji za zmatečné.", 49),  # 8/130
        ("prohlašuji hlasování 137 za zmatečné", 137),  # 8/1008
        ("(Předsedající nedopatřením spouští Hlasování číslo 118.)", 118),  # 10/62
        ("Já ukončuji Hlasování číslo 110). Prosím, ano.", 110),  # 8/545
    ],
)
def test_void_or_stopped_vote(text: str, number: int) -> None:
    assert void_votes(text) == {number}


def test_vote_started_twice_and_never_announced_was_stopped() -> None:  # 8/886/6
    steno = (
        f"{_vote('Návrh A1.', 5)}Návrh D. Zahájil jsem hlasování. Pardon, omlouvám se. "
        f"{_vote('Návrh D.', 7)}"
    )
    assert void_votes(steno, frozenset({5, 6, 7})) == {6}
    assert void_votes(_vote("Návrh A1.", 5) + _vote("Návrh D.", 7), frozenset({5, 6, 7})) == set()


@pytest.mark.parametrize(
    ("lead_in", "letters"),
    [
        ("Návrh H poslance Munzara. Je to návrh, který upřesňuje A12. Ministr? (Je to A12?)", ["H"]),
        ("Návrh A13. Pokud projde, nemůžeme pak hlasovat o C2. Stanovisko výboru k C2 bylo.", ["A13"]),
        ("Návrh E2. O pozměňovacím návrhu C2 nebudu hovořit.", ["E2"]),  # 9/487/291
        ("Návrh J1 byl stažen, tak tu máme pozměňovací návrh K poslance Krále.", ["K"]),  # /300
        ("Nehlasujeme bod B, ale jsme u bodu 5, což je C2 kolegy.", ["C2"]),  # 9/743/120
        ("Hlasujeme bod D, protože ty předchozí jsou nehlasovatelné, pana kolegy.", ["D"]),  # 8/912
        ("Další je H, kolegyně Bělohlávková.", ["H"]),  # 9/660/76
        ("Zmýlil jsem se, E je nehlasovatelný. V návrhu E, ten je hlasovatelný.", ["E"]),  # 9/727
        ("Návrh pod písmenem T. Jedná se o úpravu pozměňovacího návrhu A7.", ["T"]),  # 8/910/42
        ("Nyní návrh I4. Je to vylepšení již odsouhlaseného A1 na výboru.", ["I4"]),  # 8/673/245
        ("Tím jsme se vypořádali s návrhy pod písmenem F a nyní skupina J1 až J2.", ["J1", "J2"]),
        ("Návrhy A1 až A2 a dále A7, A12 a A13, společně jedním hlasováním.",
         ["A1", "A2", "A7", "A12", "A13"]),  # 8/1009/146
        ("O návrzích A, A1 až A2 a návrh B.", ["A", "A1", "A2", "B"]),  # 9/634/81
        ("Návrh A2 o zpětvzetí. O něm nebudeme hlasovat. A další návrh je J1 až J2.", ["J1", "J2"]),
        ("Budeme hlasovat o návrhu, který představil pan zpravodaj.", []),  # 9/488/6
        ("Návrh zákona se zamítá.", []),  # 8/1008/53
    ],
)  # fmt: skip
def test_subject_of_the_vote(lead_in: str, letters: list[str]) -> None:
    assert _letters(_vote(lead_in, 1))[1] == letters


def test_letter_with_a_document_number() -> None:  # 8/503/170: E and G are only the condition
    lead_in = "Nebyl schválen E 4490, a pak můžeme hlasovat o pozměňovacím návrhu Bartoň D 5744."
    documents = {"4490": ["E"], "5744": ["D"]}
    assert _letters(_vote(lead_in, 1), documents=documents) == {1: ["D"]}


def test_result_is_not_taken_from_the_next_speaker() -> None:  # 8/624/80
    first = "Návrh D. Kdo je pro? Hlasování číslo 1, přihlášeno 96, pro 96. Návrh jsme schválili. "
    second = "Poslankyně Helena Válková : Návrh F, k němu nebylo výborem přijato žádné stanovisko."
    assert _letters(first + _vote(second, 2)) == {1: ["D"], 2: ["F"]}


def test_only_letter_of_the_document() -> None:  # 8/544/221, but not one moved in the 3rd reading
    known, own = frozenset({"A"}), frozenset({1})
    assert _letters(_vote("Budeme hlasovat o pozměňovacím návrhu.", 1), known, own) == {1: ["A"]}
    assert _letters(_vote("Hlasujeme o dnes načteném návrhu.", 1), known, own) == {1: []}


def test_letter_named_with_its_submitter_in_the_procedure() -> None:  # 10/70/84
    steno = (
        "Druhý by byl návrh A, což je návrh Kamala Farhana. Kdo je pro proceduru? "
        "Hlasování číslo 1, přihlášeno 156, pro 154. Návrh procedury byl přijat. "
        + _vote("Hlasujeme návrh pana poslance Farhana, posunutí účinnosti.", 2)
    )
    assert _letters(steno)[2] == ["A"]


def _bill(*amendments: AmendmentVote) -> dict[str, str]:
    bill = BillAmendmentData(period=8, schuze=1, bod=1, ct=1, amendments=list(amendments))
    bill.final_vote = AmendmentVote(letter="", vote_number=9, is_final_vote=True)
    return {x["letter"]: x["fate"] for x in bill_letters(bill, frozenset())}


def test_vote_of_a_named_submitter_leaves_the_letters_of_others_alone() -> None:  # 8/910/63
    fates = _bill(
        AmendmentVote(letter="F2", vote_number=0, amendment_text="F. Poslanec Roman Onderka"),
        AmendmentVote(letter="K", vote_number=0, amendment_text="K. Poslanec Jan Birke"),
        AmendmentVote(letter="", vote_number=3, submitter_names=["Onderky"]),
    )
    assert fates == {"F2": "unknown", "K": "not_voted"}
    # a name that is not in the document says nothing
    unknown = AmendmentVote(letter="", vote_number=3, submitter_names=["Nováka"])
    assert _bill(AmendmentVote(letter="K", vote_number=0), unknown) == {"K": "unknown"}


def test_grouped_vote_beats_the_unvoted_entry_of_the_document() -> None:  # 9/663/268
    grouped = AmendmentVote(letter="C2", vote_number=2, result="rejected", grouped_with=["G"])
    assert _bill(AmendmentVote(letter="G", vote_number=0), grouped)["G"] == "rejected"


def test_submitter_in_the_header_not_the_signature() -> None:  # 8/966 Pávek, 8/503 Bartoň
    letter = AmendmentVote(
        letter="E", vote_number=0, amendment_text="E. Poslanec Petr Pávek text V Praze Lukáš Bartoň"
    )
    assert names_submitter("Pávka", letter)
    assert not names_submitter("Bartoň", letter)
