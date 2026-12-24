"""Votes whose result is worded unusually, and votes that are not about an amendment.

Each lead-in is shortened from a real 3rd reading (bill and vote number in the comments).
"""

import polars as pl

from pspcz_analyzer.models.amendment_models import AmendmentVote, BillAmendmentData
from pspcz_analyzer.services.amendments.identifier import _resolve_vote_ids
from pspcz_analyzer.services.amendments.steno_parser import parse_steno_amendments
from pspcz_analyzer.services.amendments.steno_withdrawals import withdrawn_letters

START = "Přikročíme k hlasování. "
TALLY = "Zahajuji hlasování. Kdo je pro? Kdo je proti? Hlasování číslo {n}, přihlášeno 165, {r} "


def _votes(steno: str) -> list[tuple[int, str, str]]:
    return [(a.vote_number, a.letter, a.result) for a in parse_steno_amendments(START + steno)[0]]


def test_consent_not_given_is_a_rejection() -> None:  # period 9, tisk 520, vote 78
    steno = "Návrh B1. " + TALLY.format(
        n=78, r="pro 78, proti 86. S návrhem nebyl vysloven souhlas."
    )
    assert _votes(steno) == [(78, "B1", "rejected")]


def test_a_vote_with_an_unknown_result_keeps_its_letters() -> None:  # period 9, tisk 759
    steno = (
        "Budeme hlasovat o pozměňovacích návrzích B18 a B19. "
        + TALLY.format(n=225, r="pro nikdo, proti 67. Návrh byl tedy zamítnout. Prosím.")
        + "Budeme hlasovat o pozměňovacím návrhu C2. "
        + TALLY.format(n=226, r="pro 17, proti 83. Návrh byl zamítnut.")
    )
    votes = parse_steno_amendments(START + steno)[0]
    assert [(a.vote_number, a.letter, a.grouped_with) for a in votes] == [
        (225, "B18", ["B19"]),
        (226, "C2", []),
    ]


def test_the_vote_on_the_procedure_does_not_get_the_first_letter() -> None:  # tisk 124, votes 3, 4
    steno = (
        "Nejprve návrh A1, potom A2. Odhlasovali bychom si pro jistotu proceduru. "
        + TALLY.format(n=3, r="pro 146, proti nikdo. Tak.")
        + "Budeme hlasovat pozměňovací návrh pod písmenem A1 paní poslankyně. "
        + TALLY.format(n=4, r="pro 44, proti 67. Návrh byl zamítnut.")
    )
    assert _votes(steno) == [(3, "", "unknown"), (4, "A1", "rejected")]


def test_ordinal_vote_number_ends_a_block() -> None:  # period 8, tisk 452, vote 37
    steno = (
        "Návrh pod písmenem A je druhý. Hlasování číslo 37, a to je schválení procedury. Kdo je "
        "pro? V hlasování pořadové číslo 37 z přítomných 171 pro 168. První návrh poslankyně. "
        "Hlasování číslo 38, přihlášeno 173. Zamítnuto. Návrh pod písmenem A. "
        "Hlasování číslo 39, přihlášeno 176. Zamítnuto."
    )
    assert [(n, k) for n, k, _ in _votes(steno)] == [(37, ""), (38, ""), (39, "A")]


def test_vote_on_an_objection_and_the_repeated_vote() -> None:  # tisk 48, votes 120 to 122
    steno = (
        "Návrh pod písmenem G. "
        + TALLY.format(n=120, r="pro 120, proti 17. Návrh byl přijat.")
        + "Poslanec Činčila: Zpochybňuji hlasování. Nechám hlasovat o zpochybnění hlasování. "
        + TALLY.format(n=121, r="pro 165, proti 2. Hlasování bylo tedy zpochybněno.")
        + "Znovu hlasujeme o poslaneckém návrhu Karla Turečka. "
        + TALLY.format(n=122, r="pro 17, proti 116. Návrh byl zamítnut.")
    )
    votes = parse_steno_amendments(START + steno)[0]
    assert [(a.vote_number, a.letter, a.is_procedure, a.is_revote) for a in votes] == [
        (120, "G", False, False),
        (121, "", True, False),
        (122, "G", False, True),
    ]
    assert votes[2].original_vote_number == 120


def test_repeated_vote_takes_the_letter_named_in_the_objection() -> None:  # tisk 270, vote 268
    steno = (
        "Návrh pod písmenem A. "
        + TALLY.format(n=1, r="pro 9, proti 90. Návrh byl zamítnut.")
        + "Návrh pod písmenem G9. "
        + TALLY.format(n=2, r="pro 79, proti 69. Návrh nebyl přijat.")
        + "K hlasování o návrhu pod písmenem A zaznělo zpochybnění. Hlasujeme o námitce. "
        + TALLY.format(n=3, r="pro 171, proti 1. Námitka byla přijata.")
        + "Takže znovu hlasujeme o návrhu výboru. "
        + TALLY.format(n=4, r="pro 92, proti 78. Návrh byl přijat.")
    )
    assert [(n, k) for n, k, _ in _votes(steno)] == [(1, "A"), (2, "G9"), (3, ""), (4, "A")]


def test_letter_voted_instead_of_an_unvotable_one() -> None:  # period 9, tisk 328, vote 121
    steno = (
        "Pozměňovací návrh B se tímto stává nehlasovatelný, a proto budeme hlasovat již "
        "pozměňovací návrh C pana kolegy Lišky. "
    ) + TALLY.format(n=121, r="pro 161, proti nikdo.")
    assert _votes(steno) == [(121, "C", "unknown")]


def test_votes_to_adjourn_or_return_the_bill_have_no_letter() -> None:  # tisk 72 (189), 82 (51)
    for motion in (
        "Návrh předsedy přerušit do 30. června 2027.",
        "Navrhuji, aby se tento návrh zákona vrátil do druhého čtení.",
    ):
        steno = f"Podpořte návrh G6. {motion} " + TALLY.format(n=9, r="pro 43, proti 96.")
        (vote,) = parse_steno_amendments(START + steno)[0]
        assert (vote.letter, vote.is_procedure) == ("", True), motion


def test_closing_the_debate_is_not_the_final_vote() -> None:  # tisk 76, vote 92
    steno = (
        "Hlasování o návrhu zákona jako celku proběhne dnes, měli bychom nyní hlasovat o ukončení "
        "rozpravy. "
    ) + TALLY.format(n=92, r="pro 77, proti 55.")
    (vote,) = parse_steno_amendments(START + steno)[0]
    assert (vote.is_final_vote, vote.is_procedure) == (False, True)


def test_letter_voted_next_was_not_withdrawn() -> None:  # period 9, tisk 520, vote 88
    text = "Návrhy E a G byly vlastně staženy, takže nyní bychom hlasovali o návrhu F."
    assert withdrawn_letters(text) == ["E", "G"]
    assert withdrawn_letters("Budeme hlasovat o stažení návrhu F.") == ["F"]


def test_official_result_wins_over_the_steno() -> None:  # tisk 324, vote 429
    bill = BillAmendmentData(period=10, schuze=37, bod=126, ct=324)
    bill.amendments = [
        AmendmentVote(letter="A", vote_number=429, result="accepted"),
        AmendmentVote(letter="B", vote_number=430, result="unknown"),
    ]

    class _Period:
        votes = pl.DataFrame(
            {
                "schuze": [37, 37],
                "cislo": [429, 430],
                "bod": [126, 126],
                "id_hlasovani": [1, 2],
                "vysledek": ["R", "A"],
            }
        )

    _resolve_vote_ids([bill], _Period())  # type: ignore[arg-type]
    assert [a.result for a in bill.amendments] == ["rejected", "accepted"]
    assert bill.parse_warnings == ["Vote 429: steno read as accepted, officially rejected"]
