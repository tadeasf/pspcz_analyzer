"""Votes whose result is worded unusually, and votes that are not about an amendment.

Each lead-in is shortened from a real 3rd reading (bill and vote number in the comments).
"""

import polars as pl

from pspcz_analyzer.models.amendment_models import AmendmentVote, BillAmendmentData
from pspcz_analyzer.services.amendment_letters import bill_letters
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


def _letters(steno: str, **kwargs: object) -> list[list[str]]:
    """Letters of each vote, the vote's own and the grouped ones."""
    votes = parse_steno_amendments(START + steno, **kwargs)[0]  # type: ignore[arg-type]
    return [[a.letter, *a.grouped_with] for a in votes if a.vote_number]


PASSED = "pro 90, proti 3. Návrh byl přijat."


def test_document_number_corrects_a_misread_letter() -> None:  # tisk 174, votes 541, 556, 533
    known = frozenset({"B", "B8", "B11", "K", "M", "N"})
    documents = {"2068": ["B8"], "2094": ["M"], "2097": ["N"], "2080": ["B11"]}
    steno = (
        "Máme návrh P8, sněmovní dokument 2068. "
        + TALLY.format(n=1, r=PASSED)
        + "Návrh N sněmovní dokument 2094. "
        + TALLY.format(n=2, r=PASSED)
        # the document of a withdrawn letter does not decide on the letter named after it
        + "Přistoupíme k návrhu H4, sněmovní dokument 2080. Ten byl stažen. Máme tady návrh K, "
        "sněmovní dokument 20708. " + TALLY.format(n=3, r=PASSED)
    )
    assert _letters(steno, known_letters=known, documents=documents) == [["B8"], ["M"], ["K"]]


def test_last_named_letter_is_voted() -> None:
    known = frozenset({"A", "B", "B4", "B5", "E", "E5", "E6", "G", "G6", "I", "I3", "F5"})
    for steno, letter in (
        # tisk 72, vote 227
        ("Měli hlasovat o I. Nebudeme hlasovat o I a přecházíme k bodu E6. Ano, bod E6.", "E6"),
        # period 8, tisk 326, vote 100
        ("Nyní návrh G6. Pokud by nebyl přijat, budeme hlasovat o I3, který je podobný.", "G6"),
        # tisk 216, vote 571
        ("Budeme hlasovat o návrhu B. Je to identický návrh jako paní kolegyně, A1.", "B"),
        # tisk 115, vote 476
        ("Je zde návrh pod označením F5. (Poslankyně Válková: A3 se vynechala. Ne.)", "F5"),
    ):
        assert _letters(f"{steno} " + TALLY.format(n=1, r=PASSED), known_letters=known) == [
            [letter]
        ], steno


def test_letter_after_a_withdrawn_one_is_not_withdrawn() -> None:  # period 9, tisk 287, vote 47
    text = "Pozměňovací návrh C byl stažen, tudíž přecházíme k pozměňovacímu návrhu D poslance."
    assert withdrawn_letters(text) == ["C"]


def test_dotted_doubled_and_grouped_letters() -> None:
    known = frozenset({"B7", "B", "Cc", "H4", "H5", "C10", "G"})
    for steno, letters in (
        ("Pozměňovací návrh B7.2 až B7.4 en bloc.", ["B7.2", "B7.3", "B7.4"]),  # tisk 48, vote 96
        ("Následuje pozměňovací návrh Cc, dokument 1290.", ["Cc"]),  # tisk 67, vote 15
        ("Jedním hlasováním návrh H4, dokument 1; návrh H5, dokument 2.", ["H4", "H5"]),
        ("Je zde návrh C10. Hlasuje se společně s pozměňovacím návrhem G.", ["C10", "G"]),
    ):
        assert _letters(f"{steno} " + TALLY.format(n=1, r=PASSED), known_letters=known) == [
            letters
        ], steno


def test_series_voted_again_replaces_the_first_results() -> None:  # period 9, tisk 688, vote 121
    again = "Návrh B1, garanční výbor doporučuje. "
    steno = again + TALLY.format(n=114, r=PASSED) + "Návrh A. " + TALLY.format(n=120, r=PASSED)
    steno += again + TALLY.format(n=121, r="pro 84, proti 28. Návrh byl zamítnut.")
    votes = parse_steno_amendments(START + steno, known_letters=frozenset({"A", "B1"}))[0]
    assert [(a.vote_number, a.is_revote, a.original_vote_number) for a in votes] == [
        (114, False, None),
        (120, False, None),
        (121, True, 114),
    ]


def test_one_passed_variant_accepts_the_letter() -> None:  # tisk 285, votes 58, 59
    steno = "Návrh A1, varianta I. " + TALLY.format(n=58, r="pro 3, proti 90. Návrh byl zamítnut.")
    steno += "Návrh A1, varianta II. " + TALLY.format(n=59, r=PASSED)
    bill = BillAmendmentData(period=10, schuze=39, bod=3, ct=285)
    bill.amendments = parse_steno_amendments(START + steno)[0]
    (row,) = bill_letters(bill, frozenset())
    assert (row["fate"], row["amend"].vote_number) == ("accepted", 59)
