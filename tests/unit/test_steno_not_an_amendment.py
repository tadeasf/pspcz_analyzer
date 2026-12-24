"""Votes on a motion, an objection, a withdrawal or a technical fix that only name a letter (#134)."""

import pytest

from pspcz_analyzer.models.amendment_models import AmendmentVote
from pspcz_analyzer.services.amendments.steno_parser import parse_steno_amendments

START = "Přistoupíme k hlasování o pozměňovacích návrzích. "
KNOWN = frozenset({"A", "A1", "B", "B1", "B13", "C", "C8", "D", "D1", "D2", "H", "I1", "I2", "M3"})
STANCE = " Stanovisko výboru? (Doporučující.)"


def _parse(
    *lead_ins: str, results: str = "", documents: dict[str, list[str]] | None = None
) -> tuple[dict[int, AmendmentVote], dict[str, AmendmentVote]]:
    """Votes by number and letters without a vote; results: "r" for a rejected vote."""
    steno = START + "".join(
        f"{text} Zahajuji hlasování. Kdo je pro? Kdo je proti? Hlasování číslo {n}, přihlášeno "
        f"165, pro 150, proti 2. Návrh byl {'zamítnut' if results[n - 1 : n] == 'r' else 'přijat'}. "
        for n, text in enumerate(lead_ins, 1)
    )
    votes, _, _ = parse_steno_amendments(steno, known_letters=KNOWN, documents=documents)
    return (
        {a.vote_number: a for a in votes if a.vote_number},
        {a.letter: a for a in votes if not a.vote_number},
    )


@pytest.mark.parametrize(
    "motion",
    [
        "Hlasujeme o návrhu pana poslance Nachera, a sice aby návrh D1 byl hlasován jako první.",
        "Je to osmá skupina, s tím, že se navrhuje pořadí D1, D2, H.",  # 8/509/20
        "Čili teď budeme samostatně hlasovat o evropské směrnici, tedy A1.",  # 8/514/38
        "Hlasujeme o tom, zda vedeme obecnou rozpravu k návrhu A.",  # 8/868/173
    ],
)
def test_motion_before_the_procedure(motion: str) -> None:  # 9/523/49
    votes, _ = _parse(motion, "Hlasujeme o navržené proceduře.", f"Návrh B1.{STANCE}")
    assert votes[1].letter == "" and votes[1].is_procedure
    assert votes[3].letter == "B1"


def test_amendment_before_a_changed_procedure_keeps_its_letter() -> None:  # 8/204/158
    votes, _ = _parse(f"Návrh B1.{STANCE}", "Budeme hlasovat o revokaci usnesení o proceduře.")
    assert votes[1].letter == "B1" and not votes[1].is_procedure


def test_procedure_we_are_about_to_approve() -> None:  # 8/1160/49
    votes, _ = _parse(
        "Nejprve D2. Není námitek, abychom schválili proceduru.", f"Návrh D2.{STANCE}"
    )
    assert [v.letter for v in votes.values()] == ["", "D2"]


@pytest.mark.parametrize(
    "objection",
    [
        "Teď návrh H. Budeme hlasovat ohledně toho, zdali zpochybníme hlasování, anebo ne.",
        "Hlasovali jsme o návrhu H, předpokládám. Hlasování o zpochybňování hlasování.",  # 9/800/45
        "Byl to návrh H. Je zde návrh na zpochybnění hlasování. O tomto návrhu dám hlasovat.",
        "O návrhu pro rozpor mezi úmyslem poslance a elektronickým zápisem rozhodneme.",  # 8/502/50
        "O výsledku hlasování o nesouladu s elektronickým zápisem v bodě 20 k návrhu H rozhodneme.",
    ],
)
def test_objection_is_not_a_vote_on_the_letter(objection: str) -> None:  # 9/813/122
    votes, _ = _parse(f"Návrh H.{STANCE}", objection, f"Opakujeme hlasování o návrhu H.{STANCE}")
    assert votes[2].letter == "" and votes[2].is_procedure
    assert votes[3].letter == "H" and votes[3].is_revote


def test_repeated_vote_takes_all_letters_of_the_challenged_one() -> None:  # 8/502/51
    votes, _ = _parse(
        f"Návrhy I1 až I2 jedním hlasováním.{STANCE}",
        "O návrhu pro rozpor mezi úmyslem poslance a elektronickým zápisem rozhodneme.",
        f"Budeme opakovat hlasování o návrhu Radima Fialy.{STANCE}",
        results="r",
    )
    assert (votes[3].letter, votes[3].grouped_with) == ("I1", ["I2"])
    assert votes[3].is_revote


def test_repeated_vote_after_an_objection_to_an_older_one() -> None:
    votes, _ = _parse(
        f"Návrh B1.{STANCE}",
        f"Návrh H.{STANCE}",
        "Hlasujeme o námitce k (odkaz na hlasování 1).",
        f"Budeme tedy opakovat hlasování.{STANCE}",
    )
    assert votes[4].letter == "B1" and votes[4].is_revote


@pytest.mark.parametrize(
    ("consent", "letter"),
    [
        ("Teď budeme hlasovat (o) stažení pozměňovacího návrhu (M3) paní poslankyně.", "M3"),
        ("O stažení, ano. Je to návrh B1. Kdo je pro potvrzení tohoto stažení?", "B1"),  # 9/724/65
        ("V tuto chvíli vezmeme zpět pozměňovací návrh C paní poslankyně Decroix.", "C"),  # 9/750
    ],
)
def test_consent_to_a_withdrawal(consent: str, letter: str) -> None:  # 9/926/16
    votes, unvoted = _parse(consent, f"Návrh D1.{STANCE}")
    assert votes[1].letter == ""
    assert unvoted[letter].is_withdrawn


@pytest.mark.parametrize(
    "fix",
    [
        # 9/634/80, 8/696/69, 8/79/114
        "Návrh A je návrh výboru. Pardon, začínám legislativně technickou úpravou. (Souhlas.)",
        "Úprava, která upravuje návrh A. Souhlasné. Kdo je pro legislativně technické úpravy?",
        "Hlasujeme, abychom mohli o návrhu A. Kdo je pro přijetí legislativně technických úprav?",
    ],
)
def test_legislative_technical_vote_before_the_letter(fix: str) -> None:
    votes, _ = _parse(fix, f"Návrh A.{STANCE}", results=" r")
    assert votes[1].letter == "" and votes[1].is_leg_tech
    assert votes[2].letter == "A" and not votes[2].is_revote


def test_variant_after_a_refused_objection() -> None:  # 8/2/100
    votes, _ = _parse(
        f"Návrh B1, varianta 2.{STANCE}",
        "Zpochybňuji hlasování. Nebudu zpochybňovat další věci. Hlasujeme o variantě 3." + STANCE,
        results=" r",
    )
    assert votes[2].letter == "B1" and not votes[2].is_revote


def test_letter_that_is_only_the_reason() -> None:  # 8/911/27
    votes, _ = _parse(
        f"Návrh B13.{STANCE}",
        "Bod třicet tři není možné hlasovat, jelikož jsme schválili B13. "
        f"Následuje hlasování o C8504 bodu 10 paní poslankyně.{STANCE}",
        documents={"8504": ["C8"]},
    )
    assert votes[2].letter == "C8"


def test_unvotable_letters_with_their_submitter() -> None:  # 9/729
    _, unvoted = _parse(
        f"Návrh C.{STANCE}", "Návrhy D2 a D1 Olgy Richterové se tím staly nehlasovatelné. Návrh H."
    )
    assert unvoted["D1"].is_unvotable and unvoted["D2"].is_unvotable


def test_submitter_without_a_title() -> None:  # 8/696/71
    votes, _ = _parse(
        f"Hlasujeme o pozměňovacím návrhu Věry Adámkové, který zavádí poukaz.{STANCE}"
    )
    assert votes[1].submitter_names == ["Adámkové"]


def test_point_left_out_of_a_vote_keeps_the_letter() -> None:  # 8/503/173
    votes, _ = _parse(
        "Můžeme hlasovat, za podmínky, že bude zamítnut D 5516. Hlasujeme o návrhu Mihola C 5200. "
        f"Nebudeme hlasovat u tohoto pozměňovacího návrhu o bodu 2 podbodu 1.{STANCE}",
        documents={"5516": ["D"], "5200": ["C"]},
    )
    assert votes[1].letter == "C"
