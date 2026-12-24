"""Steno pages of votes outside the item's own range, and letters named without "písmeno"."""

import pytest

from pspcz_analyzer.services.amendments.steno_parser import parse_steno_amendments
from pspcz_analyzer.services.amendments.steno_vote_pages import pages_of_missing_votes, votes_on


def _page(*votes: int) -> str:
    return "".join(
        f'<a href="/sqw/hlasy.sqw?G=8{v}" id="h{v}">Hlasování číslo {v}</a>' for v in votes
    )


# page number -> votes on it; pages 2, 4 and 5 are speeches, page 6 also links to an old vote
SITTING = {1: (1,), 2: (), 3: (2, 3), 4: (), 5: (), 6: (4, 2), 7: (5,)}


def test_finds_the_pages_of_missing_votes() -> None:
    def page(n: int) -> str:
        return _page(*SITTING.get(n, ()))

    assert votes_on(_page(4, 2)) == {2, 4}
    assert pages_of_missing_votes([page(1)], [1, 4, 5], 1, 7, page) == {5, 6, 7}
    assert pages_of_missing_votes([page(1)], [1], 1, 7, page) == set()
    assert pages_of_missing_votes([], [9], 1, 7, page) == set()


@pytest.mark.parametrize(
    ("lead_in", "letter"),
    [
        ("F2, Marian Jurečka, en bloc, přípravky na ochranu rostlin.", "F2"),  # tisk 48
        ("Přejdeme tedy k D1 pana kolegy Vojáčka pod číslem 1328.", "D1"),  # tisk 198
        ("Bod padesát tři, (návrh) O1, (dokument) 1223, Eva Fialová.", "O1"),  # tisk 67
        ("Bod sto, (návrh) Ii2, (dokument) 1280, Jan Bartošek.", "Ii2"),  # tisk 67
        ("Budeme hlasovat návrh B Matěje Gregora.", "B"),  # tisk 14
        ("Vzhledem k tomu, že nebyl přijat návrh N, můžeme hlasovat návrh C poslankyně.", "C"),
        ("Pozměňovací návrh I3, je nehlasovatelný při schválení G2.", "I3"),  # tisk 285
        ("Staly se nehlasovatelné A14 a D3, takže bychom nyní měli hlasovat návrh G.", "G"),
        ("Pozměňovací návrh C4 paní Ožanové. Stal se nehlasovatelný. Návrh G1 kolegyně.", "G1"),
        ("Úprava dálnice D9 za obcí.", ""),  # no such letter in the document
    ],
)
def test_letter_without_an_introducing_word(lead_in: str, letter: str) -> None:
    steno = f"Přikročíme k hlasování. {lead_in} Hlasování číslo 5, přihlášeno 150. Zamítnuto."
    known = frozenset({"A", "B", "C", "D1", "F", "G", "I", "Ii", "N", "O"})
    assert parse_steno_amendments(steno, known_letters=known)[0][0].letter == letter
