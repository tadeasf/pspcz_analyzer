"""Numbered parts of a letter the page left out, and votes that hid them (#134).

Each case is shortened from a real 3rd reading; the comment says period/bill/vote.
"""

from pspcz_analyzer.models.amendment_models import AmendmentVote, BillAmendmentData
from pspcz_analyzer.services.amendment_letters import bill_letters
from pspcz_analyzer.services.amendments.merger import _merge_pdf_and_steno, join_readings
from pspcz_analyzer.services.amendments.pdf_parser import number_by_order, parse_amendment_pdf
from pspcz_analyzer.services.amendments.steno_parser import parse_steno_amendments, void_votes

START = "Přistoupíme k hlasování o pozměňovacích návrzích. "
STANCE = " Stanovisko výboru? (Doporučující.)"
KNOWN = frozenset({"A", *(f"A{n}" for n in range(1, 17)), "C", "C9", "F", "F2", "H", "H3", "H8"})
DOCUMENTS = {"8551": ["F2"], "8505": ["C9"]}


def _parse(*lead_ins: str, documents: dict[str, list[str]] | None = None) -> list[AmendmentVote]:
    steno = START + "".join(
        f"{text}{STANCE} Zahajuji hlasování. Kdo je pro? Kdo je proti? Hlasování číslo {n}, "
        "přihlášeno 165, pro 150, proti 2. Návrh byl přijat. "
        for n, text in enumerate(lead_ins, 1)
    )
    return parse_steno_amendments(steno, known_letters=KNOWN, documents=documents)[0]


def _letters(vote: AmendmentVote) -> list[str]:
    return [vote.letter, *vote.grouped_with]


def _merged(pdf: str, *voted: str, by_order: bool = False) -> dict[str, int]:
    """Vote number of each entry after the merge of a document with votes on some letters."""
    pdfs = parse_amendment_pdf(pdf)
    for p in pdfs if by_order else []:
        number_by_order(p)
    votes = [AmendmentVote(letter=k, vote_number=n) for n, k in enumerate(voted, 1)]
    bill = BillAmendmentData(period=8, schuze=1, bod=1, ct=1, amendments=votes)
    _merge_pdf_and_steno([bill], {1: pdfs})
    return {a.letter: a.vote_number for a in bill.amendments}


def test_committee_part_nobody_voted_on() -> None:  # 8/911 A4, 10/145 A2
    pdf = (
        "A. Pozměňovací návrhy obsažené v usnesení garančního výboru pro sociální politiku č. 9\n"
        "A1. V čl. I bod 5 zní:\nA2. V čl. I bod 6 zní:\nA3. V čl. I bod 7 zní:\n"
    )
    assert _merged(pdf, "A1", "A3") == {"A1": 1, "A2": 0, "A3": 2}
    assert _merged(pdf, "A") == {"A": 1}


def test_label_without_a_space_after_it() -> None:  # 8/922 C13, 9/488 C3
    pdf = "C. Poslanec Vojtěch Munzar\nC1.V části první\nC2.Část první\nC.3.(SD 3114)\ntext\n"
    assert _merged(pdf, "C1") == {"C1": 1, "C2": 0, "C3": 0}


def test_part_of_the_document_keeps_its_letter() -> None:  # 8/992/459
    pdf = "A. Poslanec Kamal Farhan\nA8. V čl. I bod 5\nF. Poslanec Vlastimil Válek\nF7. V čl. I\n"
    votes = [
        AmendmentVote(letter="A", vote_number=1),
        AmendmentVote(letter="A8", vote_number=2, submitter_names=["Válka"]),
    ]
    bill = BillAmendmentData(period=8, schuze=1, bod=1, ct=992, amendments=votes)
    _merge_pdf_and_steno([bill], {992: parse_amendment_pdf(pdf)})
    assert {a.letter: a.vote_number for a in bill.amendments} == {"A": 1, "A8": 2, "F": 0}


def test_part_with_points_is_listed_once() -> None:  # 9/491 D2.2, 9/861 S7
    pdf = "D. Poslanec Pavel Blažek\nSD 11\nD1.\ntext\nSD 12\nD2.1\ntext\nD2.2\ntext\n"
    assert _merged(pdf, "D1", "D2.1") == {"D1": 1, "D2.1": 2, "D2.2": 0}
    assert _merged(pdf, "D1", "D2") == {"D1": 1, "D2": 2}


def test_numbers_by_order_the_house_does_not_use() -> None:  # 8/514 G: "G1 až G10", "G11"
    pdf = "G. Poslankyně Dana Balcarová\nSD 4966\ntext\nSD 4967\ntext\n"
    assert _merged(pdf, "G11", by_order=True) == {"G11": 1}
    assert _merged(pdf, "G2", by_order=True) == {"G1": 0, "G2": 1}


def test_letter_voted_on_just_before() -> None:  # 8/514/56
    votes = _parse(
        "Návrh H8.",
        "Pan poslanec řekl: zpochybňuji hlasování. Nehlasuje se. Jako poslední jsme hlasovali "
        "paní kolegyni Jarošovou H8, a teď nastupuje hlasování paní kolegyně Jarošové H3.",
    )
    assert [v.letter for v in votes] == ["H8", "H3"]


def test_letters_asked_for_after_a_document_number() -> None:  # 8/911/6, 8/911/7
    votes = _parse(
        "Nyní hlasování tři o F8551, návrh kolegy Juchelky vztahující se k usnesení, body A4 a A5. "
        "Tady vás upozorním, že v rámci změny procedury zůstává bod C8505. "
        "Jedná se o navýšení odměny pěstouna, její navázání na minimální mzdu, odstupňování výše "
        "odměny pro pěstouny na přechodnou dobu podle počtu svěřených dětí a jejich zdravotního "
        "stavu. Dále úprava nového příspěvku při pěstounské péči pro nezprostředkované pěstouny.",
        "Je to hlasování pod bodem čtyři pod bodem F8551, hlasování o A6, A7 a A9.",
        documents=DOCUMENTS,
    )
    assert [_letters(v) for v in votes] == [["F2"], ["A6", "A7", "A9"]]


def test_rest_of_a_range_after_the_parts_voted_apart() -> None:  # 9/289/179
    votes = _parse(
        "Návrh A2.",
        "Návrh A4.",
        "K hlasování o bodech A(1) až 5 kromě těch dvou vyjmutých bodů, jde o návrhy výboru.",
    )
    assert _letters(votes[2]) == ["A1", "A3", "A5"]


def test_void_vote_next_to_another_void_one() -> None:  # 8/509/22, 21 is void in the open data
    steno = (
        "Hlasování číslo 21, přihlášeno 189, pro 187, proti nikdo. Návrh byl přijat. Zahajuji "
        "hlasování o zamítnutí. Pardon, označím tohle hlasování za zmatečné. Zahajuji hlasování. "
        "Hlasování číslo 23, přihlášeno 189, pro 86, proti 102. Návrh nebyl přijat. "
    )
    assert void_votes(steno, frozenset({21, 22, 23})) == {22}


def test_vote_of_another_submitter_leaves_no_doubt_across_sittings() -> None:  # 8/509/68
    (vote,) = _parse("Posledním je návrh opět pana Tomáše Martínka, ruší § 59 zákona.")
    assert (vote.letter, vote.submitter_names) == ("", ["Martínka"])
    rows = [
        AmendmentVote(letter="O5", vote_number=0, amendment_text="O. Poslanec Tomáš Martínek"),
        AmendmentVote(letter="P5", vote_number=0, amendment_text="P. Poslanec Vojtěch Munzar"),
    ]
    first = BillAmendmentData(period=8, schuze=36, bod=1, ct=509, amendments=[vote, *rows])
    second = BillAmendmentData(period=8, schuze=35, bod=206, ct=509, amendments=[])
    second.final_vote = AmendmentVote(letter="", vote_number=227, is_final_vote=True)
    join_readings([first, second])
    fates = [
        {x["letter"]: x["fate"] for x in bill_letters(b, frozenset())} for b in (first, second)
    ]
    assert fates == [{"O5": "unknown"}, {"P5": "not_voted"}]


def test_range_with_the_letter_said_once() -> None:  # 9/813/107, 8/1084/394, 8/552/62
    votes = _parse(
        "Nyní budeme hlasovat body A10 až 12, 14 až 15. To se týká autonomní mobility.",
        "Pozměňovací návrhy A1 až 3. Jedná se o upřesnění skladování.",
    )
    assert [_letters(v) for v in votes] == [
        ["A10", "A11", "A12", "A14", "A15"],
        ["A1", "A2", "A3"],
    ]
