"""Tests for amendment PDF parser, focusing on multi-submitter parsing."""

from pspcz_analyzer.services.amendments.pdf_parser import (
    _parse_submitter_names,
    parse_amendment_pdf,
)


class TestParseSubmitterNames:
    def test_single_name(self):
        result = _parse_submitter_names("Novák")
        assert result == ["Novák"]

    def test_multi_submitter_poslanec(self):
        """Multiple submitters separated by ', poslanec'."""
        result = _parse_submitter_names("Mračková Vildumetzová, poslanec Novák, poslanec Hora")
        assert result == ["Mračková Vildumetzová", "Novák", "Hora"]

    def test_multi_submitter_mixed_gender(self):
        """Mix of poslanec and poslankyně."""
        result = _parse_submitter_names(
            "Mračková Vildumetzová, poslanec Novák, poslankyně Nová, poslanec Hora"
        )
        assert len(result) == 4
        assert result[0] == "Mračková Vildumetzová"
        assert result[1] == "Novák"
        assert result[2] == "Nová"
        assert result[3] == "Hora"

    def test_conjunction_a_poslanec(self):
        """Conjunction 'a poslanec' between names."""
        result = _parse_submitter_names("Novák a poslanec Hora")
        assert result == ["Novák", "Hora"]

    def test_trailing_punctuation_stripped(self):
        result = _parse_submitter_names("Novák,.")
        assert result == ["Novák"]

    def test_empty_input(self):
        assert _parse_submitter_names("") == []
        assert _parse_submitter_names("  ") == []

    def test_academic_title_stripped(self):
        result = _parse_submitter_names("Mgr. Novák")
        assert result == ["Novák"]

    def test_multi_with_titles(self):
        result = _parse_submitter_names("Ing. Novák, poslanec PhDr. Hora")
        assert result == ["Novák", "Hora"]


class TestParseAmendmentPdfMultiSubmitter:
    def test_multi_submitter_header_parsed(self):
        """Full PDF text with multi-submitter header returns all names."""
        text = (
            "A. Poslankyně Mračková Vildumetzová, poslanec Novák, "
            "poslanec Hora\n"
            "A.1. SD 3327\n"
            "Some amendment text.\n"
        )
        amendments = parse_amendment_pdf(text)
        assert len(amendments) == 1
        amend = amendments[0]
        assert amend.submitter_names == ["Mračková Vildumetzová", "Novák", "Hora"]
        assert amend.submitter_titles == ["Poslankyně"]

    def test_single_submitter_still_works(self):
        """Single submitter header still works correctly."""
        text = "A. Poslanec Jan Novák\nA.1. SD 3327\nSome text.\n"
        amendments = parse_amendment_pdf(text)
        assert len(amendments) == 1
        assert amendments[0].submitter_names == ["Jan Novák"]


def test_committee_letter_is_parsed_in_document_order() -> None:
    """Committee letters (tisk 246/2 layout) are letters too (#103)."""
    text = (
        "A. \nPozměňovací návrhy obsažené v usnesení garančního hospodářského výboru č. 98 \n"
        "1. V čl. I se slova „1 den“ nahrazují slovy „24 hodin“.\n"
        "B. \nPoslanec Jan Papajanovský \nB1. SD 1731 \n1. V názvu zákona ...\n"
        "C. \nPozměňovací návrhy obsažené v usnesení garančního výboru pro veřejnou správu \n"
        "1. Text.\n"
    )
    result = parse_amendment_pdf(text)
    assert [(a.letter, a.submitter_names) for a in result] == [
        ("A", ["Hospodářský výbor"]),
        ("B", ["Jan Papajanovský"]),
        ("C", ["Výbor pro veřejnou správu"]),
    ]
    assert "24 hodin" in result[0].raw_text


def test_notes_after_the_name_are_dropped() -> None:
    assert _parse_submitter_names("Jiří Pospíšil – SD 1273 – PN k usnesení ÚPV") == [
        "Jiří Pospíšil"
    ]
    assert _parse_submitter_names("Kateřina Stojanová (přihlašuje se k PN") == [
        "Kateřina Stojanová"
    ]


def test_documents_and_bare_headers():
    text = (
        "A. \nPoslankyně Jana Nová \nA1. SD 1363 \ntext \n"  # tisk 198
        "B. \nAleš Juchelka \nSD 2067 \nB7. \ntext \nSD 2068 \nB8. \ntext \n"  # tisk 174
        "C. Poslanec Jan Bureš \nC.1 \n(SD 1306) \ntext \n"  # tisk 67
        "I. \nV čl. I se za bod 7 vkládá nový bod 8, který zní: \n"
        "D. Poslanec Radek Koten – SD 475 \ntext \n"
    )
    parsed = parse_amendment_pdf(text)
    assert [p.letter for p in parsed] == ["A", "B", "C", "D"]
    assert parsed[1].submitter_names == ["Aleš Juchelka"]
    assert parsed[1].labels == ["B", "B7", "B8"]
    assert {n: k for p in parsed for n, k in p.documents.items()} == {
        "1363": ["A1"],
        "2067": ["B7"],
        "2068": ["B8"],
        "1306": ["C1"],
        "475": ["D"],
    }


def test_odd_headers_and_roman_parts():
    text = (
        " A \nPoslanec Jiří Havránek \n(SD 3149)k usnesení \n"  # period 9, tisk 488
        "B \n|Poslanec Julius Špičák \n(SD 3117) k usnesení \n"
        "C. Poslanec Marek Benda \nC.I. \nSD 1629 \ntext \nC.II. \nSD 2071 \n"  # period 8, tisk 72
    )
    parsed = parse_amendment_pdf(text)
    assert [p.letter for p in parsed] == ["A", "B", "C"]
    assert parsed[2].labels == ["C", "C1", "C2"]
    assert parsed[2].documents == {"1629": ["C1"], "2071": ["C2"]}


def test_restarted_numbering_counts_on():  # period 9, tisk 696
    text = "".join(f"{k}. Poslanec Jan Novák \ntext \n" for k in "ABJKJK")
    assert [p.letter for p in parse_amendment_pdf(text)] == list("ABCDEF")
