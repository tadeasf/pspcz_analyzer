"""Parse amendment PDF text into structured per-letter amendment data.

Amendment PDFs from psp.cz have a clear structure:
  A. Poslanec Libor Turek
    A.1. SD 3327
    A.2. SD 3328
  B. Poslankyně Jana Nová
    B.1. SD 3330

This parser extracts letter designations, submitter names (in nominative case),
and per-sub-amendment text from extracted PDF text.
"""

import itertools
import re
from dataclasses import dataclass, field

from loguru import logger

from pspcz_analyzer.services.amendments.steno_withdrawals import (
    ALPHABET,
    LETTER_BASE,
    ROMAN,
    ROMAN_PART,
)

# Top-level letter header: "A. Poslanec Jan Novák" or "B. Poslankyně Jana Nová".
# "Poslanci" covers the masculine plural; "Poslankyně" is identical in the
# feminine singular and plural, so it covers both.
_LETTER_HEADER_RE = re.compile(
    rf"^ *({LETTER_BASE})\.?\s+\|?"
    r"(Poslanec|Poslankyně|Poslanci)\s+"
    r"(.+?)$",
    re.MULTILINE,
)

# Sub-amendment of the letter L: "A.1. SD 3327", "A1. SD 3327", "Aa.1 (SD 1236)", "A.1."
# (without SD number for older periods) or "B1." alone on its line
_SUB_AMENDMENT = (
    r"^ *{L}(?:\.\ ?|(?=\d+\.?\s*(?:\(?SD\b|$)))(\d+)(?:\.(?!\d)|(?=\s*\(?SD\b)|(?=\s*$))"
    r"[^\S\n]*(?:\(?SD\s+(\d+)\)?)?\s*"
)
# Parts with letters: "A.A. Dohoda o vyživovací povinnosti", "E. A." (the House says "AA")
_LETTERED_PART = r"^ *{L}\. ?([A-Z])\.(?=\s)"
# A section with a resolution to go with the bill, not with an amendment
_RESOLUTION_RE = re.compile(
    r"\s*(?:\(?SD\s+\d+\)?\s*)?návrh\s+doprovodného\s+usnesení", re.IGNORECASE
)
_ROMAN_LABEL_RE = re.compile(rf"^(?= *[A-Z]\.) *{ROMAN_PART}(?=\.?(?:\d+\.?)?\s)", re.MULTILINE)
_SD_RE = re.compile(r"\(?SD\s*(?:č\.\s*)?(\d+)")

# Header without the title: "A. Jan Novák", "B." / "Aleš Juchelka"
_LETTER_HEADER_ALT_RE = re.compile(
    rf"^({LETTER_BASE})\.?\s+"
    r"([A-ZÁČĎÉĚÍŇÓŘŠŤÚŮÝŽ][a-záčďéěíňóřšťúůýž]+(?:\s+[A-ZÁČĎÉĚÍŇÓŘŠŤÚŮÝŽ][a-záčďéěíňóřšťúůýž]+)+)"
    r"\s*$",
    re.MULTILINE,
)


# Committee letter: "A. Pozměňovací návrhy obsažené v usnesení garančního
# hospodářského výboru č. 98" (also "Komplexní (a další) pozměňovací návrh(y)");
# the committee name may wrap onto the next line.
_COMMITTEE_HEADER_RE = re.compile(
    r"^([A-Z])\.?\s+((?:Komplexní\s+(?:a\s+další\s+)?)?[Pp]ozměňovací\s+návrh\w*"
    r"\s+obsažen\w*\s+v\s+usnesení\s+[^\n]*(?:\n[^\n]*)?)",
    re.MULTILINE,
)

# Committee name inside that header, in the genitive: "hospodářského výboru",
# "výboru pro veřejnou správu" ("garančního" is a role, not part of the name).
_COMMITTEE_NAME_RE = re.compile(
    r"(?:(?<!\S)(?!garančního)(\S+(?:ého|ího))\s+)?výboru(\s+pro\s+.+?)?(?=\s+č\.|\s+ze\s|\s*\(|\s*$)",
    re.MULTILINE,
)


@dataclass
class PdfSubAmendment:
    """A single sub-amendment within a letter (e.g. A.1, A.2).

    Attributes:
        label: Sub-amendment label (e.g. "A.1", "A.2").
        sd_number: SD reference number (may be empty for older periods).
        text: Amendment text content.
    """

    label: str
    sd_number: str = ""
    text: str = ""


@dataclass
class PdfAmendment:
    """A top-level amendment letter from the PDF.

    Attributes:
        letter: Letter designation (e.g. "A", "B", "C").
        submitter_names: Submitter names in nominative case (may be multiple).
        submitter_titles: Title prefixes ("Poslanec" / "Poslankyně" / etc.).
        sub_amendments: List of numbered sub-amendments.
        raw_text: Full text block for this letter section.
        labels: The letter and its numbered parts ("B", "B1", "B4.2").
        documents: Sněmovní dokument number -> the letter or numbered parts it became
            ("2068" -> ["B8"]).
    """

    letter: str
    submitter_names: list[str] = field(default_factory=list)
    submitter_titles: list[str] = field(default_factory=list)
    sub_amendments: list[PdfSubAmendment] = field(default_factory=list)
    raw_text: str = ""
    labels: list[str] = field(default_factory=list)
    documents: dict[str, list[str]] = field(default_factory=dict)


_MULTI_SUBMITTER_SPLIT_RE = re.compile(
    r"[,\s]+(?:a\s+)?poslan\w*\s+",
    re.IGNORECASE,
)


def _clean_single_name(name: str) -> str:
    """Clean a single submitter name: strip punctuation, whitespace, titles.

    Args:
        name: Raw single name string.

    Returns:
        Cleaned name string.
    """
    # Drop trailing notes: "Jiří Pospíšil – SD 1273 – PN k usnesení ÚPV",
    # "Kateřina Stojanová (přihlašuje se k PN ...", "Renata Vesecká SD 1582"
    # (hyphenated names have no spaces).
    name = re.split(r"\s+[–-]\s+|\s*\(|\s+SD\s+\d", name)[0]
    name = name.strip().rstrip(",.:;")
    # Remove academic titles
    name = re.sub(
        r"\b(?:Ing|Mgr|JUDr|MUDr|PhDr|RNDr|doc|prof|Bc|MBA|Ph\.D)\.\s*",
        "",
        name,
    )
    return name.strip()


def _parse_submitter_names(raw_name: str) -> list[str]:
    """Parse one or more submitter names from a PDF header string.

    Splits on patterns like ", poslanec ", ", poslankyně ", " a poslanec "
    to extract all names from multi-submitter headers such as:
      "Mračková Vildumetzová, poslanec Novák, poslankyně Nová, poslanec Hora"

    Args:
        raw_name: Raw name string from regex capture.

    Returns:
        List of cleaned submitter name strings.
    """
    raw_name = raw_name.strip().rstrip(",.:;")
    if not raw_name:
        return []

    parts = _MULTI_SUBMITTER_SPLIT_RE.split(raw_name)
    names: list[str] = []
    for part in parts:
        cleaned = _clean_single_name(part)
        if cleaned:
            names.append(cleaned)
    return names


def _parse_sub_amendments(
    letter: str,
    section_text: str,
) -> list[PdfSubAmendment]:
    """Parse sub-amendments (A.1, A.2, ...) within a letter section.

    Args:
        letter: The letter designation (e.g. "A").
        section_text: Text of just this letter's section.

    Returns:
        List of parsed sub-amendments.
    """
    pattern = _LETTERED_PART if _lettered_parts(letter, section_text) else _SUB_AMENDMENT
    matches = list(re.finditer(pattern.format(L=letter), section_text, re.MULTILINE))
    if not matches:
        return []

    subs: list[PdfSubAmendment] = []
    for i, m in enumerate(matches):
        num = m.group(1)
        sd = m.group(2) or "" if pattern is _SUB_AMENDMENT else ""
        label = f"{letter}.{num}"

        # Text runs from end of this match to start of next match (or end)
        start = m.end()
        end = matches[i + 1].start() if i + 1 < len(matches) else len(section_text)
        text = section_text[start:end].strip()

        subs.append(PdfSubAmendment(label=label, sd_number=sd, text=text))

    return subs


def _lettered_parts(letter: str, section_text: str) -> list[str]:
    """Parts of a section numbered by letters: "A.A.", "A.B." -> ["AA", "AB"], else []."""
    found = re.findall(_LETTERED_PART.format(L=letter), section_text, re.MULTILINE)
    in_order = found == ALPHABET[: len(found)] and len(found) > 1
    return [f"{letter}{part}" for part in found] if in_order else []


def _labels_and_documents(letter: str, raw_text: str) -> tuple[list[str], dict[str, list[str]]]:
    """Numbered parts of a section and the part each sněmovní dokument became.

    The number is on the line of the part's label ("B1. SD 1487", "B.1. - SD 1488"), below it ("D.1" /
    "(SD 1306)") or above the parts it holds ("SD 2068" / "B8."). A letter without parts
    has it below its header.

    Args:
        letter: The letter designation (e.g. "B").
        raw_text: Text of the letter's section with its header.

    Returns:
        E.g. (["B", "B7", "B8"], {"2067": ["B7"], "2068": ["B8"]}).
    """
    if lettered := _lettered_parts(letter, raw_text):
        return [letter, *lettered], {}
    # also "B7.V části druhé", "C.3.(SD 3114)" without a space
    part_re = re.compile(rf" *{letter}\.? ?(\d+(?:\.\d+)?)(?:\.(?=[^\W\d]|\()|\.?(?!\S))")
    tokens: list[tuple[int, str, str]] = []  # (line, "part" or "sd", value)
    for i, line in enumerate(raw_text.split("\n")):
        part = part_re.match(line)
        if part:
            tokens.append((i, "part", f"{letter}{part.group(1)}"))
        rest = line[part.end() if part else 0 :]
        # the header line names it after the submitter: "B. Poslanec Radek Koten – SD 475"
        if sd := (_SD_RE.search(rest) if i == 0 else _SD_RE.match(rest.strip(" -–"))):
            tokens.append((i, "sd", sd.group(1)))

    documents: dict[str, list[str]] = {}
    number_first = bool(tokens) and tokens[0][1] == "sd"
    for n, (i, kind, value) in enumerate(tokens):
        if kind != "sd":
            continue
        before = tokens[n - 1] if n else None
        if before and before[1] == "part" and (before[0] == i or not number_first):
            parts = [before[2]]
        else:
            held = itertools.takewhile(lambda t: t[1] == "part", tokens[n + 1 :])
            parts = [t[2] for t in held] if number_first else []
        documents.setdefault(value, parts or [letter])
    labels = [letter, *(value for _, kind, value in tokens if kind == "part")]
    return list(dict.fromkeys(labels)), documents


def number_by_order(pdf: PdfAmendment) -> None:
    """Number the parts of a letter whose document only lists their sněmovní dokumenty.

    "G." / "SD 5685" / "SD 5686" becomes G1, G2 when the House votes on "G3" (8/866).

    Args:
        pdf: Letter of the consolidated amendment document, mutated in place.
    """
    if len(pdf.documents) > 1 and len(pdf.labels) == 1:
        pdf.documents = {n: [f"{pdf.letter}{i}"] for i, n in enumerate(pdf.documents, start=1)}
        pdf.labels += [part for parts in pdf.documents.values() for part in parts]


def _committee_name(header: str) -> str:
    """Committee name in the nominative from a committee letter header.

    Args:
        header: Header text after the letter, e.g. "Pozměňovací návrhy obsažené
            v usnesení garančního hospodářského výboru č. 98".

    Returns:
        E.g. "Hospodářský výbor" or "Výbor pro veřejnou správu"; "Výbor" when
        the name cannot be read.
    """
    m = _COMMITTEE_NAME_RE.search(header)
    if m is None:
        return "Výbor"
    adjective = m.group(1) or ""
    if adjective.endswith("ého"):
        adjective = adjective[:-3] + "ý"
    elif adjective.endswith("ího"):
        adjective = adjective[:-3] + "í"
    rest = " ".join((m.group(2) or "").split())
    name = " ".join(p for p in (adjective, "výbor", rest) if p)
    return name[0].upper() + name[1:]


def _letter_headers(text: str) -> list[tuple[int, int, str, list[str], str]]:
    """All letter headers (MP and committee) in document order.

    Args:
        text: Full PDF text.

    Returns:
        (start, end, letter, submitter names, title) per header.
    """
    headers = [
        (m.start(), m.end(), m.group(1), _parse_submitter_names(m.group(3)), m.group(2))
        for m in _LETTER_HEADER_RE.finditer(text)
    ]
    headers += [
        (m.start(), m.end(), m.group(1), [_committee_name(m.group(2))], "Výbor")
        for m in _COMMITTEE_HEADER_RE.finditer(text)
    ]
    # Without a title anything can look like a header, so only a missing letter in its place
    # of the alphabet counts
    starts = {_order(h[2]): h[0] for h in headers}
    for m in _LETTER_HEADER_ALT_RE.finditer(text) if headers else ():
        key = _order(m.group(1))
        if key not in starts and all((k < key) == (at < m.start()) for k, at in starts.items()):
            starts[key] = m.start()
            headers.append((m.start(), m.end(), m.group(1), _parse_submitter_names(m.group(2)), ""))
    headers.sort()
    if len({h[2] for h in headers}) < len(headers):
        # the numbering restarted in the PDF ("… E, J, K, L, J, K, L"), the House counts on
        headers = [
            (start, end, letter, names, title)
            for (start, end, _, names, title), letter in zip(headers, ALPHABET, strict=False)
        ]
    return headers


def _order(letter: str) -> tuple[int, str]:
    """Sort key of letters: A to Z, then Aa, Bb …"""
    return len(letter), letter


def parse_amendment_pdf(text: str) -> list[PdfAmendment]:
    """Parse extracted amendment PDF text into structured amendments.

    Splits by top-level letter headers (A., B., C., ...) of MPs and committees
    and extracts submitter names and sub-amendment text for each.

    Args:
        text: Raw text extracted from the amendment PDF.

    Returns:
        List of PdfAmendment, one per letter. Returns empty list if
        the text has no parseable structure.
    """
    if not text or not text.strip():
        return []

    # "F.II." -> "F.2.", as the steno parser reads it; "A.I." after "A.H." is a letter (8/138)
    lettered = set(re.findall(r"^ *([A-Z])\. ?H\.(?=\s)", text, re.MULTILINE))
    text = _ROMAN_LABEL_RE.sub(
        lambda m: m[0] if m[1] in lettered else f"{m[1]}{m[2]}{ROMAN[m[3]]}", text
    )
    headers = _letter_headers(text)

    # Fallback to alternative format without title prefix
    if not headers:
        matches = list(_LETTER_HEADER_ALT_RE.finditer(text))
        if matches:
            return _parse_with_alt_headers(text, matches)
        logger.debug("No amendment letter headers found in PDF text ({} chars)", len(text))
        return []

    amendments: list[PdfAmendment] = []

    for i, (start, end, letter, names, title) in enumerate(headers):
        # Section runs from end of header line to start of next header (or end)
        section_end = headers[i + 1][0] if i + 1 < len(headers) else len(text)
        section_text = text[end:section_end]
        raw_text = text[start:section_end].strip()
        if _RESOLUTION_RE.match(section_text):
            continue
        labels, documents = _labels_and_documents(letter, raw_text)

        amendments.append(
            PdfAmendment(
                letter=letter,
                submitter_names=names,
                submitter_titles=[title],
                sub_amendments=_parse_sub_amendments(letter, section_text),
                raw_text=raw_text,
                labels=labels,
                documents=documents,
            )
        )

    logger.debug(
        "Parsed {} amendment letters from PDF ({} chars)",
        len(amendments),
        len(text),
    )
    return amendments


def _parse_with_alt_headers(
    text: str,
    matches: list[re.Match[str]],
) -> list[PdfAmendment]:
    """Parse amendments using alternative header format (no title prefix).

    Args:
        text: Full PDF text.
        matches: Regex matches from _LETTER_HEADER_ALT_RE.

    Returns:
        List of PdfAmendment.
    """
    amendments: list[PdfAmendment] = []

    for i, m in enumerate(matches):
        letter = m.group(1)
        names = _parse_submitter_names(m.group(2))

        section_start = m.end()
        section_end = matches[i + 1].start() if i + 1 < len(matches) else len(text)
        section_text = text[section_start:section_end]
        raw_text = text[m.start() : section_end].strip()

        sub_amendments = _parse_sub_amendments(letter, section_text)
        labels, documents = _labels_and_documents(letter, raw_text)

        amendments.append(
            PdfAmendment(
                letter=letter,
                submitter_names=names,
                sub_amendments=sub_amendments,
                raw_text=raw_text,
                labels=labels,
                documents=documents,
            )
        )

    return amendments
