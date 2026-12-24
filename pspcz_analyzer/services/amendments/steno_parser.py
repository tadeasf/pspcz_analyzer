"""Stenographic record parser for amendment vote extraction.

Parses HTML stenographic records from psp.cz to identify which votes
correspond to which amendment letters. Uses validated regex patterns
matching the highly standardized phrases used by the chair/rapporteur.
"""

import re
from dataclasses import dataclass, field
from html import unescape as html_unescape
from itertools import pairwise

import polars as pl
from loguru import logger
from selectolax.parser import HTMLParser

from pspcz_analyzer.models.amendment_models import AmendmentVote
from pspcz_analyzer.services.amendments.steno_withdrawals import (
    LETTER_LIST,
    SENTENCE_RE,
    is_withdrawal_vote,
    split_letters,
    withdrawn_letters,
)
from pspcz_analyzer.services.vote_steno_text import vote_kind

# ── Compiled regex patterns ────────────────────────────────────────────────

# Start of amendment voting section. Czech chairs open the third-reading vote
# several ways – "Přikročíme k hlasování", "Budeme hlasovat", "Zahájíme
# hlasování" – often WITHOUT the "o pozměňovacích návrzích" suffix. Match the
# transition-to-voting verb forms; the suffix is no longer required.
_START_RE = re.compile(
    r"(?:přikročíme|přistoupíme|budeme|zaháj\w+)\s+"
    r"(?:nyní\s+|tedy\s+|teď\s+|nejdříve\s+|k\s+)*"
    r"hlasov\w+",
    re.IGNORECASE | re.DOTALL,
)

# Amendment letter designation. The letters themselves are always capitals: without that,
# "písmenem E, předkladatel" also reads as a letter "P" (#134).
_LETTER_RE = re.compile(
    r"(?:(?:označen[éý]m?|pod)\s+písmenem|(?:pod|s)\s+označením|"
    r"návr[hz]\w*\s+(?:pod\s+)?písmenem?|"
    r"hlas(?:ov|uj)\w*\s+(?:(?:až|nyní|tedy|pouze|jen)\s+)*o\s+(?:(?:pozměňovac\w+\s+)?návr[hz]\w*\s+)?)\s*"
    rf"({LETTER_LIST})",
    re.IGNORECASE,
)

# Fallback letter regex: catches letters after "návrhu/návrh" without "písmenem"
# e.g. "pozměňovací návrh A pan poslanec Nacher", "k pozměňovacímu návrhu C)".
# or "následuje bod C4". The mandatory prefix keeps this from matching stray capitals such as
# a name initial ("poslanec Mgr. A. Novák"); only the trailing context is widened.
_LETTER_FALLBACK_RE = re.compile(
    r"(?:(?:pozměňovac\w+\s+)?návr[hz]|bod)\w*\s+"
    rf"({LETTER_LIST})"
    r"(?:(?<=\d)|\s+pan|\s+posl|\s+koleg|\s*[,.)]|-[a-z]\b|\s+(?:Stanovisko|předložen|který|jež|jenž))",
    re.IGNORECASE,
)

# "F2, Marian Jurečka", "Přejdeme k D1", "budeme hlasovat A5 pod číslem 1485": a numbered
# letter without any introducing word, or a lone one after a word that can only introduce
# it. Only for letters of the amendment document ("dálnice D1" is no letter).
_BARE_LETTER_RE = re.compile(
    rf"(?-i:\b(?=[A-Z](?:[a-z]?\d|-[a-z]\b))({LETTER_LIST}))"
    rf"|\b(?:návrh\w*|návrz\w+|písmen\w+|označen\w+|hlas(?:ov|uj)\w+)\s+({LETTER_LIST})",
    re.IGNORECASE,
)
# the steno's additions: "Bod padesát tři, (návrh) O1, (dokument) 1223"
_ADDED_WORD_RE = re.compile(r"\((návrh|dokument|bod)\)", re.IGNORECASE)

# Committee (výbor) stance – inline: "Stanovisko výboru je doporučující"
_COMMITTEE_INLINE_RE = re.compile(
    r"[Ss]tanovisko\s+(?:garančního\s+)?(?:výboru|zpravodaj\w*)\s+.*?"
    r"(doporučující|nedoporučující|bez\s+stanovisk\w*|kladn\w*|záporn\w*)",
    re.IGNORECASE | re.DOTALL,
)

# Committee stance – parenthesized: "(Zpravodajka: Doporučující.)"
_COMMITTEE_PAREN_RE = re.compile(
    r"(?:[Ss]tanovisko\s+(?:garančního\s+)?(?:výboru|zpravodaj\w*)|"
    r"[Zz]pravodaj\w*)\s*[^(]{0,80}"
    r"\(([^)]+)\)",
    re.IGNORECASE | re.DOTALL,
)

# Proposer stance – dialogue: "Stanovisko předkladatele? (Souhlasné.)"
_PROPOSER_DIALOGUE_RE = re.compile(
    r"(?:předkladatel|navrhovatel|ministr)\w*\??\s*"
    r"\(([^)]+)\)",
    re.IGNORECASE,
)

# Standalone parenthesized stance – "(Souhlas.)" "(Ministr: Nesouhlas.)"
_PAREN_STANCE_RE = re.compile(
    r"\("
    r"(?:(?:Ministr\w*|Ministryně|Navrhovatel\w*|Předkladatel\w*"
    r"|Pan\w?\s+ministr\w*)\s*:\s*)?"
    r"(Souhlas\w*|Nesouhlas\w*|Souhlasn\w*|Nesouhlasn\w*"
    r"|Kladn\w*|Záporn\w*|Neutrální)"
    r"[^)]*\)",
    re.IGNORECASE,
)

# Vote number anchor – "Hlasování číslo N" / "Hlasování (číslo N)" / "č. N".
# Every announced vote carries this regardless of result phrasing; used to COUNT
# announced votes (multi-day detection) independently of whether a result matched.
_VOTE_NUMBER_RE = re.compile(r"[Hh]lasování\s+\(?(?:číslo|č\.)\s*(\d+)")

# Vote result with vote number – allows "Hlasování (číslo N)" paren format.
# The result alternation is broad: beyond bare "Přijato/Zamítnuto" it covers the
# "(ne)byl přijat/zamítnut" and "Konstatuji, že …" phrasings chairs use, so votes
# whose result is announced in a non-standard way still produce a block.
# The gap must not contain another announcement, or a vote would take the next one's result.
_VOTE_RESULT_RE = re.compile(
    r"[Hh]lasování\s+\(?(?:číslo|č\.)\s*(\d+)"
    r"(?:(?!hlasování\s+\(?(?:číslo|č\.)\s*\d).)*?"
    r"(Přijato"
    r"|Zamítnuto"
    # "Návrh (také/rovněž) (ne)byl přijat/zamítnut/schválen", incl. "návrh procedury",
    # "návrh zákona" and "Návrh na zpětvzetí pozměňovacích návrhů"
    r"|[Nn]ávrh\s+(?:také\s+|rovněž\s+)?"
    r"(?:(?:procedury|zákona|na\s+zpětvzetí[^.()]{0,60}?)\s+)?"
    r"(?:byl\s+|nebyl\s+)?(?:přijat|zamítnut|schválen)\w*"
    r"|[Kk]onstatuji[,\s]+že\s+návrh\s+(?:byl\s+|nebyl\s+)?(?:přijat|zamítnut)\w*"
    # Final-passage consent: "s návrhem (zákona) byl vysloven souhlas"
    r"|s\s+návrhem\s+(?:zákona\s+)?(?:byl\s+vysloven\s+souhlas|nebyl\s+vysloven\s+souhlas)"
    # Unanimous tally announced without an explicit result phrase –
    # "pro 171 poslanců, proti žádný" (accepted) / "pro žádný, proti 150"
    # (rejected). Only matches extreme tallies, so votes with an explicit
    # result phrase still resolve via the alternatives above.
    r"|pro\s+\d+(?:\s+poslanc\w*)?\s*,\s*proti\s+(?:žádn\w*|0)"
    r"|pro\s+(?:žádn\w*|0)\s*,\s*proti\s+\d+(?:\s+poslanc\w*)?)",
    re.IGNORECASE | re.DOTALL,
)

# An announced vote whose result is in words the pattern above does not know ("Návrh byl
# tedy zamítnout", "Návrh jsme přijali"). It still ends its block, or its letters would go to
# the next vote; the result then comes from hl_hlasovani (identifier._resolve_vote_ids).
_VOTE_TALLY_RE = re.compile(
    r"[Hh]lasování\s+\(?(?:pořadové\s+)?(?:číslo|č\.)\s*(\d+)([^.?!]*?(?:přihlášen|přítomn)[^.?!]*)",
    re.IGNORECASE,
)

# Final passage vote – "návrh zákona jako celku". The "návrh" prefix is
# REQUIRED: bare "zákon jako celku" appears in debate and in the
# rapporteur's vote-list reading, which must not flag amendment blocks.
_FINAL_VOTE_RE = re.compile(
    r"(?:návrhu?\s+zákona|hlasovat\s+o\s+zákon\w*)\s+jako\s+celku",
    re.IGNORECASE,
)

# The final vote for sure: its resolution or result. "Návrh zákona jako celek" alone is
# also the last item of the procedure the rapporteur reads out.
_FINAL_RESOLUTION_RE = re.compile(
    r"vyslovuje\s+souhlas\s+(?:s\s+)?(?:\w+\s+)?návrhem\s+(?:\w+\s+){0,12}?zákona"
    r"|hlasování\s+o\s+celém\s+návrhu\s+zákona",
    re.IGNORECASE,
)
_FINAL_RESULT_RE = re.compile(
    r"s\s+návrhem\s+zákona\s+(?:byl|nebyl)\s+vysloven\s+souhlas"
    r"|návrh\s+zákona\s+(?:byl|nebyl)\s+(?:schválen|přijat|zamítnut)",
    re.IGNORECASE,
)

# Vote challenge – "zpochybňuji hlasování" (not "nezpochybňuji", said just for the record)
_CHALLENGE_RE = re.compile(
    r"\bzpochybňuji\s+hlasování",
    re.IGNORECASE,
)

# Amendment withdrawal
_WITHDRAWAL_RE = re.compile(
    r"(?:stah(?:uji|uje)|stažen[ío])\s+pozměňovac",
    re.IGNORECASE,
)

# Vote on the voting procedure itself ("hlasovat o protinávrhu" on the order of letters),
# looked for just before the vote announcement
_PROCEDURE_RE = re.compile(
    r"protinávrh\w*\s+(?:na\s+)?(?:hlasovací\s+)?procedur|o\s+návrhu\s+procedury|"
    r"hlasovat\s+o\s+(?:tomto\s+)?protinávrhu|o\s+(?:\w+\s+){0,3}proceduře|"
    r"(?:hlasovací|schvalovat|tuto)\s+proceduru|"
    r"procedurální\w*\s+návrh|"
    r"vrá(?:til\w*|tit|cení)\s+(?:\w+\s+){0,3}do\s+druhého\s+čtení|"
    r"přerušit\s+(?:\w+\s+){0,3}do\s+\d|přerušení\s+(?:jednání|schůze|bodu|projednávání)|"
    r"ukončení\s+rozpravy",
    re.IGNORECASE,
)
# Vote on the objection to a vote ("budeme hlasovat o námitce", "kdo je pro vznesenou
# námitku"); when it passes, the challenged vote is repeated
_OBJECTION_RE = re.compile(
    r"\b(?:o|pro|hlasovat)\s+(?:\w+\s+){0,2}(?:námit|zpochybnění)", re.IGNORECASE
)
_AFTER_OBJECTION_RE = re.compile(
    r"\bznovu\b|\bz?opak|ještě\s+jednou|námitka\s+byla\s+přijata", re.IGNORECASE
)
_PROCEDURE_TAIL_CHARS = 450
_QUESTION_CHARS = 150  # "kdo je pro navrženou proceduru? Zvedne ruku a zmáčkne tlačítko …"

# Letter-less committee amendment: "pozměňovací návrh hospodářského výboru",
# "návrh výboru pro zdravotnictví"
_COMMITTEE_NAME_RE = re.compile(
    r"návrh\w*\s+(\w+(?:ého|ního|ích))\s+výbor\w*|návrh\w*\s+výbor\w*\s+pro\s+(\w+)",
    re.IGNORECASE,
)

# "stal se B2 nehlasovatelný", "B1 a B3 jsou nehlasovatelné", "D2 je tedy tímto nehlasovatelný"
_UNVOTABLE_RE = re.compile(
    r"\b([A-Z]\d*(?:(?:,\s*|\s+a\s+)[A-Z]\d*)*)"
    r"(?:,\s+dokument\s+\d+,)?\s+(?:(?:je|jsou|se\s+stal\w*)\s+)?"
    r"(?:(?:tedy|tím|tímto|proto|již|už|nyní)\s+)*nehlasovateln"
)
# "Tímto se stal nehlasovatelným návrh A6"
_UNVOTABLE_REVERSED_RE = re.compile(
    rf"\bstal\w*\s+(?:se\s+)?nehlasovateln\w+\s+(?:(?:pozměňovací|návrhy?)\s+)+({LETTER_LIST})"
)
# "Je tu návrh C9, o něm se nehlasuje"
_NOT_VOTED_RE = re.compile(
    r"nehlasovateln|\bnehlasuj|hlasovat\s+nebudeme|nebudeme\s+hlasovat|vypořádán", re.IGNORECASE
)

# "Návrh B se tímto stává nehlasovatelný, a proto budeme hlasovat již o návrhu C", "nebudeme
# hlasovat o I a přecházíme k bodu E6", "… se staly nehlasovatelné, takže jdeme na návrh B1"
_VOTE_INSTEAD_RE = re.compile(
    r"\b(?:proto|takže|a)\s+(?=(?:\w+\s+){0,2}"
    r"(?:budeme|bychom|můžeme|hlasujeme|jdeme|přejdeme|přecházíme|posouváme)\b)",
    re.IGNORECASE,
)
# "Vzhledem k tomu, že nebyl přijat návrh N, můžeme hlasovat návrh C": N is only the reason
_REASON_RE = re.compile(
    r"\b(?:(?:protože|jelikož|vzhledem\s+k\s+tomu,?\s+že)\b[^,.]*?"
    r"\b(?:přijat|přijali|schválen|schválili|zamítnut|neprošel)\w*"
    r"|(?:díky\s+)?(?:při|ne|s)*(?:přijetí|schválení)m?\b)[^,.]*,",
    re.IGNORECASE,
)

# "Znovu budeme hlasovat o pozměňovacím návrhu D": the repeated vote replaces the first one
_REPEAT_RE = re.compile(r"\bznovu\s+(?:\w+\s+){0,2}hlas\w+\s+o\b", re.IGNORECASE)

# "Návrh B4, bude-li schválen, je A4 nehlasovatelný": B4 is the subject, A4 is not
_CONDITION_RE = re.compile(
    r"\b(?:bude-li|pokud|v\s+případě|jestliže|když|při\s+(?:přijetí|schválení))\b", re.IGNORECASE
)

# §95 legislative-technical corrections
_LEG_TECH_RE = re.compile(
    r"(?:§\s*95|legislativně[\s-]+technick)",
    re.IGNORECASE,
)

# Submitter name extraction – Pattern A (dominant): letter + genitive name
# e.g. "pozměňovací návrh B1 pana poslance Exnera"
_SUBMITTER_AFTER_LETTER_RE = re.compile(
    r"pozměňovac\w+\s+návrh\w*\s+"
    r"(?:pod\s+)?(?:písmenem?\s+|označen\w+\s+písmenem?\s+)?"
    r"[A-Z]\d?(?:(?:,\s*|\s+a\s+)[A-Z]\d?)*\s+"
    r"(?:pana\s+|paní\s+)?"
    r"(?:poslanc\w+|poslankyně)\s+"
    r"((?:(?:Ing|Mgr|JUDr|MUDr|PhDr|RNDr|doc|prof|Bc|MBA|Ph\.D)\.\s+)*"
    r"[A-ZÁČĎÉĚÍŇÓŘŠŤÚŮÝŽ][a-záčďéěíňóřšťúůýž]+)",
    re.IGNORECASE,
)

# Submitter name extraction – Pattern B: "předloženy" (singular/plural past tense)
# e.g. "předloženy panem poslancem Bauerem B1 až B6"
_SUBMITTER_PREDLOZENY_RE = re.compile(
    r"předložen[ýáy]\s+"
    r"(?:panem\s+|paní\s+)?"
    r"(?:poslancem|poslankyní)\s+"
    r"((?:(?:Ing|Mgr|JUDr|MUDr|PhDr|RNDr|doc|prof|Bc|MBA|Ph\.D)\.\s+)*"
    r"[A-ZÁČĎÉĚÍŇÓŘŠŤÚŮÝŽ][a-záčďéěíňóřšťúůýž]+)",
    re.IGNORECASE,
)

# Submitter name extraction – Pattern D: plural genitive
# e.g. "návrh poslanců Nováka, Horáka a Štěpánka"
_SUBMITTER_PLURAL_RE = re.compile(
    r"(?:návrh\w*|předložen\w*)\s+(?:pan\w+\s+)?"
    r"(?:poslanců|poslankyň)\s+"
    r"((?:[A-ZÁČĎÉĚÍŇÓŘŠŤÚŮÝŽ][a-záčďéěíňóřšťúůýž]+"
    r"(?:,\s*|\s+a\s+)?)+)",
    re.IGNORECASE,
)

# Submitter name extraction – Pattern C: "návrh [pana/paní] [kolegy] poslanc* Name"
# e.g. "návrh pana kolegy poslance Šafránkové"
_SUBMITTER_NAVRH_RE = re.compile(
    r"návrh\w*\s+(?:(?:pod|s)\s+označením\s+\w+\s+|\w\s+)?"
    r"(?:pan\w+\s+)?(?:koleg\w+\s+)?"
    r"(?:poslanc\w+|poslankyně)\s+"
    r"((?:(?:Ing|Mgr|JUDr|MUDr|PhDr|RNDr|doc|prof|Bc|MBA|Ph\.D)\.\s+)*"
    r"(?-i:(?:[A-ZÁČĎÉĚÍŇÓŘŠŤÚŮÝŽ][a-záčďéěíňóřšťúůýž]+\s+)?"
    r"[A-ZÁČĎÉĚÍŇÓŘŠŤÚŮÝŽ][a-záčďéěíňóřšťúůýž]+))",
    re.IGNORECASE,
)


@dataclass
class _ParseBlock:
    """Intermediate representation of a text block between votes."""

    text: str
    letter: str = ""
    committee_stance: str | None = None
    proposer_stance: str | None = None
    vote_number: int | None = None
    result: str = ""
    is_final: bool = False
    is_challenge: bool = False
    is_repeat: bool = False
    is_withdrawal: bool = False
    is_leg_tech: bool = False
    mentions_leg_tech: bool = False
    is_procedure: bool = False
    is_objection: bool = False
    challenged_letter: str = ""
    committee_name: str = ""
    grouped_letters: list[str] = field(default_factory=list)
    withdrawn: list[str] = field(default_factory=list)
    submitter_names: list[str] = field(default_factory=list)


def _clean_html(html: str) -> str:
    """Strip HTML tags, decode entities, normalize whitespace.

    Args:
        html: Raw HTML string from steno page.

    Returns:
        Cleaned plain text.
    """
    text = HTMLParser(html).text(separator=" ", strip=True) or ""
    text = html_unescape(text)
    text = text.replace("\xa0", " ")
    text = re.sub(r"\s+", " ", text)
    return _ADDED_WORD_RE.sub(r"\1", text).strip()


def _count_votes(text: str) -> int:
    """Count announced votes ("Hlasování číslo N") in a text span.

    Args:
        text: Cleaned steno text.

    Returns:
        Number of vote-number anchors found.
    """
    return sum(1 for _ in _VOTE_NUMBER_RE.finditer(text))


def _extract_section(text: str) -> str:
    """Narrow cleaned steno text to the amendment voting section.

    When the start marker is present, slice from it to drop preceding debate
    (reduces noise) – UNLESS voting also happens before the marker, which means
    the bill was voted across multiple days and the first marker belongs to a
    later day. In that case keep the full text so earlier-day votes are not
    discarded. When no marker is present, keep the full text too: block-splitting
    only retains vote-numbered blocks, so a bare-opening voting block still parses.

    Args:
        text: Full cleaned steno text.

    Returns:
        The voting section (sliced) or the full text.
    """
    match = _START_RE.search(text)
    if not match:
        return text
    sliced = text[match.start() :]
    # Votes before the marker (multi-day) → the slice would drop them.
    if _count_votes(text) > _count_votes(sliced):
        return text
    return sliced


def _normalize_result(raw: str) -> str:
    """Map raw Czech result text to a normalized English label.

    Args:
        raw: Raw result string from steno (e.g. "Přijato").

    Returns:
        Normalized result: "accepted", "rejected", or "unknown".
    """
    lower = raw.lower().strip()
    # Rejection phrasings first – some contain the substring "přijat"
    # (e.g. "návrh nebyl přijat"), so they must win over the "přijat" check.
    if (
        "nebyl přijat" in lower
        or "nebyl schválen" in lower
        or "nebyl vysloven" in lower
        or "nepřijat" in lower
        or "zamítnut" in lower
        or "neprošel" in lower
    ):
        return "rejected"
    if "přijat" in lower or "schválen" in lower:
        return "accepted"
    if "nesouhlas" in lower:
        return "rejected"
    if "souhlas" in lower:
        return "accepted"
    # Unanimous tallies announced without an explicit result phrase
    # ("pro 171 poslanců, proti žádný" / "pro žádný, proti 150").
    if re.search(r"proti\s+(?:žádn\w*|0)", lower) and re.search(r"pro\s+\d", lower):
        return "accepted"
    if re.search(r"pro\s+(?:žádn\w*|0)", lower) and re.search(r"proti\s+\d", lower):
        return "rejected"
    return "unknown"


def _split_into_blocks(section: str) -> list[str]:
    """Split the amendment section into blocks at each vote.

    Each block contains the letter introduction, vote number, and result, in
    that order (intro precedes the number, result follows it), so a block maps
    cleanly to one amendment. Splits AFTER each vote result so text following a
    result (the next amendment's introduction) belongs to the next block.

    Args:
        section: The amendment voting section text.

    Returns:
        List of text blocks, each ending at a vote result (or at the vote's tally when
        the result is not recognised).
    """
    matches = list(_VOTE_RESULT_RE.finditer(section))
    with_result = {m.group(1) for m in matches}
    matches += [m for m in _VOTE_TALLY_RE.finditer(section) if m.group(1) not in with_result]
    matches.sort(key=lambda m: m.start())
    if not matches:
        return [section] if section.strip() else []

    blocks: list[str] = []
    start = 0
    for m in matches:
        end = m.end()
        block = section[start:end].strip()
        if block:
            blocks.append(block)
        start = end

    # Trailing text after last vote (e.g. withdrawal announcements)
    if start < len(section):
        trailing = section[start:].strip()
        if trailing:
            blocks.append(trailing)

    return blocks


def _normalize_paren_stance(raw: str) -> str | None:
    """Classify parenthesized stance text into a normalized key.

    Args:
        raw: Raw text from inside parentheses, e.g. "Ministr: Souhlasné."

    Returns:
        Normalized stance key or None if unrecognizable.
    """
    lower = raw.lower().strip()
    if "nesouhlas" in lower or "nesouhlasn" in lower:
        return "nesouhlas"
    if "souhlas" in lower or "souhlasn" in lower or "souhlasím" in lower:
        return "souhlas"
    if "nedoporuč" in lower:
        return "nedoporucujici"
    if "doporuč" in lower:
        return "doporucujici"
    if "bez stanovis" in lower:
        return "bez_stanoviska"
    if "neutrální" in lower:
        return "neutralni"
    if "kladn" in lower:
        return "souhlas"
    if "záporn" in lower:
        return "nesouhlas"
    return None


def _without_unvotable(sentence: str) -> str:
    """A sentence without its part on letters that cannot be voted (any more)."""
    if not (excluded := _NOT_VOTED_RE.search(sentence)):
        return sentence
    _, *instead = _VOTE_INSTEAD_RE.split(sentence, maxsplit=1)
    if instead and (rest := _without_unvotable(instead[0])):
        return rest
    condition = _CONDITION_RE.search(sentence)
    return sentence[: min(condition.start(), excluded.start())] if condition else ""


def _votable_text(block_text: str) -> str:
    """The sentences of a block that can name the subject of its vote."""
    out: list[str] = []
    for sentence in SENTENCE_RE.split(block_text):
        if (
            out
            and _NOT_VOTED_RE.search(sentence)
            and not _CONDITION_RE.search(sentence)
            and not re.search(rf"\b{LETTER_LIST}", sentence)
        ):
            out[-1] = ""  # "Návrh C4 kolegyně Ožanové. Stal se nehlasovatelný."
        out.append(_REASON_RE.sub(" ", _without_unvotable(sentence)))
    return " ".join(out)


def _is_known(letter: str, known: frozenset[str]) -> bool:
    """Whether a letter, its numbered parts or its whole is in the amendment document."""
    base = letter.rstrip("0123456789")
    return any(k in (letter, base) or k.rstrip("0123456789") == letter for k in known)


def _block_letters(
    block_text: str,
    withdrawn: list[str],
    voted: frozenset[str] = frozenset(),
    known: frozenset[str] = frozenset(),
) -> tuple[str, list[str]]:
    """The letter (and letters grouped with it) a block's vote is about.

    Sentences on what cannot be voted ("D2 je tedy tímto nehlasovatelný. A budeme se
    dále zabývat … D1"), withdrawn letters and, when another letter is named, letters
    already voted on ("Protože nebyl přijat návrh A, …") are not the subject of the vote.

    Args:
        block_text: Text of one block from the steno section.
        withdrawn: Letters the block says were withdrawn.
        voted: Letters of the votes before this block.
        known: Letters of the amendment document, looked for also without an introducing word.

    Returns:
        Tuple of (primary letter or "", grouped letters).
    """
    votable = _votable_text(block_text)
    withdrawn = [*withdrawn, *_unvotable_letters(block_text)]
    named = [
        [k for k in split_letters(m.group(1)) if k not in withdrawn]
        for pattern in (_LETTER_RE, _LETTER_FALLBACK_RE)
        for m in pattern.finditer(votable)
    ]
    bare = [
        [k for k in split_letters(m.group(1) or m.group(2)) if k not in withdrawn]
        for m in _BARE_LETTER_RE.finditer(votable)
    ]
    named = [letters for letters in named if letters]
    bare = [letters for letters in bare if letters and _is_known(letters[0], known)]
    open_letters = (x for x in [*named, *bare] if x[0] not in voted)
    letters = next(open_letters, named[0] if named else [""])
    return letters[0], letters[1:]


def _parse_block(
    block_text: str, voted: frozenset[str] = frozenset(), known: frozenset[str] = frozenset()
) -> _ParseBlock:
    """Parse a single text block into a _ParseBlock.

    Args:
        block_text: Text of one block from the steno section.
        voted: Letters of the votes before this block.
        known: Letters of the amendment document.

    Returns:
        Parsed block with extracted fields.
    """
    pb = _ParseBlock(text=block_text)

    pb.is_challenge = bool(_CHALLENGE_RE.search(block_text))
    pb.withdrawn = withdrawn_letters(block_text)
    if repeat := _REPEAT_RE.search(block_text):
        pb.letter, pb.grouped_letters = _block_letters(
            block_text[repeat.start() :], pb.withdrawn, known=known
        )
        pb.is_repeat = bool(pb.letter)
    if not pb.letter:
        pb.letter, pb.grouped_letters = _block_letters(
            block_text, pb.withdrawn, frozenset() if pb.is_challenge or repeat else voted, known
        )

    # ── Committee stance ──────────────────────────────────────────────────
    # Try inline pattern first: "Stanovisko výboru je doporučující"
    comm_match = _COMMITTEE_INLINE_RE.search(block_text)
    if comm_match:
        raw_committee = comm_match.group(1).strip().lower()
        match raw_committee:
            case s if "nedoporuč" in s:
                pb.committee_stance = "nedoporucujici"
            case s if "doporuč" in s:
                pb.committee_stance = "doporucujici"
            case s if "bez" in s:
                pb.committee_stance = "bez_stanoviska"
            case s if "kladn" in s:
                pb.committee_stance = "doporucujici"
            case s if "záporn" in s:
                pb.committee_stance = "nedoporucujici"
            case _:
                pb.committee_stance = raw_committee

    # Fall back to parenthesized: "(Zpravodajka: Doporučující.)"
    if pb.committee_stance is None:
        comm_paren = _COMMITTEE_PAREN_RE.search(block_text)
        if comm_paren:
            stance = _normalize_paren_stance(comm_paren.group(1))
            if stance:
                pb.committee_stance = stance

    # ── Proposer stance ───────────────────────────────────────────────────
    # Try dialogue pattern: "předkladatele? (Souhlasné.)"
    prop_match = _PROPOSER_DIALOGUE_RE.search(block_text)
    if prop_match:
        stance = _normalize_paren_stance(prop_match.group(1))
        if stance:
            pb.proposer_stance = stance

    # Fall back to standalone parenthesized stance: "(Souhlas.)" "(Ministr: Nesouhlas.)"
    if pb.proposer_stance is None:
        for paren_match in _PAREN_STANCE_RE.finditer(block_text):
            # Skip if this match overlaps with the committee paren match
            stance = _normalize_paren_stance(paren_match.group(1))
            if stance and stance not in (
                "doporucujici",
                "nedoporucujici",
                "bez_stanoviska",
            ):
                pb.proposer_stance = stance
                break

    # ── Vote result ───────────────────────────────────────────────────────
    result_match = _VOTE_RESULT_RE.search(block_text) or _VOTE_TALLY_RE.search(block_text)
    if result_match:
        pb.vote_number = int(result_match.group(1))
        pb.result = _normalize_result(result_match.group(2))

    # Final vote and vote on the procedure or on withdrawals: the letters named before it
    # ("jelikož jsme schválili návrh A", the proposed order) are not its subject
    tail = block_text[: result_match.start()] if result_match else block_text
    consent = result_match is not None and is_withdrawal_vote(tail, result_match.group(0))
    question = tail[-_PROCEDURE_TAIL_CHARS:]
    kind = vote_kind(question)
    pb.is_objection = kind in ("objection", "challenge") and bool(_OBJECTION_RE.search(question))
    procedure = (
        consent
        or pb.is_objection
        or (kind == "procedural" and "procedur" in question[-_QUESTION_CHARS:])
        or bool(_PROCEDURE_RE.search(question))
    )
    pb.is_final = bool(
        _FINAL_RESOLUTION_RE.search(tail)
        # only in the result: at the start of a block it still comments on the previous vote
        or (result_match and _FINAL_RESULT_RE.search(result_match.group(0)))
        or (not procedure and _FINAL_VOTE_RE.search(tail))
    )
    pb.is_procedure = procedure and not pb.is_final
    if pb.is_objection:
        pb.is_challenge = False
        pb.challenged_letter = pb.letter if pb.letter in voted else ""
    if pb.is_final or pb.is_procedure:
        pb.letter, pb.grouped_letters = "", []
    elif not pb.letter and (cm := _COMMITTEE_NAME_RE.search(tail[-_PROCEDURE_TAIL_CHARS * 2 :])):
        pb.committee_name = (cm.group(1) or cm.group(2)).lower()

    # Withdrawal
    pb.is_withdrawal = bool(_WITHDRAWAL_RE.search(block_text))

    # Legislative-technical; a vote on a letter may just mention such a fix (_demote_leg_tech)
    pb.mentions_leg_tech = bool(_LEG_TECH_RE.search(block_text))
    pb.is_leg_tech = not pb.letter and pb.mentions_leg_tech

    # ── Submitter names ───────────────────────────────────────────────────
    # Try Pattern A: letter + genitive (most specific)
    submitter_matches = _SUBMITTER_AFTER_LETTER_RE.findall(block_text)
    if submitter_matches:
        pb.submitter_names = [m.strip() for m in submitter_matches]
    else:
        # Try Pattern C: "návrh [pan*] poslanc* Name" (broader)
        submitter_matches = _SUBMITTER_NAVRH_RE.findall(block_text)
        if submitter_matches:
            pb.submitter_names = [m.strip() for m in submitter_matches]
        else:
            # Try Pattern B: "předložen* poslancem Name" (rare)
            submitter_matches = _SUBMITTER_PREDLOZENY_RE.findall(block_text)
            if submitter_matches:
                pb.submitter_names = [m.strip() for m in submitter_matches]
            else:
                # Try Pattern D: plural "poslanců/poslankyň Name1, Name2 a Name3"
                plural_match = _SUBMITTER_PLURAL_RE.search(block_text)
                if plural_match:
                    raw_names = plural_match.group(1)
                    parts = re.split(r",\s*|\s+a\s+", raw_names)
                    pb.submitter_names = [p.strip() for p in parts if p.strip()]

    return pb


def _blocks_to_amendments(blocks: list[_ParseBlock]) -> list[AmendmentVote]:
    """Convert parsed blocks into AmendmentVote objects.

    Handles challenges (re-votes) by linking back to the original vote.

    Args:
        blocks: List of parsed blocks.

    Returns:
        List of AmendmentVote objects.
    """
    amendments: list[AmendmentVote] = []
    # Track last vote numbers to detect challenges
    last_vote_number: int | None = None
    last_letter: str = ""

    for block in blocks:
        if block.vote_number is None:
            continue

        is_revote = (block.is_challenge or block.is_repeat) and last_vote_number is not None

        # Only challenges legitimately inherit the previous letter;
        # other blocks with missing letters get "" (cross-validation fills them)
        if block.letter:
            letter = block.letter
        elif block.is_challenge and last_letter and not (block.is_final or block.is_procedure):
            letter = last_letter
        else:
            letter = ""

        amendment = AmendmentVote(
            letter=letter,
            vote_number=block.vote_number,
            result=block.result,
            committee_stance=block.committee_stance,
            proposer_stance=block.proposer_stance,
            is_final_vote=block.is_final,
            is_leg_tech=block.is_leg_tech,
            is_procedure=block.is_procedure,
            match_source="letter" if letter else "",
            is_revote=is_revote,
            original_vote_number=last_vote_number if is_revote else None,
            grouped_with=block.grouped_letters,
            submitter_names=block.submitter_names
            or ([f"{block.committee_name} výbor"] if block.committee_name else []),
        )

        amendments.append(amendment)
        if not block.is_procedure:
            last_vote_number = block.vote_number
        if block.letter:
            last_letter = block.letter

    return amendments


def _demote_leg_tech(blocks: list[_ParseBlock], unvotable: set[str]) -> None:
    """Votes on a legislative-technical fix of a letter are not the vote on that letter.

    "Legislativně technické úpravy k návrhu B1" comes before the vote on B1 itself, or B1
    turns out unvotable later.

    Args:
        blocks: Parsed blocks, mutated in place.
        unvotable: Letters the steno calls unvotable.
    """
    own_vote = {b.letter for b in blocks if b.letter and not b.mentions_leg_tech}
    for b in blocks:
        if b.letter and b.mentions_leg_tech and b.letter in own_vote | unvotable:
            b.letter, b.grouped_letters, b.is_leg_tech = "", [], True


def _link_repeated_votes(blocks: list[_ParseBlock]) -> None:
    """Mark the vote repeated after a passed objection, with the challenged letter if it names none.

    Args:
        blocks: Parsed blocks, mutated in place.
    """
    for objection, b in pairwise(blocks):
        if objection.is_objection and _AFTER_OBJECTION_RE.search(b.text) and not b.is_procedure:
            b.is_challenge = True
            if not b.is_final:
                b.letter = b.letter or objection.challenged_letter


def _voted_letters(amendments: list[AmendmentVote]) -> set[str]:
    """Letters some vote was about."""
    return {
        k.upper()
        for a in amendments
        if a.vote_number and not a.is_procedure
        for k in [a.letter, *a.grouped_with]
        if k
    }


def _withdrawn_entries(
    blocks: list[_ParseBlock], amendments: list[AmendmentVote]
) -> list[AmendmentVote]:
    """Letters withdrawn before the vote, one unvoted entry each.

    Args:
        blocks: Parsed blocks of the voting section.
        amendments: Entries made from the vote blocks.

    Returns:
        Entries (``vote_number=0``, ``is_withdrawn``) of letters nobody voted on; "A" is
        no letter of its own when A1, A2 … are.
    """
    voted = _voted_letters(amendments)
    letters = list(dict.fromkeys(k for b in blocks for k in b.withdrawn if k not in voted))
    known = voted.union(letters)
    return [
        AmendmentVote(letter=k, vote_number=0, is_withdrawn=True)
        for k in letters
        if not any(other != k and other.startswith(k) for other in known)
    ]


def _unvotable_letters(text: str) -> list[str]:
    """Letters the steno calls unvotable: "stal se B2 nehlasovatelný".

    Args:
        text: Text of the bill's own vote blocks.

    Returns:
        Unique letters in text order.
    """
    # "V případě schválení C10 je I nehlasovatelný" says nothing yet
    facts = [s for s in SENTENCE_RE.split(text) if not _CONDITION_RE.search(s)]
    patterns = (_UNVOTABLE_RE, _UNVOTABLE_REVERSED_RE)
    raws = [m.group(1) for s in facts for p in patterns for m in p.finditer(s)]
    return list(dict.fromkeys(k for raw in raws for k in split_letters(raw)))


def parse_steno_amendments(
    html: str,
    period: int = 0,
    schuze: int = 0,
    bod: int = 0,
    foreign_votes: frozenset[int] = frozenset(),
    known_letters: frozenset[str] = frozenset(),
) -> tuple[list[AmendmentVote], float, list[str]]:
    """Parse a stenographic record HTML page for amendment votes.

    Args:
        html: Raw HTML of the stenographic record page.
        period: Electoral period (for logging).
        schuze: Session number (for logging).
        bod: Agenda item number (for logging).
        foreign_votes: Vote numbers of the sitting that belong to other agenda items.
            Steno pages are shared, so the neighbour's votes and withdrawals are in the text.
        known_letters: Letters of the bill's amendment document.

    Returns:
        Tuple of (amendments, confidence, warnings).
    """
    warnings: list[str] = []
    confidence = 1.0

    # Clean HTML
    text = _clean_html(html)

    # Narrow to the voting section. A missing start marker is no longer fatal:
    # _extract_section falls back to the full text and we lower confidence.
    marker = _START_RE.search(text)
    if not marker:
        warnings.append("No explicit amendment-voting start marker; parsed full bod text")
        confidence -= 0.1
    elif _count_votes(text) > _count_votes(text[marker.start() :]):
        # Marker present but votes also precede it → multi-day voting.
        warnings.append("Multi-day voting detected; parsed full bod text")
        confidence -= 0.05
    section = _extract_section(text)

    # Split into blocks – no vote-numbered blocks means genuinely no votes here.
    raw_blocks = _split_into_blocks(section)
    if not raw_blocks:
        warnings.append("No vote blocks found in steno text")
        confidence -= 0.2
        logger.debug(
            "No vote blocks found in steno for period={} schuze={} bod={}",
            period,
            schuze,
            bod,
        )
        return [], max(0.0, confidence), warnings

    # Parse each block
    parsed_blocks: list[_ParseBlock] = []
    voted: set[str] = set()
    for raw in raw_blocks:
        block = _parse_block(raw, frozenset(voted), known_letters)
        if block.vote_number in foreign_votes:
            continue
        parsed_blocks.append(block)
        voted.update(k for k in [block.letter, *block.grouped_letters] if k)

    _link_repeated_votes(parsed_blocks)

    # Count blocks without vote numbers (unmatched)
    unmatched = sum(1 for b in parsed_blocks if b.vote_number is None and not b.is_withdrawal)
    if unmatched > 0:
        confidence -= 0.1 * min(unmatched, 3)
        warnings.append(f"{unmatched} block(s) without vote numbers")

    # Count blocks without letter designations
    no_letter = sum(
        1
        for b in parsed_blocks
        if not b.letter and b.vote_number is not None and not b.is_final and not b.is_procedure
    )
    if no_letter > 0:
        confidence -= 0.05 * min(no_letter, 3)
        warnings.append(f"{no_letter} vote(s) without amendment letter")

    # Convert to amendments
    # Text after the final vote is already the next agenda item
    finals = [i for i, b in enumerate(parsed_blocks) if b.is_final]
    own = parsed_blocks[: finals[-1] + 1] if finals else parsed_blocks
    unvotable = _unvotable_letters(" ".join(b.text for b in own))
    _demote_leg_tech(parsed_blocks, set(unvotable))
    amendments = _blocks_to_amendments(parsed_blocks)
    voted_on = _voted_letters(amendments)
    withdrawn = _withdrawn_entries(own, amendments)
    amendments += [
        AmendmentVote(letter=k, vote_number=0, is_unvotable=True)
        for k in unvotable
        if k not in voted_on
    ]
    amendments += [a for a in withdrawn if a.letter not in unvotable]

    confidence = max(0.0, min(1.0, confidence))

    logger.debug(
        "Parsed {} amendments from steno period={} schuze={} bod={} (confidence={:.2f})",
        len(amendments),
        period,
        schuze,
        bod,
        confidence,
    )

    return amendments, confidence, warnings


# ── Cross-validation against official vote data ─────────────────────────────

# Extract amendment letter from official vote titles (nazev_dlouhy)
# e.g. "pozm. navrh A posl. Nachera" → "A"
_VOTE_TITLE_LETTER_RE = re.compile(
    r"pozm\w*\.?\s+n[aá]vrh\w*\s+((?-i:[A-Z])\d{0,2})\b",
    re.IGNORECASE,
)

# Detect final passage vote from title
_VOTE_TITLE_FINAL_RE = re.compile(
    r"jako\s+celku",
    re.IGNORECASE,
)

# Detect procedure vote from title
_VOTE_TITLE_PROCEDURE_RE = re.compile(
    r"procedur|postup",
    re.IGNORECASE,
)


def _extract_letter_from_vote_title(title: str) -> str:
    """Extract amendment letter from official vote title.

    Args:
        title: The nazev_dlouhy field from the votes DataFrame.

    Returns:
        Amendment letter (e.g. "A", "B1") or "" if not found.
    """
    m = _VOTE_TITLE_LETTER_RE.search(title)
    return m.group(1) if m else ""


def cross_validate_amendments(
    amendments: list[AmendmentVote],
    schuze_votes: pl.DataFrame,
    schuze: int,
    bod: int,
) -> tuple[list[AmendmentVote], list[str]]:
    """Cross-validate parser output against official vote data.

    Uses the nazev_dlouhy column from official votes to:
    1. Fill missing letters on AmendmentVote objects
    2. Detect missed amendments and create minimal entries
    3. Detect final votes from title
    4. Skip procedure votes

    Args:
        amendments: List of parsed AmendmentVote objects.
        schuze_votes: Votes DataFrame filtered to this schuze.
        schuze: Session number (for logging).
        bod: Agenda item number (for logging).

    Returns:
        Tuple of (corrected amendments, list of warning messages).
    """
    warnings: list[str] = []

    # Build vote_number → title mapping from official data
    vote_titles: dict[int, str] = {}
    if "cislo" in schuze_votes.columns and "nazev_dlouhy" in schuze_votes.columns:
        for row in schuze_votes.iter_rows(named=True):
            cislo = row.get("cislo")
            title = row.get("nazev_dlouhy") or ""
            if cislo is not None:
                vote_titles[int(cislo)] = title

    # Build vote_number → amendment index for quick lookups
    amend_by_vote: dict[int, int] = {}
    for i, a in enumerate(amendments):
        if a.vote_number and a.vote_number > 0:
            amend_by_vote[a.vote_number] = i

    # Pass 1: fill missing letters and detect final votes
    for a in amendments:
        title = vote_titles.get(a.vote_number, "")
        if not title:
            continue

        # Fill missing letter from vote title
        if not a.letter and not a.is_final_vote:
            extracted = _extract_letter_from_vote_title(title)
            if extracted:
                a.letter = extracted
                a.match_source = "vote_title"  # psp.cz's vote title names it, not the steno
                warnings.append(
                    f"Filled letter '{extracted}' from vote title "
                    f"(vote {a.vote_number}, schuze={schuze}, bod={bod})"
                )

        # Detect final vote from title
        if not a.is_final_vote and _VOTE_TITLE_FINAL_RE.search(title):
            a.is_final_vote = True
            warnings.append(f"Detected final vote from title (vote {a.vote_number})")

    # Pass 2: detect missed amendments (official votes with letters not in parser output)
    known_vote_numbers = {a.vote_number for a in amendments if a.vote_number}
    for cislo, title in vote_titles.items():
        if cislo in known_vote_numbers:
            continue

        # Skip procedure votes
        if _VOTE_TITLE_PROCEDURE_RE.search(title):
            continue

        # Check for final vote
        if _VOTE_TITLE_FINAL_RE.search(title):
            continue

        # Check for amendment letter
        letter = _extract_letter_from_vote_title(title)
        if letter:
            amendments.append(
                AmendmentVote(
                    letter=letter,
                    vote_number=cislo,
                    result="",
                )
            )
            warnings.append(
                f"Created missing amendment '{letter}' from official vote "
                f"{cislo} (schuze={schuze}, bod={bod})"
            )

    return amendments, warnings
