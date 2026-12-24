"""Letters withdrawn in the 3rd reading, from the stenographic record.

A withdrawal needs the House's consent, so the rapporteur lists the withdrawn letters
and one vote covers them all: "došlo ke zpětvzetí pozměňovacích návrhů pod písmeny H1
a H2, dále F1, F2, F3 a F4" + "Návrh na zpětvzetí pozměňovacích návrhů byl přijat".
"""

import re
import string

# After Z comes Aa, Bb …
_DOUBLED = [f"{c}{c.lower()}" for c in string.ascii_uppercase]
ALPHABET = [*string.ascii_uppercase, *_DOUBLED]
LETTER_BASE = "|".join([*_DOUBLED, "[A-Z]"])
# "B1", "Cc", "Gg1"
LETTER = rf"(?:{LETTER_BASE})\d{{0,3}}"
# Parts numbered "F.II." in some documents; not after I, V or X, which start a numeral
ROMAN = {"I": 1, "II": 2, "III": 3, "IV": 4, "V": 5, "VI": 6, "VII": 7, "VIII": 8, "IX": 9, "X": 10}
ROMAN_PART = rf"([A-HJ-UWYZ])(\.?)({'|'.join(ROMAN)})"
# "B1 až B6", "H1 a H2", "F1, F2, F3 a F4", "C6 nebo K" (one text twice); "I2.9" is a point of a letter, not a letter
LETTER_LIST = rf"(?-i:{LETTER}(?:(?:,?\s+a\s+|,\s*|\s+nebo\s+|\s+až\s+){LETTER})*\b(?!\.\d))"
# "B7.2 až B7.4", "E2.2, E2.3 a E2.4": parts voted one by one
DOTTED_LIST = r"[A-Z]\d+\.\d+(?:(?:,\s*|\s+a\s+|\s+až\s+)[A-Z]\d+\.\d+)*\b(?!\.\d)"

# not "Data agend PS (ke stažení)", which is in the footer of every page
WITHDRAWAL_WORD_RE = re.compile(
    r"zpětvzet|\bstah(?:uji|uje)\b|\bstáhl\w*|\bstáhnout\b|(?<!\bke )\bstažen(?:ím|[íaoy])?\b|\b(?:beru|bere|bereme|vezmeme|vz(?:ít|at[aoy]?))\s+zpět",
    re.IGNORECASE,
)
# The vote itself: "hlasovali o těchto zpětvzetích", "O zpětvzetí … musíme hlasovat" just
# before the announcement (not "zúžen tím zpětvzetím, o kterém jsme již hlasovali")
_WITHDRAWAL_VOTE_RE = re.compile(
    r"\bo\)?\s+(?:\w+\s+){0,3}(?:zpětvzet|stažení)|\bpro\s+(?:potvrzení\s+tohoto\s+)?stažení|"
    r"\bvezmeme\s+zpět|"
    r"\bhlasování,?\s+(?:(?:bude|je)\s+)?(?:stažení|zpětvzetí)|"
    r"\bnavrženo\b[^.]*\bstáhnout\b|\bse\s+(?:stažením|zpětvzetím)|,\s+stažení\s+pozměňovac|\bnávrh\w*,?\s+(?:tedy\s+)?(?:ke|na)\s+stažení",
    re.IGNORECASE,
)
_FIRST_PERSON_RE = re.compile(r"\b(?:stahuj[ie]|beru\s+zpět)\b.*pozměňovac", re.IGNORECASE)
_VOTE_CONTEXT_CHARS = 600

# "Návrhy E a G byly staženy, takže nyní bychom hlasovali o návrhu F": F was not withdrawn
_VOTED_NEXT_RE = re.compile(
    rf"\bhlas(?:ov|uj)\w*\s+(?:\w+\s+)?o\s+(?:pozměňovac\w+\s+)?návr[hz]\w*\s+"
    rf"(?:pod\s+)?(?:(?:písmen|označen)\w+\s+)*{LETTER_LIST}",
    re.IGNORECASE,
)

# "Návrh B se tímto stává nehlasovatelný, a proto budeme hlasovat již o návrhu C", "C byl
# stažen, tudíž přecházíme k D", "Jelikož návrh H byl stažen, posouváme se k návrhu D",
# "Návrh G stáhl pan kolega Kučera, tudíž následuje návrh L", "je staženo, tedy návrh G6",
# "nehlasujeme bod B, ale jsme u bodu 5, což je C2", "J byl stažen, tak tu máme návrh K"
VOTE_INSTEAD_RE = re.compile(
    r"(?:\b(?:proto|takže|tudíž|čili|a)|,)\s+(?=(?:\w+\s+){0,2}"
    r"(?:budeme|bychom|můžeme|hlasujeme|jdeme|přejdeme|přecházíme|přistupujeme|přistoupíme|"
    r"posouváme|pustíme|přesuneme|přesouváme|pokračujeme|přikročíme|dostáváme|následuje|"
    r"posuneme|přicházíme|tu\s+máme|jsme\s+u|bych\s+přešel)\b)|,\s+tedy\s+(?=návrh)",
    re.IGNORECASE,
)

# "to je návrh E, protože D byl stažen": only D was
_WITHDRAWN_REASON_RE = re.compile(
    r"(?<=, )(?:protože|jelikož|neboť)\b[^.]*?\b(?:stažen|stáhl)\w*", re.IGNORECASE
)

# A lone capital counts only after an introducing word
_NAMED_RE = re.compile(rf"(?:písmen\w+|označen\w+|návrh\w*)\s+({LETTER_LIST})", re.IGNORECASE)
_NUMBERED_RE = re.compile(r"\b[A-Z]\d{1,2}(?:\s+až\s+[A-Z]\d{1,2})?\b(?!\.\d)")
SENTENCE_RE = re.compile(
    r"(?<=[.?!])(?<!\bčl\.)(?<!\bodst\.)(?<!\bč\.)\s+(?=[A-ZÁČĎÉĚÍŇÓŘŠŤÚŮÝŽ(])"
)


def split_letters(raw: str) -> list[str]:
    """Letters of a list with ranges expanded: "A, B1 až B3" -> A, B1, B2, B3."""
    out: list[str] = []
    for part in re.split(r",?\s+(?:a|nebo)\s+|,\s*", raw.strip()):
        bounds = re.fullmatch(r"([A-Z][a-z]?(?:\d+\.)?)(\d+)\s+až\s+\1(\d+)", part.strip())
        if bounds:
            letter, first, last = bounds.groups()
            out += [f"{letter}{n}" for n in range(int(first), int(last) + 1)]
        else:
            out += re.split(r"\s+až\s+", part.strip()) if part.strip() else []
    return out


def named_letters(text: str) -> list[str]:
    """Letters a text names: a lone one only after "písmeno", "označený" or "návrh"."""
    raws = [*_NAMED_RE.findall(text), *_NUMBERED_RE.findall(text)]
    return [k for raw in raws for k in split_letters(raw)]


def is_withdrawal_vote(before_vote: str, result: str) -> int:
    """Whether a vote is the House's consent to withdrawals, not a vote on an amendment.

    Args:
        before_vote: Text of the block up to the vote announcement.
        result: Text from the announcement to the result.

    Returns:
        How many characters before the announcement the consent is asked for (1 when only the
        result says so), 0 for another vote.
    """
    context = before_vote[-_VOTE_CONTEXT_CHARS:]
    asked = list(_WITHDRAWAL_VOTE_RE.finditer(context))
    if "zpětvzet" in result.lower():
        return 1
    return len(context) - asked[-1].start() if asked else 0


def withdrawn_letters(text: str) -> list[str]:
    """Letters named in the sentences that speak about a withdrawal, in text order."""
    out: list[str] = []
    previous: list[str] = []
    for sentence in SENTENCE_RE.split(text):
        first, *instead = VOTE_INSTEAD_RE.split(sentence, maxsplit=1)
        if instead and WITHDRAWAL_WORD_RE.search(first):
            sentence = first
        if reason := _WITHDRAWN_REASON_RE.search(sentence):
            sentence = reason.group(0)
        sentence = _VOTED_NEXT_RE.sub(" ", sentence)
        letters = named_letters(sentence)
        if WITHDRAWAL_WORD_RE.search(sentence):
            # "Návrh D. Stahuji svůj pozměňovací návrh.": the letter is one sentence back
            named = letters or (previous if _FIRST_PERSON_RE.search(sentence) else [])
            out += [k for k in dict.fromkeys(named) if k not in out]
        previous = letters
    return out
