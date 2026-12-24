"""Letters withdrawn in the 3rd reading, from the stenographic record.

A withdrawal needs the House's consent, so the rapporteur lists the withdrawn letters
and one vote covers them all: "došlo ke zpětvzetí pozměňovacích návrhů pod písmeny H1
a H2, dále F1, F2, F3 a F4" + "Návrh na zpětvzetí pozměňovacích návrhů byl přijat".
"""

import re

# "B1", "Gg1" (after Z comes Aa)
LETTER = r"[A-Z](?:[a-z](?=\d))?\d{0,2}"
# "B1 až B6", "H1 a H2", "F1, F2, F3 a F4"; "I2.9" is a point of a letter, not a letter
LETTER_LIST = rf"(?-i:{LETTER}(?:(?:,\s*|\s+a\s+|\s+až\s+){LETTER})*\b(?!\.\d))"

# not "Data agend PS (ke stažení)", which is in the footer of every page
_WITHDRAWAL_WORD_RE = re.compile(
    r"zpětvzet|\bstah(?:uji|uje)\b|(?<!\bke )\bstažen[íaoy]?\b|\b(?:beru|bere|bereme|vz(?:ít|at[aoy]?))\s+zpět",
    re.IGNORECASE,
)
# The vote itself: "hlasovali o těchto zpětvzetích", "O zpětvzetí … musíme hlasovat" just
# before the announcement (not "zúžen tím zpětvzetím, o kterém jsme již hlasovali")
_WITHDRAWAL_VOTE_RE = re.compile(
    r"\bo\s+(?:\w+\s+){0,3}(?:zpětvzet|stažení)|\bpro\s+stažení", re.IGNORECASE
)
_FIRST_PERSON_RE = re.compile(r"\b(?:stahuj[ie]|beru\s+zpět)\b.*pozměňovac", re.IGNORECASE)
_VOTE_CONTEXT_CHARS = 600

# "Návrhy E a G byly staženy, takže nyní bychom hlasovali o návrhu F": F was not withdrawn
_VOTED_NEXT_RE = re.compile(
    rf"\bhlas(?:ov|uj)\w*\s+(?:\w+\s+)?o\s+(?:pozměňovac\w+\s+)?návr[hz]\w*\s+"
    rf"(?:pod\s+)?(?:(?:písmen|označen)\w+\s+)*{LETTER_LIST}",
    re.IGNORECASE,
)

# A lone capital counts only after an introducing word
_NAMED_RE = re.compile(rf"(?:písmen\w+|označen\w+|návrh\w*)\s+({LETTER_LIST})", re.IGNORECASE)
_NUMBERED_RE = re.compile(r"\b[A-Z]\d{1,2}(?:\s+až\s+[A-Z]\d{1,2})?\b(?!\.\d)")
SENTENCE_RE = re.compile(r"(?<=[.?!])\s+(?=[A-ZÁČĎÉĚÍŇÓŘŠŤÚŮÝŽ(])")


def split_letters(raw: str) -> list[str]:
    """Letters of a list with ranges expanded: "A, B1 až B3" -> A, B1, B2, B3."""
    out: list[str] = []
    for part in re.split(r"\s+a\s+|,\s*", raw.strip()):
        bounds = re.fullmatch(r"([A-Z][a-z]?)(\d+)\s+až\s+\1(\d+)", part.strip())
        if bounds:
            letter, first, last = bounds.groups()
            out += [f"{letter}{n}" for n in range(int(first), int(last) + 1)]
        else:
            out += re.split(r"\s+až\s+", part.strip()) if part.strip() else []
    return out


def is_withdrawal_vote(before_vote: str, result: str) -> bool:
    """Whether a vote is the House's consent to withdrawals, not a vote on an amendment.

    Args:
        before_vote: Text of the block up to the vote announcement.
        result: Text from the announcement to the result.
    """
    return bool(
        "zpětvzet" in result.lower()
        or _WITHDRAWAL_VOTE_RE.search(before_vote[-_VOTE_CONTEXT_CHARS:])
    )


def withdrawn_letters(text: str) -> list[str]:
    """Letters named in the sentences that speak about a withdrawal, in text order."""
    out: list[str] = []
    previous: list[str] = []
    for sentence in SENTENCE_RE.split(text):
        sentence = _VOTED_NEXT_RE.sub(" ", sentence)
        raws = [*_NAMED_RE.findall(sentence), *_NUMBERED_RE.findall(sentence)]
        letters = [k for raw in raws for k in split_letters(raw)]
        if _WITHDRAWAL_WORD_RE.search(sentence):
            # "Návrh D. Stahuji svůj pozměňovací návrh.": the letter is one sentence back
            named = letters or (previous if _FIRST_PERSON_RE.search(sentence) else [])
            out += [k for k in dict.fromkeys(named) if k not in out]
        previous = letters
    return out
