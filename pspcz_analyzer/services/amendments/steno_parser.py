"""Stenographic record parser for amendment vote extraction.

Parses HTML stenographic records from psp.cz to identify which votes
correspond to which amendment letters. Uses validated regex patterns
matching the highly standardized phrases used by the chair/rapporteur.
"""

import re
from collections import Counter
from dataclasses import dataclass, field
from html import unescape as html_unescape
from itertools import pairwise

import polars as pl
from loguru import logger
from selectolax.parser import HTMLParser

from pspcz_analyzer.models.amendment_models import AmendmentVote
from pspcz_analyzer.services.amendment_letters import surname_stem
from pspcz_analyzer.services.amendments.steno_withdrawals import (
    DOTTED_LIST,
    LETTER,
    LETTER_LIST,
    ROMAN,
    ROMAN_PART,
    SENTENCE_RE,
    VOTE_INSTEAD_RE,
    WITHDRAWAL_WORD_RE,
    is_withdrawal_vote,
    split_letters,
    withdrawn_letters,
)
from pspcz_analyzer.services.vote_steno_text import vote_kind
from pspcz_analyzer.utils.text import strip_diacritics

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
    r"hlas(?:ov|uj)\w*\s+(?:(?:až|nyní|tedy|pouze|jen|bude)\s+)*o\s+(?:(?:pozměňovac\w+\s+)?návr[hz]\w*\s+)?)\s*"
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
# letter without any introducing word (not "část je řešena i v I2"), or a lone one after a word that can only introduce
# it. Only for letters of the amendment document ("dálnice D1" is no letter).
_BARE_LETTER_RE = re.compile(rf"(?<!\bv )\b(?=[A-Z](?:[a-z]?\d|-[a-z]\b)){LETTER_LIST}")
_SHORT_INTRO_RE = re.compile(
    r"\b(?:návrh\w*(?:\s+je(?:\s+bod)?|\s+skupin\w+)?|návrz\w+|písmen\w+|označen\w+(?:\s+jako)?|"
    r"číslem|hlas(?:ov|uj)\w+(?:\s+bod)?|pod\s+body|K\s+bodu|další\s+je|dále(?=\s+[A-Z]\w{0,2}\s+pan)|"
    rf"o\s+části|jsme\s+u|dostáváme\s+se\s+k)\s+({LETTER_LIST})",
    re.IGNORECASE,
)
# "Poslanec Jiří Dolejš : E - kolega Feri, sleva na služby", "Karel Rais : A3. Jde o …"
_LEADING_LETTER_RE = re.compile(rf"(?:^|\s:\s+)({LETTER_LIST})(?:\s+-|\.)\s")
# "Je to identický návrh jako paní kolegyně Válková, A1": A1 is only the comparison
_SAME_AS_RE = re.compile(
    r"\b(?:identick|totožn|stejn|podobn)\w*(?=.*\b(?:jako|se?)\b)", re.IGNORECASE
)
# "byl podán velice podobný návrh C3", "zrušení pozměňujícího návrhu A1", "ani ten návrh A4",
# "k návrhu výboru, který budeme hlasovat pod písmenem A následně", "o úpravu návrhu A7",
# "Je to návrh, který upřesňuje A12", "O pozměňovacím návrhu C2 nebudu hovořit",
# "B2, který byl alternativní k A55, B3, …", "jako poslední jsme hlasovali paní kolegyni
# Jarošovou H8": not what is voted on
_OTHER_LETTER_RE = re.compile(
    rf"\b(?:podobn\w+|zrušení|ani(?:\s+ten)?)\s+(?:pozměň\w+\s+)?návrhu?\s+{LETTER_LIST}|"
    rf"\bjedná\s+se\s+o\s+vypuštění\s+bodu\s+{LETTER_LIST}|"  # 8/76/59
    rf"\b{LETTER}\s+je\s+tím\s+pádem\s+hlasovateln|"  # 8/630/118
    rf"\bkter\w+\s+upřesňuje\s+{LETTER_LIST}|"
    rf"\bO\s+(?:pozměň\w+\s+)?návrhu\s+{LETTER_LIST}\s+nebudu\s+hovořit|"
    rf"\bkterý\s+budeme\s+hlasovat\s+pod\s+písmenem\s+{LETTER_LIST}\s+následně|"
    rf"\bo\s+úpravu\s+(?:pozměň\w+\s+)?návrhu\s+{LETTER_LIST}|\bjiž\s+odsouhlasen\w+\s+{LETTER_LIST}|"
    rf"(?:,\s+kter\w+\s+\w+|\s+-)\s+alternativní\s+k\s+{LETTER}\b|"
    rf"\bposlední\s+jsme\s+hlasovali\s+(?:\w+\s+){{0,3}}{LETTER_LIST}",
    re.IGNORECASE,
)
# "A1 hospodářského výboru a A4 až A10"
_COMMITTEE_IN_LIST_RE = re.compile(rf"(\b{LETTER})\s+\w+ého\s+výboru(?=\s+a\s+{LETTER}\b)")
# "… který jsme diskutovali hodně v rozpravě, C, je to změna § 403"
_INSERTED_LETTER_RE = re.compile(
    rf"\bnávrh\b.*,\s+({LETTER_LIST}),\s+(?:je\s+to|což\s+je|to\s+je)\b"
)
# "Návrhem F1 se ruší …", "V návrhu F1 …" after "budeme hlasovat o návrzích F1, F3 a F4"
_DESCRIBED_RE = re.compile(
    rf"(?:(?:A|V)\s+)?(?:pozměňovací\s+)?(?:návrh(?:em|u)?\s+)?(?-i:({LETTER}))\b", re.IGNORECASE
)
# "Ten K1 je zcela totožný s tím E1, který budeme nyní hlasovat"
_TO_BE_VOTED_RE = re.compile(rf"\b({LETTER_LIST}),\s+kter\w+\s+budeme\s+nyní\s+hlasovat")
# the steno's additions: "Bod padesát tři, (návrh) O1, (dokument) 1223"
_ADDED_WORD_RE = re.compile(r"\((návrh|dokument|bod)\)", re.IGNORECASE)

# "pod písmenem E3 (správně: F3)": the steno corrects the rapporteur
# "to hlasování - správné číslování bylo A41 až A62", said of the vote before
_NUMBERING_FIX_RE = re.compile(rf"to hlasování - správné číslování bylo ({LETTER_LIST})")
_CORRECTED_VOTE_RE = re.compile(r"(?<=lasování číslo )\d+\s+\((?=\d+\))")  # "190 (33)"
# or itself, "F 55 (správně F 5516)"
_CORRECTED_RE = re.compile(
    rf"\b(?:{LETTER}(?:\.\d+)?|[A-Z] \d+)\s*\((?:správně|má být):?\s*"
    rf"({LETTER}(?:\.\d+)?|[A-Z] ?\d+)\)"
)
# "A1 až A18 s výjimkou bodů A2.62 až A2.64, …" is the vote on A, "návrh B kromě B1.5" on B
_EXCEPT_RE = re.compile(
    r"(?:(?<=\b[A-Z])1\s+až\s+[A-Z]\d+)?\s+(?:s\s+výjimkou|kromě|vyjma|bez\s+(?:\w+\s+)?ustanovení)\b.*"
)
# "o bodech A1 až A23 kromě těch pěti vyjmutých bodů": the ones not voted on yet (9/289/179)
_REST_RE = re.compile(rf"\b({LETTER}\s+až\s+{LETTER})\s+kromě\s+těch\b")
# "(Poslankyně Válková: A3 se vynechala.)", "(Je to A12?)"
_REMARK_RE = re.compile(r"\([^():]{3,60}:[^()]*\)|\([^()]*\?\)")
# In "Pozměňovací návrh k pozměňovacímu návrhu D" and "A2 ve znění schváleného bodu L" the
# vote is not on D or L
# "Stanovisko výboru k C2 bylo doporučující", said of another letter than the one voted on
_STANCE_ON_RE = re.compile(rf"\b[Ss]tanovisk\w+\s+(?:\w+\s+){{1,3}}ke?\s+{LETTER_LIST}")
_AMENDED_RE = re.compile(
    rf"\bve\s+znění\s+(?:\w+\s+){{0,2}}(?:bodu|návrhu)\s+{LETTER_LIST}|"
    rf"\bnávrh\w*\s+k\s+(?:pozměňovacímu\s+)?návrhu\s+(?:pod\s+)?(?:písmen\w+\s+)?{LETTER_LIST}"
)
# "A55 až A66 ve znění pozměňovacího návrhu G1" is one vote on all of them (9/410), unlike
# "ve znění přijatého pozměňovacího návrhu B2"
_WITH_AMENDMENT_RE = re.compile(
    rf"\b({LETTER_LIST})\s+ve\s+znění\s+pozměňovacího\s+návrhu\s+({LETTER})\b"
)
# "Ten se však bude hlasovat společně s pozměňovacím návrhem G"
_TOGETHER_RE = re.compile(r"\bspol(?:ečně|u)\s+s\b", re.IGNORECASE)
# "jedním hlasováním návrh H4, dokument 1068; návrh H5, dokument 1239"
_EN_BLOC_RE = re.compile(
    r"\bjedním\s+hlasováním|\ben\s+bloc|\bspolečně\b|\bspolu\s+s\b|\bdohromady\b", re.IGNORECASE
)
# Footer of one steno page and header of the next, in the middle of a lead-in
_PAGE_SEAM_RE = re.compile(
    r"(?:\*\*\*\s+)?Minulý Nahoru Další\s(?:(?!Minulý Nahoru).)*?Nacházíte se:.{0,400}?Minulý Dolů"
    r"(?:\s+Další)?(?:\s+\(\d+\.\d+ hodin\))?(?:\s+\(pokračuje [^)]*\))?"
)
# "dostáváme se k béčku"
_SPOKEN_LETTER_RE = re.compile(r"\b(á|bé|cé|dé)čk(?:o|a|u|em)\b", re.IGNORECASE)
_SPOKEN_LETTERS = {"á": "A", "bé": "B", "cé": "C", "dé": "D"}
# "FII.1" of a letter numbered "F.II." in the amendment document, not "čl. CII"
_ROMAN_PART_RE = re.compile(rf"(?<!čl\. )(?<!článku )(?<!článek )\b{ROMAN_PART}\b")
# "A.2", "(B)2.1" -> "A2", "B2.1"
_LOOSE_LETTER_RE = re.compile(r"(?<![\w.])(?:([A-Z])\.|\(([A-Z])\))(?=\d{1,2}\b)")
_SPLIT_LETTER_RE = re.compile(r"(?<=\baž )([A-Z]) (?=\d{1,3}\b)")  # "B10 až B 18"
# "o pozměňovacích návrzích A, A1 až A11 a návrh A a B, B1 až B2"
_LIST_JOIN_RE = re.compile(rf"(\bnávrzích\s+{LETTER_LIST})\s+a\s+návrh\w*\s+(?=[A-Z]\d*\b)")
# "Sklenáka B1 plus B2", "B8 bod 1 a E2"
_LIST_PLUS_RE = re.compile(rf"\b({LETTER})\s+(?:plus|bod\s+\d\s+a)\s+(?={LETTER}\b)")
# "A(1) až 23", "A10 až 15, 17 až 19 a 21 až 23": only the first number has its letter
_BARE_RANGE_RE = re.compile(
    r"\b([A-Z][a-z]?)\(?(\d+)\)?( až \d{1,3}\b(?:(?:,| a) \d{1,3} až \d{1,3}\b)*)(?!\.\d)"
)
# "N 100 - výroba piva"; other letters start a sentence or are prepositions ("V 10 hodin")
_SPACED_LETTER_RE = re.compile(r"(?<![\w.§])([B-HJLMNPRTX]) (\d{1,3})\b(?!\.\d)")
_DOTTED_RE = re.compile(DOTTED_LIST)
_SHORT_WORD_RE = re.compile(r"\bpísm\.\s*(?=[A-Z])")
# "Návrh P8, sněmovní dokument 2068", "B2 pana ministra pod číslem 1507"
_DOCUMENT_RE = re.compile(
    r"\b(?:(?:dokument\w*|SD|čísl\w+|č\.|tisk\w*|návrh\w*)\s+(?:(?:č\.|čísl\w+)\s+)?"
    # "o pozměňovacím návrhu PN Mihola 7100"
    r"(?:(?<=návrhu )(?:PN\s+)?(?-i:[A-ZÁČĎÉĚÍŇÓŘŠŤÚŮÝŽ][a-záčďéěíňóřšťúůýž]+)\s+)?|(?-i:[A-Z])\s?(?=\d{4}))"
    r"(\d{3,5})\b(?!\s*/|\.\d)",
    re.IGNORECASE,
)

# "Dále pak 2660 Mariana Jurečky", not a year, an act or an amount
_BARE_DOCUMENT_RE = re.compile(
    r"(?<![\d/.,])(?!(?:19|20)\d\d\b)\d{4,5}\b(?!\s*(?:/|Sb|Kč|korun|mili)|\.\d)"
)
_ASKED_PROPOSAL_RE = re.compile(r"\bhlasov\w+\s+o\s+(?=pozměňovac\w+\s+návrh)", re.IGNORECASE)
_ASKED_RE = re.compile(rf"\bhlasov\w+\s+(?:o|bod)\s+({LETTER_LIST})")
# "Konkurenční s tím je J2. Takže teď F5.": also when a part of F5 was voted on before
_NOW_RE = re.compile(rf"\bTakže\s+(?:teď|nyní)\s+({LETTER_LIST})\.")
# "Budeme hlasovat jeden pozměňovací návrh": the letter of a document with a single one
_ONE_AMENDMENT_RE = re.compile(
    r"\bjed(?:en|nom|in[ýé]\w*)\s+(?:\w+\s+)?pozměňovac\w+\s+návrh", re.IGNORECASE
)
# "návrh podaný ve třetím čtení", "o dnes načteném pozměňovacím návrhu"
# (§ 95 allows only small corrections there)
_LATE_RE = re.compile(
    # its text is read out: "návrh pana kolegy Onderky, který zní: Do ustanovení …" (8/910/63)
    r"\bve\s+třetím\s+čtení|\bdnes\s+načten|\bkter\w\s+zní:\s+Do\s+ustanovení",
    re.IGNORECASE,
)
_LONG_LIST = 10
_LETTER_NAMED_RE = re.compile(rf"\b(?:návr[hz]\w*|písmen\w+|označen\w+|bod\w*)\s+{LETTER_LIST}")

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

# "zmatečné Hlasování číslo 7", "(odkaz na hlasování 187)) za zmatečné", "Hlasování číslo 49
# prohlašuji za zmatečné", "hlasování číslo 37 bylo prohlášeno za zmatečné"
_VOID_VOTE_RE = re.compile(
    r"zmatečn\w+\s+hlasování\s+(?:pořadové\s+)?číslo\s+(\d+)"
    r"|hlasování\s+(?:pořadové\s+)?(?:číslo\s+)?(\d+)\)*\s+"
    r"(?:(?:je|bylo|za|jako|prohl\w+|vyhl\w+|považuji|označuji)\s+){1,3}zmatečn",
    re.IGNORECASE,
)
# Started by mistake or stopped: "(Předsedající nedopatřením spouští Hlasování číslo 118.)",
# "Já ukončuji Hlasování číslo 110).", "Zahajuji Hlasování číslo 206. Ptám se, kdo je pro...
# (Námitky.) Pardon, ukončuji hlasování"
_STOPPED_VOTE_RE = re.compile(
    r"(?:nedopatřením\s+spouští|\bukončuji)\s+hlasování\s+číslo\s+(\d+)[).]"
    r"|hlasování\s+číslo\s+(\d+)\.\s+(?:Ptám\s+se,\s+)?kdo\s+je\s+pro\W+(?:\([^)]*\)\W*)?"
    r"Pardon,\s+ukončuji\s+hlasování",
    re.IGNORECASE,
)
# What the chair reads after a vote, in any words
_TALLY_WORD_RE = re.compile(r"přihlášen|přítomn|\bpro\b[^.?!]{0,25}\d", re.IGNORECASE)
_TALLY_WINDOW = 150
_VOTE_START_RE = re.compile(r"\b(?:zahajuji|zahájil\w*)\s+(?:\w+\s+){0,2}hlasování", re.IGNORECASE)

# Vote result with vote number – allows "Hlasování (číslo N)" paren format.
# The result alternation is broad: beyond bare "Přijato/Zamítnuto" it covers the
# "(ne)byl přijat/zamítnut" and "Konstatuji, že …" phrasings chairs use, so votes
# whose result is announced in a non-standard way still produce a block.
# The gap must not contain another announcement, or a vote would take the next one's result.
_VOTE_RESULT_RE = re.compile(
    # A result is announced right away; one further on is a phrase of the next lead-in
    r"[Hh]lasování\s+\(?(?:číslo|č\.)\s*(\d+)"
    # nor another speaker: "Poslankyně X : … nebylo výborem přijato žádné stanovisko" (8/624)
    r"(?:(?!hlasování\s+\(?(?:číslo|č\.)\s*\d|Poslan(?:ec|kyně)\s[^.:]{3,40}\s:).){0,400}?"
    r"((?<!nebylo\s)Přijato"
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
    r"[Hh]lasování\s+\(?(?:pořadové\s+)?(?:číslo|č\.)\s*(\d+)(\.?[^.?!]*?(?:přihlášen|přítomn|účastnilo|vyjádřilo|hlasovalo|\bze\s+\d+\s+pro\b)[^.?!]*)",
    re.IGNORECASE,
)

# Final passage vote – "návrh zákona jako celku". The "návrh" prefix is
# REQUIRED: bare "zákon jako celku" appears in debate and in the
# rapporteur's vote-list reading, which must not flag amendment blocks.
_FINAL_VOTE_RE = re.compile(
    r"(?:návrhu?\s+zákona|hlas(?:ovat|ujeme|ovali)\s+(?:\w+\s+)?o\s+(?:zákon\w*|návrhu))"
    r"\s+jako(?:žto)?(?:\s+o)?\s+celku",
    re.IGNORECASE,
)

_AMENDMENT_READ_RE = re.compile(r"\bPozměňovací\s+návrh\b.{0,60}\bzní\b")

# The final vote for sure: its resolution or result. "Návrh zákona jako celek" alone is
# also the last item of the procedure the rapporteur reads out.
_FINAL_RESOLUTION_RE = re.compile(
    r"vyslovuje\s+souhlas\s+(?:se?\s+)?(?:\w+\s+)?návrhem\s+(?:[^\s.]+\s+){0,60}?zákona"
    r"|hlasování\s+o\s+celém\s+návrhu\s+zákona|\bo\s+závěrečném\s+hlasování",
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
    r"protinávrh\w*\s+(?:na\s+|k\s+)?(?:hlasovací\s+)?procedu[rř]|o\s+návrhu\s+procedury|"
    r"\bo\s+souhlasu\s+Poslanecké\s+sněmovny|"
    r"protinávrh\s+přednesl|o\s+návrhu,\s+který\s+představil\s+pan\s+zpravodaj|"
    r"chybě\s+v\s+proceduře|abychom\s+(?:z?opakovali\s+hlasování|schválili\s+proceduru)|"
    r"souhlas\w*\s+s\s+(?:\w+\s+){0,2}procedurou|otevřen\w*\s+rozprav|"
    r"(?:kdo\s+je\s+pro|\bo\s+návrhu\s+na)\s+zamítnutí|"
    r"hlasovat\s+o\s+(?:\w+\s+){0,2}protinávrhu|o\s+(?:(?!v\s)\w+\s+){0,3}proceduře|"
    r"(?:hlasovací|schvalovat|hlasovat|hlasovali|tedy|tuto|navrženou)\s+proceduru|"
    r"procedurální\w*\s+(?:návrh|hlasování)|"
    # changes of the order of votes (8/1008/54, 8/286/958)
    r"První\s+změna,\s+ta\s+se\s+týká|aby\s+se\s+nejdříve\s+hlasoval|souhlasíme\s+s\s+rozdělením|"
    r"\bo\s+zařazení\s+bodu\s+\d|zamítnutí\s+tohoto\s+zákona,\s+o\s+kterém\s+budeme\s+hlasovat|"
    r"vrá(?:til\w*|tit|cení)\s+(?:\w+\s+){0,3}do\s+druhého\s+čtení|"
    r"schválení\s+procedury|procedur\w*(?:\s+\w+){0,3}\.\s+(?:Dám|Nechám)\s+o\s+n|\brevok\w+|z\s+(?:návrhu\s+)?pořadu\s+(?:\w+\s+)?schůze|"
    r"přeruš(?:it|ili)\s+(?:\w+\s+){0,3}do\s+\d|"
    r"přerušení\s+(?:této\s+|\d+\.\s+)?(?:jednání|schůze|bodu|projednávání)|"
    r"ukončení\s+rozpravy|opakování\s+druhého\s+čtení(?!\s+(?:ne)?byl)",
    re.IGNORECASE,
)
# Votes that are not on an amendment either; words of an amendment's text too, so they count
# only when the lead-in names no letter
_OTHER_MOTION_RE = re.compile(
    r"zamítnutí(?!\s+(?:zákona\s+)?(?:ne)?byl)|doprovodn\w+\s+usnesení(?!\s+(?:ne)?byl)|"
    r"\bnávrh\s+(?:\w+\s+)?zákona\s+se\s+zamítá|\bvzestupn\w+\s+hlasování|"
    r"\bbod\w*\s+(?:s\s+názvem|číslo\s+\d+,|\d+,\s+sněmovní)|další\s+bod:|\bna\s+program|"
    r"nov\w+\s+bod\s+(?-i:[A-ZÁČĎÉĚÍŇÓŘŠŤÚŮÝŽ])|pevn\w+\s+(?:čas|hlasování)|"
    r"pořad\w*\s+(?:\d+\.\s+)?schůze|(?:za|před|pře|vy)řa(?:dit|zen|zuj)\w*|jako\s+(?:\w+\s+)?bod\b|"
    r"přeruš\w+",
    re.IGNORECASE,
)
# Motions on the sitting; nobody asks for stances on them
_SITTING_MOTION_RE = re.compile(
    r"\d+\s+minut|řečnick\w+\s+dob|jednací\s+dob|změn\w+\s+zpravodaj|úprav\w+\s+programu|"
    r"nov\w+\s+bodu?\b|dále\s+nezabýval|odročení|\b(?:v|od|do)\s+\d+(?:[.:]\d+)?\s+hodin|"
    r"po\s+19\.\s+(?:a\s+21\.\s+)?hodině|\bbod\s+v\s+(?:pondělí|úterý|středu|čtvrtek|pátek)",
    re.IGNORECASE,
)
# Vote on the objection to a vote ("budeme hlasovat o námitce", "kdo je pro vznesenou
# námitku"); when it passes, the challenged vote is repeated
_OBJECTION_RE = re.compile(
    r"\b(?:o|pro|hlasovat|uplatněním|souhlasí\s+s)\s+(?:\w+\s+){0,2}(?:námit|zpochyb(?:nění|ňování))|"
    # "hlasovat ohledně toho, zdali zpochybníme hlasování, anebo ne" (9/813), 8/798, 8/1008
    r"\bzda(?:li)?\s+zpochybníme\s+hlasování|\bnávrh\s+na\s+zpochybnění\s+hlasování\.|"
    r"\bo\s+nesouladu\s+s\s+elektronickým\s+zápisem\b[^.]*\brozhodneme\b|"
    r"\brozpor\w*\s+mezi\s+úmyslem\s+poslan|\bkdo\s+souhlasí\s+s\s+opakováním\s+hlasování",
    re.IGNORECASE,
)
# After the objection was voted on: "Námitka byla přijata, opakujeme hlasování o návrhu H2"
_PAST_OBJECTION_RE = re.compile(
    rf"přija|opak|\bznovu\b|pozměňovac|tanovisk|\bnávrh\w*\s+(?-i:{LETTER})\b", re.IGNORECASE
)
# "bod 8 hlasovací procedury", "podle schválené procedury" is no vote on the procedure
_PROCEDURE_STEP_RE = re.compile(
    r"\b(?:schválen(?:é|á|ou)|(?<!abychom )schválili|bod\w*(?:\s+(?:č\.\s*|číslo\s+)?\d+\.?)?)\s+"
    r"(?:\w+\s+)?procedur\w*|\bRozumíme\s+(?:\w+\s+){0,2}proceduře|\btu\s+proceduru\s+změnili|proti\s+(?:\w+\s+)?proceduře\?\s+Souhlas\w+",
    re.IGNORECASE,
)
_PROCEDURE_WORD_RE = re.compile(r"\bprocedur\w*", re.IGNORECASE)
_AFTER_OBJECTION_RE = re.compile(
    r"\bznovu\b|\bz?opak|ještě\s+jednou|námitka\s+byla\s+přijata", re.IGNORECASE
)
_VOTE_LINK_RE = re.compile(r"odkaz\s+na\s+hlasování\s+(\d+)")
_STANCE_WORD_RE = re.compile(
    r"stanovisk|doporuč|souhlas|neutrál|ministr|navrhovatel|předkladatel|kladné|negativn",
    re.IGNORECASE,
)
_PROCEDURE_TAIL_CHARS = 450
# "omlouvá se Bělica Josef celý jednací den – pracovní důvody, …", read before a vote (9/779)
_EXCUSE_RE = re.compile(r"\bomlouvá\s+se\b[^.]*(?:\.\d+[^.]*)*\.")
_QUESTION_CHARS = 150  # "kdo je pro navrženou proceduru? Zvedne ruku a zmáčkne tlačítko …"

# Letter-less committee amendment: "pozměňovací návrh hospodářského výboru",
# "návrh výboru pro zdravotnictví"
_COMMITTEE_NAME_RE = re.compile(
    r"návrh\w*,?\s+(?:obsažen\w+\s+v\s+usnesení\s+|které\s+přijal\s+)?(?:garančního\s+)?"
    r"(?:([\w-]+(?:ého|ního|ích))\s+výbor|výbor\w*\s+pro\s+(\w+)|(výborov(?:ý|ém))\b)",
    re.IGNORECASE,
)

# "A3, J8.2 a L6", not "A9 bod 1", "A20 bez posledního bodu" or "C1 III": only a part fell
_FALLEN = rf"{LETTER}(?:\.\d+)?"
_FALLEN_LIST = rf"{_FALLEN}(?:(?:,\s*|\s+a\s+|\s+až\s+){_FALLEN})*\b(?!\.\d|,?\s+(?:bod\s+\d|bez|[IVX]+|\d+)\b)"
# "stal se B2 nehlasovatelný", "B1 a B3 jsou nehlasovatelné", "D2 je tedy tímto nehlasovatelný"
_UNVOTABLE_RE = re.compile(
    rf"\b({_FALLEN_LIST})"
    # "návrhy D2 a D1 Olgy Richterové se tím staly nehlasovatelné" (9/729)
    r"(?:,\s+dokument\s+\d+,|(?:\s+[A-ZČĎŇŘŠŤŽ][^\W\d]+){2}(?=\s+(?:se|nehlas)))?"
    r"\s+(?:(?:je|jsou|(?:se\s+(?:tím\s+)?)?stal\w*)\s+)?"
    r"(?:(?:tedy|tím(?:\s+pádem)?|tímto|proto|již|už|nyní|další\s+v\s+pořadí|"
    r"přijetím\s+[A-Z]\d*(?:\s+v\s+\w+\s+podobě)?)\s+)*nehlasovateln"
)
# "zmýlil jsem se v tom návrhu E, ten je hlasovatelný" takes it back
_VOTABLE_RE = re.compile(
    rf"\b({LETTER})\b(?:(?!\b[A-Z]\d*\b)[^.]){{0,20}}?\b(?:je|jsou)\s+hlasovateln"
)
# Words up to the letters; after "protože" etc. come other letters
_FILLER = (
    r"(?:\s+(?!přij|schv|odhlas|totož|proto|jelikož|neboť|takže|tudíž|vzhled|stejn|shodn|obsaž|jako|"
    r"bud|můž|hlasuj|hlasovat|jde|a\b)[a-zá-ž]+)"
)
# "Tímto se stal nehlasovatelným návrh A6", "jsou nehlasovatelné návrhy D3 a D4",
# "nebudeme hlasovat pozměňovací návrhy C1 a C6"
_UNVOTABLE_REVERSED_RE = re.compile(
    r"\b(?:(?:je|jsou|st(?:al|aly|alo|ala|ává|ávají))\b[^.:A-Z]{0,30}?\bnehlasovateln\w+|"
    rf"(?:nebudeme|nemůžeme)\s+hlasovat)(?:\s+ty,\s+které|,\s+to\s+znamená)?"
    rf"(?:{_FILLER}|(?:\s+[A-ZČĎŇŘŠŤŽ][^\W\d]{{2,}}){{2}}){{0,7}}\s+({_FALLEN_LIST})"
)
# "F2.3 kolegy Tomáše Kohoutka je nehlasovatelný", "E2.1 a ten se stal nehlasovatelný"
_UNVOTABLE_NAMED_RE = re.compile(
    rf"\b({_FALLEN_LIST})(?:\s+(?:pan[aí]|kolegy(?:ně)?|poslan(?:ce|kyně)|[A-ZČĎŇŘŠŤŽ][^\W\d]{{2,}}))*"
    r"(?:,?\s+(?:ale|a\s+ten|který))?\s+(?:je|jsou|se|není)\s+(?:(?:ale|teď|tedy|tak|stal\w*)\s+)*"
    r"(?:nehlasovateln|nehlasuj|(?<=není )hlasovateln)"
)
# "Je tu návrh C9, o něm se nehlasuje"
_NOT_VOTED_RE = re.compile(
    # not "budeme hlasovat, je však …, vypořádán v hlasování sedm", "budou vypořádány v následujících"
    r"nehlasovateln|není\s+hlasovateln|\bnehlasuj|hlasovat\s+nebude|(?:nebude(?:me)?|nemůžeme|nelze)\s+(?:(?:už|pak)\s+)?hlasovat(?!\s+orienta)"
    r"|^(?!.*\bbudeme\s+hlasovat).*(?<!\bbudou\s)vypořádán[aoy]?\b",
    re.IGNORECASE,
)

# "Nyní hlasujeme bod D, protože ty předchozí jsou nehlasovatelné", "o návrhu F5, vyjma bodu
# F5.21, který je nehlasovatelný"
_PREVIOUS_UNVOTABLE_RE = re.compile(
    r",\s+(?:protože\s+t(?:y|en|o)\s+předchozí|vyjma\s+bodu\s+\S+,\s+který)\s+"
    r"(?:je|jsou)\s+nehlasovateln\w+",
    re.IGNORECASE,
)

# "Vzhledem k tomu, že nebyl přijat návrh N, můžeme hlasovat návrh C": N is only the reason
_REASON_RE = re.compile(
    # "Tady vás upozorním, že v rámci změny procedury zůstává bod C8505" (8/911/6)
    r"\bv\s+rámci\s+změny\s+procedury\s+zůstává\s+bod\b.*|"
    # "Tím jsme se vypořádali se všemi návrhy pod písmenem F a nyní další skupina X19 až X24"
    r"\bvypořádali\s+(?:jsme\s+)?(?:se\s+)?s[e]?\s[^.]*?(?=\ba\s+nyní\b)|"
    r"\bs\s+ohledem\s+na\s+to,?\s+že\b.*?,\s+(?=(?:budeme|můžeme)\b)"
    # "Protože nebyl přijat návrh G8 - 5727, a ani G4 - 5688, budeme hlasovat …"
    r"|\b(?:protože|jelikož|vzhledem\s+k\s+tomu,?\s+že)\s+(?:jsme\s+)?(?:ne)?(?:byl\w*\s+)?"
    r"(?:přijat|přijali|schválen|schválili|zamítnut)\w*\b[^.]*?,\s+(?=(?:tak(?:že)?\s+|proto\s+)?"
    r"(?:nyní\s+)?(?:budeme|můžeme|hlasujeme)\b)"
    # "Nebyl přijat ani bod B1 ani B2, takže můžeme hlasovat celý tento návrh"
    r"|^(?:ne)?byl\w*\s+(?:přijat|schválen)\w*\b[^.]*?,\s+(?=(?:takže|tudíž|proto)\b)"
    # "Je hlasovatelný v celé šíři, neboť B1 ani B2 nebylo přijato."
    r"|,\s+neboť\b[^,.]*\b(?:přijat|schválen)\w*[,.]"
    r"|\b(?:(?:protože|jelikož|(?:vzhledem\s+k\s+tomu|tím),?\s+že)\b[^,.]*?"
    r"\b(?:(?:ne)?(?:přijat|přijali|schválen|schválili)|zamítnut|neprošel|stažen)\w*"
    r"|(?:díky\s+)?(?:při|ne|s)*(?:přijetí|schválení)m?\b"
    # "navrhl, aby v případě, že projde návrh A4, už se o jeho návrhu nehlasovalo"
    # also at the end: "není možné hlasovat, jelikož jsme schválili B13." (8/911/27)
    r"|v\s+případě,?\s+že\s+projde\b)[^,.]*(?:,|\.?$)",
    re.IGNORECASE,
)

# "Pozměňovací návrh B20 byl již hlasován, takže jsme u B21" (8/2), "Návrh B82 je
# nehlasovatelný, takže B83 paní poslankyně Valachové" (8/287)
_SKIPPED_RE = re.compile(
    r"\b[A-Z]\d+\s+(?:byl\s+(?:již|už)\s+hlasován|je\s+nehlasovatelný),\s+"
    r"(?=takže\s+(?:jsme\s+u\s+)?[A-Z]\d+\s+pa)"
)

# "Znovu budeme hlasovat o pozměňovacím návrhu D": the repeated vote replaces the first one
_REPEAT_RE = re.compile(r"\bznovu\s+(?:\w+\s+){0,2}hlas\w+\s+o\b", re.IGNORECASE)

# "Návrh B4, bude-li schválen, je A4 nehlasovatelný": B4 is the subject, A4 is not
_CONDITION_RE = re.compile(
    r"\b(?:(?:ne)?(?:bud(?:e|ou)|byl\w?)-li|pokud|pakliže|v\s+případě|jestliže|když|při\s+(?:přijetí|schválení)|jehož\s+přijetím)\b",
    re.IGNORECASE,
)

# "Pokud by nebyl přijat, budeme hlasovat o I3" is a later vote
_LATER_RE = re.compile(
    r"(?:A\s+|(?:\w+\s+){1,3}?že\s+|\w+\s+\w+,\s+že\s+)?"
    r"(?:(?:ne)?bud(?:e|ou)-li|pokud|pakliže|v\s+případě|jestliže|když)\b.*?"
    r"(?:přija|přije|schvál|projde|odhlas)"
    # "A ještě předtím A46, kvůli kterému jsme tu proceduru změnili"
    r"|A\s+ještě\s+předtím\b"
    # "Z tohoto hlasování vyplývá, že až budeme u návrhu C, tak budeme …" (8/918)
    r"|.*\bže\s+až\s+budeme\s+u\b",
    re.IGNORECASE,
)

# Two votes on one letter: "varianta I", "zbývající část G7.3", "E2-1", "D-a", another document
_PART_RE = re.compile(
    r"\b[A-Z]\.[A-Z]\b|\bvariant|\bčást|\bbod(?:y|u|ů|ech)?\s+\d|\b[A-Z]\d*-\w|\bpísmen\w+\s+[a-z]\)|\bdokument\w*\s+\d",
)

_COUNTED_RE = re.compile(r"\s:\s+(\d{1,3})\s+-\s")
_NEXT_VARIANT_RE = re.compile(
    r"\b(?:[Vv]ariant[aěu]\s+(?:[B-D]|[2-5]|II+)\b|(?:[Dd]ruh|[Tt]řet|[Dd]alší)\w+\s+variant)"
)

# §95 legislative-technical corrections
_LEG_TECH_RE = re.compile(
    # not "Legislativně technické nebyly žádné načteny"
    r"(?:(?:§|paragrafu)\s*95|\blegislativní\s+úpravy,\s+technick|legislativně[\s-]+technick(?!\w*\s+(?:\w+\s+){0,3}(?:nebyl|nejsou|nemáme|se\s+nehlas)))",
    re.IGNORECASE,
)

# "zahajuji hlasování o těchto legislativně technických úpravách"
_LEG_TECH_ASKED_RE = re.compile(
    r"\bhlas(?:ova[lt]|ování|uj)\w*\s+(?:(?!smyslu|znění|včetně)\w+\s+){0,4}legislativně[\s-]+technick"
    r"|\bnávrzích\s+legislativně\s+technické\s+povahy\s+hlasovali"
    # 8/79, 8/696, 9/634
    r"|\bkdo\s+je\s+pro\s+(?:přijetí\s+)?legislativně[\s-]+technick"
    r"|\bzačínám\s+legislativně\s+technickou\s+úpravou"
    rf"|\brozhodli\s+o\s+legislativně\s+technické\s+úpravě\s+pozměňovacího\s+návrhu\s+(?-i:{LETTER})",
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
    r"návrh\w*,?\s+(?:je\s+)?(?:(?:pod|s)\s+označením\s+\w+\s+|\w\s+)?"
    # "návrh podal pan poslanec …", "návrhu, ke kterému se přihlásila paní kolegyně …"
    r"(?:(?:ke\s+kterému\s+se\s+přihlásil|podal|předložil)\w*\s+)?"
    r"(?:pan\w*\s+)?(?:ministra\s+a\s+)?(?:koleg\w+\s+(?:poslan(?:ec|c\w+|kyně)\s+)?|poslan(?:ec|c\w+|kyně)\s+)"
    r"((?:(?:Ing|Mgr|JUDr|MUDr|PhDr|RNDr|doc|prof|Bc|MBA|Ph\.D)\.\s+)*"
    r"(?-i:(?:[A-ZÁČĎÉĚÍŇÓŘŠŤÚŮÝŽ][a-záčďéěíňóřšťúůýž]+\s+){0,2}"
    r"[A-ZÁČĎÉĚÍŇÓŘŠŤÚŮÝŽ][a-záčďéěíňóřšťúůýž]+))",
    re.IGNORECASE,
)


# "Začneme kolegou Chvojkou", "Jsme u enka, což je kolega Janda",
# "o pozměňovacím návrhu Bartoň B7096", "návrh pana Juříčka", "návrh opět pana Tomáše Martínka"
_SUBMITTER_SHORT_RE = re.compile(
    r"\b(?:(?:začneme|což\s+je|skupina\s+poslanců,)\s+koleg\w+\s+|"
    r"návrhu\s+(?:PN\s+)?(?=[A-Z]\S+\s+[A-Z]?\s?\d{4}\b)|"
    r"návrh\w*\s+(?:opět\s+)?(?:pana|paní)\s+(?:[A-ZČĎŇŘŠŤŽ][^\W\d]+\s+(?=[A-ZČĎŇŘŠŤŽ]))?|"
    r"pozměňovacím\s+návrhu\s+[A-ZČĎŇŘŠŤŽ][^\W\d]+\s+(?=[A-ZČĎŇŘŠŤŽ][^\W\d]+ové\b))"  # 8/696/71
    r"([A-ZÁČĎÉĚÍŇÓŘŠŤÚŮÝŽ][a-záčďéěíňóřšťúůýž]+)"
)
# "Pozměňovací návrh Mašek, Kořanová."
_SUBMITTER_PAIR_RE = re.compile(r"návrh\s+([A-ZČĎŇŘŠŤŽ][^\W\d]+),\s+([A-ZČĎŇŘŠŤŽ][^\W\d]+)\.")

# "Druhým mým pozměňujícím návrhem", "pozměňovací návrh můj", "návrhu mé osoby", "můj návrh"
_OWN_PROPOSAL_RE = re.compile(
    r"\bm(?:ým|ého|ém|ůj)\s+(?:pozměň\w+\s+)?návrh|\bnávrh\w*\s+(?:(?:je|také)\s+)?(?:můj\b|mé\s+osoby)",
    re.IGNORECASE,
)
_MP_SPEAKER_RE = re.compile(r"\bPoslan(?:ec|kyně)\s+([^:.]{4,50}?)\s*:")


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
    is_sure_final: bool = False
    is_challenge: bool = False
    is_repeat: bool = False
    is_withdrawal: bool = False
    is_withdrawal_vote: bool = False
    is_leg_tech: bool = False
    mentions_leg_tech: bool = False
    is_procedure: bool = False
    is_objection: bool = False
    asks_procedure: bool = False
    asks_stance: bool = False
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
    text = _PAGE_SEAM_RE.sub(" ", text)
    text = _SPOKEN_LETTER_RE.sub(lambda m: _SPOKEN_LETTERS[m.group(1).lower()], text)
    text = _CORRECTED_VOTE_RE.sub("", text)
    text = _ADDED_WORD_RE.sub(r"\1", text)
    text = _SHORT_WORD_RE.sub("písmenem ", text)  # its dot is not the end of a sentence
    text = _LOOSE_LETTER_RE.sub(lambda m: m.group(1) or m.group(2), text)
    text = _SPLIT_LETTER_RE.sub(r"\1", text)
    text = _LIST_JOIN_RE.sub(r"\1 a ", text)
    text = _LIST_PLUS_RE.sub(r"\1 a ", text)
    text = _BARE_RANGE_RE.sub(lambda m: m[1] + m[2] + re.sub(r" (?=\d)", f" {m[1]}", m[3]), text)
    return _CORRECTED_RE.sub(r"\1", text).strip()


def void_votes(html: str, own_votes: frozenset[int] = frozenset()) -> set[int]:
    """Votes the chair calls void in the steno ("vyhlašuji zmatečné Hlasování číslo 7").

    Some of them are missing among the void votes of the open data (10/300).

    Args:
        html: Steno pages of the item.
        own_votes: Numbers of the item's votes in hl_hlasovani; one the steno never announces,
            while a vote is started twice before the next one, was stopped (8/886/6).
    """
    text = _clean_html(html)
    stopped = {
        n
        for n, (gap, mention) in _unusual_votes(text, own_votes).items()
        if not mention and len(_VOTE_START_RE.findall(gap)) > 1
    }
    return _void_numbers(text) | stopped


def _void_numbers(text: str) -> set[int]:
    """Votes a cleaned steno text calls void, and the ones stopped before the end."""
    return {int(a or b) for p in (_VOID_VOTE_RE, _STOPPED_VOTE_RE) for a, b in p.findall(text)}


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


def _unusual_votes(
    text: str, own_votes: frozenset[int]
) -> dict[int, tuple[str, tuple[int, int] | None]]:
    """The item's votes without the usual announcement of the result.

    Args:
        text: Cleaned steno text.
        own_votes: Numbers of the item's votes in hl_hlasovani.

    Returns:
        Number of the vote -> (text between the neighbouring votes, start and end of the last
        mention with a tally in it, "Hlasování rovných 500, přihlášeno 187", or None).
    """
    found = {
        n: m
        for p in (_VOTE_RESULT_RE, _VOTE_TALLY_RE)
        for m in p.finditer(text)
        if (n := int(m.group(1))) in own_votes
    }
    out: dict[int, tuple[str, tuple[int, int] | None]] = {}
    for n in own_votes - found.keys() - _void_numbers(text):
        after = max((m.end() for k, m in found.items() if k < n), default=0)
        before = min((m.start() for k, m in found.items() if k > n), default=len(text))
        mentions = [
            m.span()
            for m in re.compile(rf"\b[Hh]lasování\b[^.?!()]{{0,30}}?\b{n}\b").finditer(
                text, after, before
            )
            if _TALLY_WORD_RE.search(text, m.end(), m.end() + _TALLY_WINDOW)
        ]
        gap = text[after:before] if {n - 1, n + 1} <= found.keys() else ""
        out[n] = (gap, mentions[-1] if mentions else None)
    return out


def _announce_votes(section: str, own_votes: frozenset[int]) -> str:
    """Put the usual tally where a vote of the item is announced in other words.

    "Hlasování rovných 500", "V hlasování 320 je přihlášeno", "(Z tabule: Hlasování číslo
    266, pro 97": without it the letter would go to the next vote. The result comes from
    hl_hlasovani anyway.

    Args:
        section: The voting section.
        own_votes: Numbers of the item's votes in hl_hlasovani.

    Returns:
        The section with "Hlasování číslo N, přihlášeno." in place of such announcements.
    """
    unusual = [(span, n) for n, (_, span) in _unusual_votes(section, own_votes).items() if span]
    for (start, end), n in sorted(unusual, reverse=True):
        section = f"{section[:start]}Hlasování číslo {n}, přihlášeno.{section[end:]}"
    return section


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


def _without_unvotable(sentence: str, voted: frozenset[str] = frozenset()) -> str:
    """A sentence without its part on letters that cannot be voted (any more)."""
    sentence = _PREVIOUS_UNVOTABLE_RE.sub("", sentence)
    if not (excluded := _NOT_VOTED_RE.search(sentence)):
        if not _LATER_RE.match(sentence):
            return sentence
        # "Bude-li schválen návrh D1, budeme hlasovat B2.1" read out after the vote on D1
        condition, _, main = sentence.partition(", budeme ")
        return main if voted.intersection(re.findall(rf"\b{LETTER}\b", condition)) else ""
    _, *instead = VOTE_INSTEAD_RE.split(sentence, maxsplit=1)
    if instead and (rest := _without_unvotable(instead[0], voted)):
        return rest
    condition = _CONDITION_RE.search(sentence)
    return sentence[: min(condition.start(), excluded.start())] if condition else ""


def _votable_sentences(block_text: str, voted: frozenset[str] = frozenset()) -> list[str]:
    """The sentences of a block that can name the subject of its vote."""
    out: list[str] = []
    for sentence in SENTENCE_RE.split(_REMARK_RE.sub(" ", block_text)):
        if (
            out
            and _NOT_VOTED_RE.search(sentence)
            and not _CONDITION_RE.search(sentence)
            and not re.search(rf"\b{LETTER_LIST}", sentence)
            # "Nebudeme hlasovat u tohoto návrhu o bodu 2 podbodu 1": only that point (8/503/173)
            and not re.search(r"\bo\s+bod\w*\s+\d", sentence)
        ):
            out[-1] = ""  # "Návrh C4 kolegyně Ožanové. Stal se nehlasovatelný."
        out.append(_REASON_RE.sub(" ", _without_unvotable(_SKIPPED_RE.sub(" ", sentence), voted)))
    return out


def _is_known(letter: str, known: frozenset[str]) -> bool:
    """Whether a letter, its numbered parts or its whole is in the amendment document."""
    base = letter.rstrip("0123456789")
    # "Jurečky D2" after "pod písmenem D1" in a bill without the document (8/788)
    names = (letter, base, _previous(letter)) if letter != base else (letter,)
    return any(k in names or k.rstrip("0123456789.") == letter for k in known)


def _sentence_letters(
    sentence: str, known: frozenset[str]
) -> tuple[list[list[str]], list[list[str]]]:
    """Letters a sentence names, one list per mention.

    Args:
        sentence: Output of _votable_sentences.
        known: Letters of the amendment document, looked for also without an introducing word.

    Returns:
        Tuple of (introduced by a word such as "návrh", bare).
    """
    sentence = _WITH_AMENDMENT_RE.sub(r"\1, \2", sentence)
    for aside in (_AMENDED_RE, _OTHER_LETTER_RE, _EXCEPT_RE):
        sentence = aside.sub("", sentence)
    sentence = _COMMITTEE_IN_LIST_RE.sub(r"\1", sentence)
    named = [
        split_letters(m.group(1))
        for pattern in (_LETTER_RE, _LETTER_FALLBACK_RE)
        for m in pattern.finditer(sentence)
    ]
    intros = [
        raw
        for pattern in (_SHORT_INTRO_RE, _LEADING_LETTER_RE, _INSERTED_LETTER_RE, _TO_BE_VOTED_RE)
        for raw in pattern.findall(sentence)
    ]
    named += _known_lists(intros, known)
    # "viz bod I" is a numeral unless the document has such a letter
    named = [x for x in named if x[0] not in ("I", "V", "X") or not known or x[0] in known]
    own = _SAME_AS_RE.split(sentence, maxsplit=1)[0]
    bare = _known_lists(_BARE_LETTER_RE.findall(own) + _DOTTED_RE.findall(own), known)
    return named, bare


def _named_letters(section: str) -> frozenset[str]:
    """Numbered letters the voting section names with an introducing word.

    With the letter itself when it has many: the others are then said without the word.
    """
    raws = [
        raw
        for pattern in (_LETTER_RE, _LETTER_FALLBACK_RE, _SHORT_INTRO_RE, _LEADING_LETTER_RE)
        for raw in pattern.findall(section)
    ]
    named = {k for raw in raws for k in split_letters(raw) if k[-1].isdigit()}
    # "Poslankyně Miloslava Vostrá : B18 od kolegy Martina Baxy" in a list of dozens (8/2)
    bases = Counter(k.rstrip("0123456789") for k in named)
    return frozenset(named.union(base for base, n in bases.items() if n >= _LONG_LIST))


def _known_lists(raws: list[str], known: frozenset[str]) -> list[list[str]]:
    """Letter lists whose first letter is in the amendment document."""
    lists = [split_letters(raw) for raw in raws]
    return [letters for letters in lists if _is_known(letters[0].split(".")[0], known)]


def _block_letters(
    block_text: str,
    withdrawn: list[str],
    voted: frozenset[str] = frozenset(),
    known: frozenset[str] = frozenset(),
) -> tuple[str, list[str]]:
    """The letter (and letters grouped with it) a block's vote is about.

    The last sentence that names one counts: before it come remarks on other letters and
    slips of the rapporteur ("přeskočila jste návrh B4"). Sentences on what cannot be voted
    ("D2 je tedy tímto nehlasovatelný. A budeme se dále zabývat … D1"), withdrawn letters
    and, when another letter is named, letters already voted on ("Protože nebyl přijat
    návrh A, …") are not the subject of the vote.

    Args:
        block_text: Text of one block from the steno section.
        withdrawn: Letters the block says were withdrawn.
        voted: Letters of the votes before this block.
        known: Letters of the amendment document, looked for also without an introducing word.

    Returns:
        Tuple of (primary letter or "", grouped letters).
    """
    latest: list[list[str]] = []
    sentences = _votable_sentences(block_text, voted)
    unvotable = _unvotable_letters(block_text)
    for sentence in sentences:
        rest = _REST_RE.search(sentence)
        if rest and (left := [k for k in split_letters(rest.group(1)) if k not in voted]):
            latest = [left, *latest]
            continue
        # "pojďme tedy hlasovat o A3" after a dispute whether A3 can be voted
        asked = {k for raw in _ASKED_RE.findall(sentence) for k in split_letters(raw)}
        closed = {*withdrawn, *(k for k in unvotable if k not in asked)}
        named, bare = (
            [left for letters in found if (left := [k for k in letters if k not in closed])]
            for found in _sentence_letters(sentence, known)
        )
        before = latest[0] if latest else []
        if before and sentence.endswith("?"):
            continue  # "My jsme u D1, D2? (Zpravodaj: B7 jsme.)"
        if before and (stance := _STANCE_ON_RE.search(sentence)):
            named = [x for x in named if x[0] not in stance.group(0)]
            bare = [x for x in bare if x[0] not in stance.group(0)]
        own = _SAME_AS_RE.split(sentence, maxsplit=1)
        if before and own[1:] and not _TO_BE_VOTED_RE.search(sentence):
            # "V této části je totožný s návrhem pana poslance pod bodem J4"
            named = [x for x in named if re.search(rf"\b{re.escape(x[0])}\b", own[0])]
        if named and _EN_BLOC_RE.search(sentence):
            first = before if _TOGETHER_RE.search(sentence) else []
            # "návrhy A1 až A22 a dále A25, A26 a A39 a A41 až A42, společně jedním hlasováním"
            if named[0][0][-1].isdigit():
                named += [x for x in bare if x[0][0] == named[0][0][0]]
            named = [list(dict.fromkeys([*first, *(k for x in named for k in x)]))]
        elif bare and _EN_BLOC_RE.search(sentence):
            bare = [list(dict.fromkeys(k for x in bare for k in x))]
        # "… o návrzích A1, A2. A1, jak tu zaznělo, odstraňuje …", "A návrh A2 je druhá část …"
        bare = [x for x in bare if x[0] not in before]
        # "hlasovat A1 až A3... moment, A1 až A3, A4, A5 až A45": the full list
        named = [x for x in named if not any(set(x) < set(y) for y in bare)]
        bare = [x for i, x in enumerate(bare) if not any(set(x) < set(y) for y in bare[i + 1 :])]
        # not "K návrhu E1 je stanovisko …"
        if (described := _DESCRIBED_RE.match(sentence)) and described.group(1) in before:
            named = [x for x in named if not set(x) < set(before)]
        # "body vyčleněné z balíku bodu A, usnesení A9"
        if named and bare and re.fullmatch(rf"{named[0][0]}\d+", " ".join(bare[0])):
            named, bare = bare, named
        latest = named + bare + latest
    if now := _NOW_RE.search(" ".join(sentences)):
        voted = voted.difference(split_letters(now.group(1)))
    letters = next((x for x in latest if x[0] not in voted), latest[0] if latest else [""])
    return letters[0], letters[1:]


def _document_letters(
    block_text: str, letter: str, grouped: list[str], documents: dict[str, list[str]]
) -> list[str]:
    """Letters of the sněmovní dokument a block's vote is about, when they correct the letter.

    The rapporteur names both ("Návrh P8, sněmovní dokument 2068") and can slip in the
    letter; the document's number leads to the right one.

    Args:
        block_text: Text of one block from the steno section.
        letter: Letter read from the block, "" when it names none.
        grouped: Letters voted on together with it.
        documents: Document number -> letters of the amendment document.

    Returns:
        The letters, or [] when the documents confirm the letter or do not decide.
    """
    for sentence in reversed(_votable_sentences(block_text)):
        # "nebyl schválen E 4490, a pak můžeme hlasovat o pozměňovacím návrhu Bartoň B 5744"
        *_, asked = _ASKED_PROPOSAL_RE.split(sentence)
        if any(n in documents for n in _DOCUMENT_RE.findall(asked)):
            sentence = asked
        numbers = _DOCUMENT_RE.findall(sentence)
        if not (letter or numbers):
            numbers = _BARE_DOCUMENT_RE.findall(sentence)
        found = [documents[n] for n in numbers if n in documents]
        own = letter and re.search(rf"\b{letter}\b", sentence)
        if found or own or _LETTER_NAMED_RE.search(sentence):
            break
    else:
        return []
    named = [k for labels in found for k in labels]
    # "pod bodem F8551, hlasování o A6, A7, A9 …": the letters asked for after the number (8/911/7)
    after = sentence[sentence.rfind(numbers[-1]) :] if numbers else ""
    if any(letter in split_letters(raw) for raw in _ASKED_RE.findall(after)):
        return []
    if not named or {letter, *grouped} & set(named) or any(letter.startswith(k) for k in named):
        return []
    return named if all(len(labels) == 1 for labels in found) else []


def _withdrawn_documents(text: str, documents: dict[str, list[str]]) -> list[str]:
    """Letters withdrawn by number: "stahuji svůj návrh, sněmovní dokument číslo 2451"."""
    return [
        k
        for sentence in SENTENCE_RE.split(text)
        if WITHDRAWAL_WORD_RE.search(sentence)
        for number in _DOCUMENT_RE.findall(sentence)
        for k in documents.get(number, [])
    ]


def _previous(letter: str) -> str:
    """The numbered letter before this one: "E2" -> "E1", "" for a lone letter."""
    base = letter.rstrip("0123456789")
    return f"{base}{int(letter[len(base) :]) - 1}" if letter != base else ""


def _parse_block(
    block_text: str,
    voted: frozenset[str] = frozenset(),
    known: frozenset[str] = frozenset(),
    documents: dict[str, list[str]] | None = None,
    last_vote: bool = True,
) -> _ParseBlock:
    """Parse a single text block into a _ParseBlock.

    Args:
        block_text: Text of one block from the steno section.
        voted: Letters of the votes before this block.
        known: Letters of the amendment document.
        documents: Sněmovní dokument number -> its letters in the amendment document.
        last_vote: False when a later vote is the final one, so a mere mention of the bill
            as a whole ("… a poté budeme hlasovat o zákonu jako celku") does not count.

    Returns:
        Parsed block with extracted fields.
    """
    pb = _ParseBlock(text=block_text)

    pb.is_challenge = bool(_CHALLENGE_RE.search(block_text))
    pb.withdrawn = withdrawn_letters(block_text)
    pb.withdrawn += _withdrawn_documents(block_text, documents or {})
    if repeat := _REPEAT_RE.search(block_text):
        pb.letter, pb.grouped_letters = _block_letters(
            block_text[repeat.start() :], pb.withdrawn, known=known
        )
        pb.is_repeat = bool(pb.letter)
    if not pb.letter:
        # a vote the chair declares void ("prohlašuji hlasování za zmatečné") is taken again
        again = pb.is_challenge or repeat or "zmatečn" in block_text
        pb.letter, pb.grouped_letters = _block_letters(
            block_text, pb.withdrawn, frozenset() if again else voted, known
        )

    if not pb.letter and known == {"A"} and _ONE_AMENDMENT_RE.search(block_text):
        pb.letter = "A"

    if documents and (
        letters := _document_letters(block_text, pb.letter, pb.grouped_letters, documents)
    ):
        # "E2, vedený pod číslem 941" right after E1: the slip is in the number
        if not (_previous(pb.letter) in voted and _previous(letters[0]) not in voted):
            pb.letter, *pb.grouped_letters = letters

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
    consent = is_withdrawal_vote(tail, result_match.group(0)) if result_match else 0
    # "Návrh J28 o zpětvzetí … nebudeme hlasovat. A další hlasování je … J1 až J27" (8/1009/154)
    after = " ".join(SENTENCE_RE.split(tail[-consent:])[1:])
    if consent > 1 and _block_letters(after, pb.withdrawn, known=known)[0]:
        consent = 0
    if consent and pb.letter and not pb.withdrawn:
        pb.withdrawn = [pb.letter, *pb.grouped_letters]
    question = _EXCUSE_RE.sub(" ", tail)[-_PROCEDURE_TAIL_CHARS:]
    question = _PROCEDURE_STEP_RE.sub(" ", question)
    # "Čili nebudu zpochybňovat další věci. Budeme hlasovat o variantě 3" (8/2/100)
    if _NEXT_VARIANT_RE.search(question) and not _AFTER_OBJECTION_RE.search(question):
        pb.is_challenge = False
    kind = vote_kind(question)
    objections = list(_OBJECTION_RE.finditer(question))
    pb.is_objection = bool(objections) and (
        kind in ("objection", "challenge")
        or not _PAST_OBJECTION_RE.search(question[objections[-1].end() :])
    )
    procedure = (
        bool(consent)
        or pb.is_objection
        or (
            (
                (kind == "procedural" and "procedur" in question[-_QUESTION_CHARS:])
                or bool(_PROCEDURE_RE.search(question))
            )
            and not _starts_letter_votes(question, known)
        )
    )
    pb.is_sure_final = bool(
        _FINAL_RESOLUTION_RE.search(tail)
        # only in the result: at the start of a block it still comments on the previous vote
        or (result_match and _FINAL_RESULT_RE.search(result_match.group(0)))
    )
    mentions_bill = not procedure and _asks_final_vote(tail, known)
    pb.is_final = pb.is_sure_final or (last_vote and mentions_bill)
    # the last item of the procedure just read out, not yet the bill
    procedure |= mentions_bill and not last_vote and "tanovisk" not in question
    motion = not pb.letter and bool(
        _OTHER_MOTION_RE.search(question)
        or (_SITTING_MOTION_RE.search(question) and "tanovisk" not in question)
    )
    pb.is_procedure = (procedure or motion) and not pb.is_final
    pb.asks_procedure = pb.is_procedure and not pb.is_objection and "procedu" in question.lower()
    pb.asks_stance = bool(_STANCE_WORD_RE.search(question))
    if pb.is_objection:
        pb.is_challenge = False
        pb.challenged_letter = pb.letter if pb.letter in voted else ""
    if pb.is_final or pb.is_procedure:
        pb.letter, pb.grouped_letters = "", []
    elif not pb.letter and (cm := _COMMITTEE_NAME_RE.search(tail[-_PROCEDURE_TAIL_CHARS * 2 :])):
        # "Bod 2 bude pozměňovací návrh výborový" (9/743)
        pb.committee_name = (cm.group(1) or cm.group(2) or cm.group(3)).lower()

    # Withdrawal
    pb.is_withdrawal = bool(_WITHDRAWAL_RE.search(block_text))
    pb.is_withdrawal_vote = bool(consent)

    # Legislative-technical; a vote on a letter may just mention such a fix (_demote_leg_tech)
    pb.mentions_leg_tech = bool(_LEG_TECH_RE.search(block_text))
    asked = list(_LEG_TECH_ASKED_RE.finditer(tail))
    if asked and not _block_letters(tail[asked[-1].end() :], [], known=known)[0]:
        pb.letter, pb.grouped_letters = "", []
    late = not pb.letter and bool(_LATE_RE.search(question))
    # "souhrn návrhů, které přijal výbor; v bodě 2 je legislativně technické upravení" (9/661)
    described = bool(pb.committee_name) and not asked and "tanovisk" in question
    pb.is_leg_tech = late or (not pb.letter and pb.mentions_leg_tech and not described)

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
            submitter_matches = (
                _SUBMITTER_PREDLOZENY_RE.findall(block_text)
                or _own_proposal(tail)
                or _SUBMITTER_SHORT_RE.findall(tail)
                or [n for pair in _SUBMITTER_PAIR_RE.findall(tail) for n in pair]
            )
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


def _own_proposal(lead_in: str) -> list[str]:
    """The rapporteur, when they put their own amendment to the vote ("pozměňovací návrh můj")."""
    own = list(_OWN_PROPOSAL_RE.finditer(lead_in))
    speakers = _MP_SPEAKER_RE.findall(lead_in[: own[-1].start()]) if own else []
    return speakers[-1:]


def _starts_letter_votes(question: str, known: frozenset[str]) -> bool:
    """Whether the procedure is behind us and the first amendment is up, with its stances.

    "… přečetl hlasovací proceduru. Takže nejprve budeme hlasovat o pozměňovacím návrhu B1 …
    Stanovisko pana ministra?": nobody asks for stances on a procedure.

    Args:
        question: End of the lead-in.
        known: Letters of the amendment document.
    """
    ends = [m.end() for p in (_PROCEDURE_RE, _PROCEDURE_WORD_RE) for m in p.finditer(question)]
    after = question[max(ends, default=0) :]
    lead_in, stance, _ = after.rpartition("tanovisk")
    return bool(stance) and bool(_block_letters(lead_in, [], known=known)[0])


def _asks_final_vote(lead_in: str, known: frozenset[str]) -> bool:
    """Whether a lead-in ends with the vote on the whole bill, not with a letter.

    "Předposlední hlasování, protože pak budeme hlasovat o zákonu jako celku, je E1" is
    a vote on E1.

    Args:
        lead_in: Text of the block up to the vote announcement.
        known: Letters of the amendment document.
    """
    mentions = list(_FINAL_VOTE_RE.finditer(lead_in))
    after = lead_in[mentions[-1].end() :] if mentions else ""
    # "… a poté o zákonu jako celku. Pozměňovací návrh přednesený ve druhém čtení zní …"
    amendment = _AMENDMENT_READ_RE.search(after) or _block_letters(after, [], known=known)[0]
    return bool(mentions) and not amendment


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
    voted: dict[str, int] = {}
    # § 72: first a poll on every variant, then the votes in the order of its result (8/531)
    polled = any("budeme orientačně hlasovat" in b.text for b in blocks)

    for block in blocks:
        if block.vote_number is None:
            continue

        is_revote = (block.is_challenge or block.is_repeat) and last_vote_number is not None

        # Only challenges legitimately inherit the previous letter;
        # other blocks with missing letters get "" (cross-validation fills them)
        if block.letter:
            letter = block.letter
        elif last_letter and not (block.is_final or block.is_procedure):
            # "Varianta B. Týká se téhož, ale sazby jsou 20 a 10 %" right after variant A
            variant = _NEXT_VARIANT_RE.search(block.text) and amendments[-1].letter == last_letter
            letter = last_letter if block.is_challenge or variant else ""
            # "Poslanec Jan Volný : 604 - právní činnost" right after N603
            counted = _COUNTED_RE.search(block.text)
            if counted and amendments[-1].letter == last_letter:
                following = f"{last_letter.rstrip('0123456789')}{counted.group(1)}"
                letter = following if _previous(following) == last_letter else letter
        else:
            letter = ""

        # Voted again from the start after an objection, without a word on it at each letter
        if letter in voted and not is_revote and (polled or not _PART_RE.search(block.text)):
            is_revote, last_vote_number = True, voted[letter]
        if letter and not block.is_leg_tech:
            voted |= dict.fromkeys([letter, *block.grouped_letters], block.vote_number)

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
    for i, b in enumerate(blocks):
        later = {x.letter for x in blocks[i + 1 :] if not (x.is_challenge or x.is_repeat)}
        if b.is_challenge or b.is_repeat or not b.mentions_leg_tech or not b.letter:
            continue
        in_parts = any(k.startswith(f"{b.letter}.") for k in later)  # C2.1, C2.2 …
        if in_parts or b.letter in own_vote | unvotable | later:
            b.letter, b.grouped_letters, b.is_leg_tech = "", [], True


def _name_by_submitter(blocks: list[_ParseBlock], section: str, known: frozenset[str]) -> None:
    """Votes on "návrh pana poslance Farhana" when the steno says which letter is Farhan's.

    The procedure names both: "pozměňovací návrh A, což je návrh Kamala Farhana" (10/70/84).

    Args:
        blocks: Parsed blocks of the bill, mutated in place.
        section: The voting section.
        known: Letters of the amendment document.
    """
    voted = {k for b in blocks for k in [b.letter, *b.grouped_letters, *b.withdrawn]}
    plain = strip_diacritics(section)
    for b in blocks:
        if b.letter or b.is_final or b.is_procedure or b.is_leg_tech or not b.submitter_names:
            continue
        stem = surname_stem(b.submitter_names[0])
        said = rf"\b({LETTER}),\s+coz\s+je\s+(?:\w+\s+){{1,4}}?{stem}"
        letters = set(re.findall(said, plain)) & known
        if len(letters) == 1 and not letters & voted:
            b.letter = letters.pop()


def _name_only_letter(
    blocks: list[_ParseBlock], known: frozenset[str], own_votes: frozenset[int]
) -> None:
    """The one vote on the document's only letter, when the chair does not name it.

    "Nyní tedy budeme hlasovat o pozměňovacím návrhu" (8/544). Not an amendment moved in the
    3rd reading, which is not in the document.

    Args:
        blocks: Parsed blocks of the bill, mutated in place.
        known: Letters of the amendment document.
        own_votes: Numbers of the item's votes in hl_hlasovani.
    """
    if known != {"A"} or any("A" in (b.letter, *b.withdrawn) for b in blocks):
        return
    votes = [
        b
        for b in blocks
        if b.vote_number in own_votes
        and not (b.letter or b.is_final or b.is_procedure or b.is_leg_tech)
    ]
    if len(votes) == 1 and "tanovisk" in votes[0].text and not _LATE_RE.search(votes[0].text):
        votes[0].letter = "A"


def _recheck_early_finals(
    blocks: list[_ParseBlock], known: frozenset[str], documents: dict[str, list[str]] | None
) -> None:
    """Parse again the votes taken for the final one although a later vote is final too.

    Args:
        blocks: Parsed blocks, mutated in place.
        known: Letters of the amendment document.
        documents: Sněmovní dokument number -> its letters in the amendment document.
    """
    finals = [i for i, b in enumerate(blocks) if b.is_final]
    for i in finals[:-1]:
        voted = frozenset(k for b in blocks[:i] for k in [b.letter, *b.grouped_letters] if k)
        blocks[i] = _parse_block(blocks[i].text, voted, known, documents, last_vote=False)


def _demote_motions(blocks: list[_ParseBlock]) -> None:
    """Votes before the one on the procedure are on motions, not on the letters they name.

    "Návrh, aby D1 byl hlasován jako první", "navrhuje se pořadí P2, P3, M1": nobody gives a
    stance on them, and no amendment is voted on before the procedure is approved.

    Args:
        blocks: Parsed blocks of the bill, mutated in place.
    """
    last = max((i for i, b in enumerate(blocks) if b.asks_procedure), default=0)
    for b in blocks[:last]:
        if b.letter and not (b.asks_stance or b.is_challenge or b.is_repeat):
            b.letter, b.grouped_letters, b.is_procedure = "", [], True


def _link_repeated_votes(blocks: list[_ParseBlock]) -> None:
    """Mark the vote repeated after a passed objection, with the challenged letter if it names none.

    Args:
        blocks: Parsed blocks, mutated in place.
    """
    by_number = {b.vote_number: b for b in blocks if b.vote_number}
    for challenged, (objection, b) in zip([None, *blocks], pairwise(blocks), strict=False):
        if objection.is_objection and _AFTER_OBJECTION_RE.search(b.text) and not b.is_procedure:
            if linked := _VOTE_LINK_RE.findall(objection.text):
                challenged = by_number.get(int(linked[-1]), challenged)
            b.is_challenge = True
            b.is_final |= bool(challenged and challenged.is_final and not b.letter)
            if not b.is_final:
                b.letter = b.letter or objection.challenged_letter
            if not (b.letter or b.is_final) and challenged and not challenged.is_procedure:
                # "budeme opakovat hlasování o návrhu Radima Fialy" en bloc (8/502/51)
                b.letter, b.grouped_letters = challenged.letter, [*challenged.grouped_letters]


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
    facts = [
        s for s in SENTENCE_RE.split(text) if not _CONDITION_RE.search(s) and " proč " not in s
    ]
    patterns = (_UNVOTABLE_RE, _UNVOTABLE_REVERSED_RE, _UNVOTABLE_NAMED_RE)
    out: list[str] = []
    for m in (m for s in facts for p in patterns for m in p.finditer(s)):
        letters = split_letters(m.group(1))
        # "návrhy F7 až F8, F9 je nehlasovatelný": only F9
        single = (
            m.re is not _UNVOTABLE_REVERSED_RE
            and re.search(r"\bje\b", m.group(0))
            and m.string[m.end()] == "ý"
        )
        out += letters[-1:] if single else letters
    votable = set(_VOTABLE_RE.findall(text))
    return [k for k in dict.fromkeys(out) if k not in votable]


def parse_steno_amendments(
    html: str,
    period: int = 0,
    schuze: int = 0,
    bod: int = 0,
    foreign_votes: frozenset[int] = frozenset(),
    known_letters: frozenset[str] = frozenset(),
    documents: dict[str, list[str]] | None = None,
    own_votes: frozenset[int] = frozenset(),
) -> tuple[list[AmendmentVote], float, list[str]]:
    """Parse a stenographic record HTML page for amendment votes.

    Args:
        html: Raw HTML of the stenographic record page.
        period: Electoral period (for logging).
        schuze: Session number (for logging).
        bod: Agenda item number (for logging).
        foreign_votes: Vote numbers of the sitting that belong to other agenda items.
            Steno pages are shared, so the neighbour's votes and withdrawals are in the text.
        known_letters: Letters of the bill's amendment document and their numbered parts.
        documents: Sněmovní dokument number -> its letters in the amendment document.
        own_votes: Vote numbers of the item in hl_hlasovani, void ones left out.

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

    # A bill without the document: letters named with an introducing word somewhere
    known_letters = known_letters or _named_letters(section)

    # "A.B", "AB" of a letter with lettered parts is read as "A2"
    lettered = {k: f"{k[0]}{ord(k[1]) - 64}" for k in known_letters if re.fullmatch("[A-Z]{2}", k)}
    if "AI" in lettered:
        section = re.sub(r"(?<![\w.])A\.?1\b", "AI", section)  # 8/138/120
    for part, numbered in lettered.items():
        section = re.sub(rf"(?<![\w.]){part[0]}\.?{part[1]}\b", numbered, section)
    known_letters = frozenset(lettered.get(k, k) for k in known_letters)

    section = _ROMAN_PART_RE.sub(
        lambda m: k if (k := f"{m[1]}{ROMAN[m[3]]}") in known_letters else m[0], section
    )

    section = _SPACED_LETTER_RE.sub(
        lambda m: (
            f"{m[1]}{m[2]}" if m[1] in known_letters or m[1] + m[2] in known_letters else m[0]
        ),
        section,
    )

    # "C1a", "C1b": a letter voted on in two parts (8/286)
    section = re.sub(
        r"\b([A-Z]\d{1,2})([a-d])\b",
        lambda m: f"{m[1]}-{m[2]}" if m[1] in known_letters else m[0],
        section,
    )

    # Split into blocks – no vote-numbered blocks means genuinely no votes here.
    raw_blocks = _split_into_blocks(_announce_votes(section, own_votes))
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
        block = _parse_block(raw, frozenset(voted), known_letters, documents)
        if block.vote_number in foreign_votes:
            continue
        if own_votes and block.is_final and block.vote_number not in own_votes:
            continue  # the final vote of a neighbour, in no item of hl_hlasovani (9/815)
        parsed_blocks.append(block)
        voted.update(k for k in [block.letter, *block.grouped_letters] if k)
    _recheck_early_finals(parsed_blocks, known_letters, documents)
    for previous, b in pairwise(parsed_blocks):
        if previous.grouped_letters and (fixed := _NUMBERING_FIX_RE.search(b.text)):
            letters = [previous.letter, *previous.grouped_letters, *split_letters(fixed.group(1))]
            previous.letter, *previous.grouped_letters = dict.fromkeys(letters)

    _demote_motions(parsed_blocks)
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
    for b in parsed_blocks[len(own) :]:
        if any(x.is_sure_final for x in own):
            b.letter, b.grouped_letters = "", []
        b.is_procedure |= not b.letter  # a resolution to go with the bill
    unvotable = _unvotable_letters(" ".join(b.text for b in own))
    _demote_leg_tech(parsed_blocks, set(unvotable))
    _name_only_letter(own, known_letters, own_votes)
    _name_by_submitter(own, section, known_letters)
    amendments = _blocks_to_amendments(parsed_blocks)
    voted_on = _voted_letters(amendments)
    withdrawn = _withdrawn_entries(own, amendments)
    # "B3 se nehlasuje" after the vote on its withdrawal (10/48); a withdrawal only mentioned
    # while the procedure is read out decides nothing (9/894 C2)
    gone = {k for b in own if b.is_withdrawal_vote for k in b.withdrawn}
    unvotable = [k for k in unvotable if k not in gone]
    amendments += [
        AmendmentVote(letter=k, vote_number=0, is_unvotable=True)
        for k in unvotable
        if k not in voted_on
    ]
    amendments += [a for a in withdrawn if a.letter not in unvotable]
    as_written = {numbered: part for part, numbered in lettered.items()}
    for a in amendments:
        a.letter = as_written.get(a.letter, a.letter)
        a.grouped_with = [as_written.get(k, k) for k in a.grouped_with]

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
