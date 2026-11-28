"""Search documents built from a loaded period, for the Elasticsearch index.

Each document has ``doc_type`` (tisk / amendment / vote), a ``key`` the web
layer filters on and text fields ``title``, ``summary``, ``names``,
``topics`` and ``body``. Built from ``PeriodData``, so admin corrections and
AI briefs are searched exactly as the pages show them.
"""

from collections.abc import Iterator
from itertools import chain

from pspcz_analyzer.models.tisk_models import PeriodData
from pspcz_analyzer.services.amendment_letters import bill_letters
from pspcz_analyzer.services.tisk.text_service import TiskTextService


def letter_key(schuze: int, bod: int, letter: str) -> str:
    """Key of one amendment letter (a law can have several 3rd readings)."""
    return f"{schuze}:{bod}:{letter}"


def tisk_docs(data: PeriodData, texts: TiskTextService) -> Iterator[dict]:
    """One document per tisk number: titles, AI brief, topics and the bill text.

    Args:
        data: Loaded period.
        texts: Extracted PDF text cache.

    Yields:
        Search documents with key = tisk number.
    """
    seen: set[int] = set()
    for tisk in data.tisk_lookup.values():
        if tisk.ct in seen:
            continue
        seen.add(tisk.ct)
        cs = (tisk.brief or {}).get("cs") or {}
        yield {
            "doc_type": "tisk",
            "key": str(tisk.ct),
            "title": [x for x in (tisk.nazev, tisk.nazev_cely, cs.get("nazev")) if x],
            "summary": cs.get("shrnuti", ""),
            "topics": tisk.topics,
            "body": texts.get_text(data.period, tisk.ct) or "",
        }


def amendment_docs(data: PeriodData) -> Iterator[dict]:
    """One document per amendment letter: AI summary and submitters.

    Args:
        data: Loaded period.

    Yields:
        Search documents with key = letter_key().
    """
    for bill in data.amendment_data.values():
        for row in bill_letters(bill, data.coalition_for_bill(bill)):
            a = row["amend"]
            yield {
                "doc_type": "amendment",
                "key": letter_key(bill.schuze, bill.bod, row["letter"]),
                "summary": a.summary,
                "names": a.pdf_submitter_names or a.submitter_names,
            }


def vote_docs(data: PeriodData) -> Iterator[dict]:
    """One document per vote: its names, the bill title and the steno question.

    Args:
        data: Loaded period.

    Yields:
        Search documents with key = id_hlasovani.
    """
    for vote_id, schuze, bod, long_name, short_name in data.votes.select(
        "id_hlasovani", "schuze", "bod", "nazev_dlouhy", "nazev_kratky"
    ).iter_rows():
        tisk = data.get_tisk(schuze, bod) if bod and bod > 0 else None
        yield {
            "doc_type": "vote",
            "key": str(vote_id),
            "title": [x for x in (long_name, short_name, tisk.nazev if tisk else None) if x],
            "summary": (data.vote_steno.get(vote_id) or {}).get("question", ""),
        }


def period_docs(data: PeriodData, texts: TiskTextService) -> Iterator[dict]:
    """All search documents of a period, each tagged with its period."""
    for doc in chain(tisk_docs(data, texts), amendment_docs(data), vote_docs(data)):
        yield {**doc, "period": data.period}
