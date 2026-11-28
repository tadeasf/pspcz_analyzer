"""Homepage search: best bills, amendment letters and votes with marked snippets.

Needs Elasticsearch (``search_index.search_highlights``); without it the
homepage form just submits to the laws list.
"""

import html

import polars as pl

from pspcz_analyzer.models.tisk_models import PeriodData
from pspcz_analyzer.services.amendment_letters import bill_letters
from pspcz_analyzer.services.search_index import SHORT_FIELDS, search_highlights

PER_GROUP = 4


def _tisk_rows(data: PeriodData, hits: list[dict]) -> list[dict]:
    """Bill rows: plain title, marked AI summary (or bill text snippet)."""
    by_ct = {t.ct: t for t in data.tisk_lookup.values()}
    rows = []
    for h in hits:
        tisk = by_ct.get(int(h["key"]))
        if tisk is None:
            continue
        cs = (tisk.brief or {}).get("cs") or {}
        rows.append(
            {
                "ct": tisk.ct,
                "title": cs.get("nazev") or tisk.nazev,
                "snippet": h["summary"] or h["body"] or html.escape(cs.get("shrnuti", "")),
                "from_text": not h["summary"] and bool(h["body"]),
                "brief": tisk.brief,
            }
        )
    return rows


def _amendment_rows(data: PeriodData, hits: list[dict]) -> list[dict]:
    """Letter rows: letter, tisk number, submitters and the marked summary."""
    rows = []
    for h in hits:
        schuze, bod, letter = h["key"].split(":", 2)
        bill = data.amendment_data.get((int(schuze), int(bod)))
        if bill is None:
            continue
        row = next((r for r in bill_letters(bill, frozenset()) if r["letter"] == letter), None)
        if row is None:
            continue
        a = row["amend"]
        rows.append(
            {
                "letter": letter,
                "ct": bill.ct,
                "schuze": bill.schuze,
                "bod": bill.bod,
                "names": a.pdf_submitter_names or a.submitter_names,
                "snippet": h["summary"] or html.escape(a.summary),
            }
        )
    return rows


def _vote_rows(data: PeriodData, hits: list[dict]) -> list[dict]:
    """Vote rows: id, title (marked when it matched), number, date and the marked steno question."""
    ids = [int(h["key"]) for h in hits]
    rows = {
        r[0]: r[1:]
        for r in data.votes.filter(pl.col("id_hlasovani").is_in(ids))
        .select("id_hlasovani", "nazev_dlouhy", "cislo", "datum")
        .iter_rows()
    }
    return [
        {
            "id": vote_id,
            "title": h["title"].split(" / ")[0] or html.escape(rows[vote_id][0] or ""),
            "number": rows[vote_id][1],
            "date": rows[vote_id][2],
            "snippet": h["summary"],
        }
        for vote_id, h in zip(ids, hits, strict=True)
        if vote_id in rows
    ]


def home_search(data: PeriodData, query: str) -> dict | None:
    """Grouped homepage results for ``query``.

    Args:
        data: Loaded period.
        query: Text as typed.

    Returns:
        ``{laws, amendments, votes}`` each ``{total, rows}``, or None when
        Elasticsearch is not available.
    """
    out: dict[str, dict] = {}
    for name, doc_type, build in (
        ("laws", "tisk", _tisk_rows),
        ("amendments", "amendment", _amendment_rows),
        ("votes", "vote", _vote_rows),
    ):
        found = search_highlights(data.period, doc_type, query, PER_GROUP, SHORT_FIELDS)
        if found is not None and not found["hits"]:  # same two steps as the laws list
            found = search_highlights(data.period, doc_type, query, PER_GROUP)
        if found is None:
            return None
        out[name] = {"total": found["total"], "rows": build(data, found["hits"])}
    return out
