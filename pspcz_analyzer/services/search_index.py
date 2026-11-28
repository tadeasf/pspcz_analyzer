"""Elasticsearch 7.17 full-text search (index, bulk load, query, highlight).

Plain REST over httpx. Disabled when ``ELASTIC_URL`` is empty; every query
helper then returns None and callers fall back to the built-in word matcher
(``utils.text.matches_tokens``). A failed request also returns None and
pauses Elasticsearch for ``_PAUSE_SECONDS``, so an outage costs one timeout,
not one per search.
"""

import json
import time
import uuid
from collections.abc import Iterable

import httpx
import nh3
from loguru import logger

from pspcz_analyzer.config import ELASTIC_API_KEY, ELASTIC_INDEX, ELASTIC_TIMEOUT, ELASTIC_URL
from pspcz_analyzer.models.tisk_models import PeriodData
from pspcz_analyzer.services.search_docs import period_docs
from pspcz_analyzer.services.tisk.text_service import TiskTextService

# Index settings as given by Hlídač státu: their Czech default analyzer.
INDEX_SETTINGS: dict = {
    "index": {
        "number_of_shards": "1",
        "number_of_replicas": "1",
        "analysis": {
            "filter": {
                "czech_stemmer": {"type": "stemmer", "language": "czech"},
                "czech_stop": {"type": "stop", "stopwords": ["_czech_"]},
            },
            "analyzer": {
                "default": {
                    "filter": ["lowercase", "czech_stop", "czech_stemmer", "asciifolding"],
                    "type": "custom",
                    "tokenizer": "standard",
                }
            },
        },
    }
}
INDEX_MAPPINGS: dict = {
    "dynamic": "false",
    "properties": {
        "period": {"type": "integer"},
        "doc_type": {"type": "keyword"},
        "key": {"type": "keyword"},
        "run": {"type": "keyword"},
        "title": {"type": "text"},
        "summary": {"type": "text"},
        "names": {"type": "text"},
        "topics": {"type": "text"},
        "body": {"type": "text"},
    },
}
ALL_FIELDS = ["title^3", "summary^2", "names^2", "topics", "body"]
SHORT_FIELDS = ["title", "summary", "names", "topics"]  # everything but the bill text
MAX_HITS = 10000  # Elasticsearch's default max_result_window
_BULK_BYTES = 5_000_000
_BULK_TIMEOUT = 120.0
_PAUSE_SECONDS = 60.0

_client = httpx.Client(
    headers={"Authorization": f"ApiKey {ELASTIC_API_KEY}"} if ELASTIC_API_KEY else {},
    timeout=ELASTIC_TIMEOUT,
)
_paused_until = 0.0


def enabled() -> bool:
    """Whether search goes to Elasticsearch right now (configured and not paused)."""
    return bool(ELASTIC_URL) and time.monotonic() >= _paused_until


def _request(method: str, path: str, **kwargs: object) -> httpx.Response:
    """Send one request to the index; raises on HTTP errors."""
    resp = _client.request(method, f"{ELASTIC_URL}/{ELASTIC_INDEX}{path}", **kwargs)  # type: ignore[arg-type]
    resp.raise_for_status()
    return resp


def ensure_index() -> None:
    """Create the index with the Czech analyzer and our mapping if it is missing."""
    resp = _client.head(f"{ELASTIC_URL}/{ELASTIC_INDEX}")
    if resp.status_code == 200:
        return
    _request("PUT", "", json={"settings": INDEX_SETTINGS, "mappings": INDEX_MAPPINGS})
    logger.info("[search] Created index {}", ELASTIC_INDEX)


def _bulk(lines: list[str]) -> None:
    """Send one NDJSON bulk batch; logs the first rejected document."""
    resp = _request(
        "POST",
        "/_bulk",
        content="\n".join(lines) + "\n",
        headers={"Content-Type": "application/x-ndjson"},
        timeout=_BULK_TIMEOUT,
    )
    body = resp.json()
    if body.get("errors"):
        failed = [i for i in body["items"] if i.get("index", {}).get("error")]
        logger.warning("[search] {} documents rejected, first: {}", len(failed), failed[0])


def _send_docs(docs: Iterable[dict], run: str) -> int:
    """Bulk-index documents in batches of about ``_BULK_BYTES``."""
    lines: list[str] = []
    size = count = 0
    for doc in docs:
        doc_id = f"{doc['period']}:{doc['doc_type']}:{doc['key']}"
        source = json.dumps({**doc, "run": run}, ensure_ascii=False)
        lines += [json.dumps({"index": {"_id": doc_id}}), source]
        size += len(source)
        count += 1
        if size >= _BULK_BYTES:
            _bulk(lines)
            lines, size = [], 0
    if lines:
        _bulk(lines)
    return count


def index_period(data: PeriodData, texts: TiskTextService) -> int:
    """(Re)index one period and drop its documents that are no longer there.

    Documents keep stable ids, so searches never see an empty period while it
    is re-indexed; leftovers of earlier runs are deleted afterwards.

    Args:
        data: Loaded period.
        texts: Extracted PDF text cache.

    Returns:
        Number of indexed documents (0 when search is not configured).
    """
    if not ELASTIC_URL:
        return 0
    ensure_index()
    run = uuid.uuid4().hex
    count = _send_docs(period_docs(data, texts), run)
    _request("POST", "/_refresh", timeout=_BULK_TIMEOUT)
    stale = {
        "bool": {
            "filter": [{"term": {"period": data.period}}],
            "must_not": [{"term": {"run": run}}],
        }
    }
    _request("POST", "/_delete_by_query", json={"query": stale}, timeout=_BULK_TIMEOUT)
    logger.info("[search] Indexed {} documents of period {}", count, data.period)
    return count


def safe_index_period(data: PeriodData, texts: TiskTextService) -> None:
    """index_period for pipeline callbacks: a search outage must not fail the pipeline."""
    try:
        index_period(data, texts)
    except httpx.HTTPError:
        logger.opt(exception=True).warning("[search] Indexing period {} failed", data.period)


def _query(period: int, doc_type: str, text: str, fields: list[str]) -> dict:
    """All query words must match (each in any of the fields), within one period and type."""
    return {
        "bool": {
            "filter": [{"term": {"period": period}}, {"term": {"doc_type": doc_type}}],
            "must": {
                "multi_match": {
                    "query": text,
                    "fields": fields,
                    "type": "cross_fields",
                    "operator": "and",
                }
            },
        }
    }


def _search(body: dict) -> dict | None:
    """Run a search; None (and a pause) on any failure."""
    global _paused_until
    if not enabled():
        return None
    try:
        return _request("POST", "/_search", json=body).json()
    except httpx.HTTPError as exc:
        _paused_until = time.monotonic() + _PAUSE_SECONDS
        logger.warning("[search] Elasticsearch unavailable, using the word matcher: {}", exc)
        return None


def search_keys(
    period: int, doc_type: str, text: str, fields: list[str] | None = None
) -> set[str] | None:
    """Keys of the documents matching ``text``.

    Args:
        period: Electoral period.
        doc_type: "tisk", "amendment" or "vote".
        text: Query as typed.
        fields: Fields to search (default ALL_FIELDS).

    Returns:
        Matching keys, or None when the caller should use the word matcher
        instead: search disabled or failing, no hit at all (e.g. a period not
        indexed yet), or more hits than one request returns.
    """
    body = {
        "size": MAX_HITS,
        "_source": ["key"],
        "track_total_hits": True,
        "query": _query(period, doc_type, text, fields or ALL_FIELDS),
    }
    result = _search(body)
    if result is None:
        return None
    hits = result["hits"]["hits"]
    if not hits or result["hits"]["total"]["value"] > len(hits):
        return None
    return {h["_source"]["key"] for h in hits}


def search_highlights(
    period: int, doc_type: str, text: str, size: int, fields: list[str] | None = None
) -> dict | None:
    """Best hits with the matched words marked, for the homepage search.

    Args:
        period: Electoral period.
        doc_type: "tisk", "amendment" or "vote".
        text: Query as typed.
        size: Hits to return.
        fields: Fields to search (default ALL_FIELDS).

    Returns:
        ``{total, hits: [{key, title, summary, body}]}`` best first; the texts
        are safe HTML with ``<mark>`` around matches (empty when the field did
        not match). None when search is disabled or failing.
    """
    body = {
        "size": size,
        "_source": ["key"],
        "track_total_hits": True,
        "query": _query(period, doc_type, text, fields or ALL_FIELDS),
        "highlight": {
            "encoder": "html",
            "pre_tags": ["<mark>"],
            "post_tags": ["</mark>"],
            "fields": {
                "title": {"number_of_fragments": 0},
                "summary": {"fragment_size": 220, "number_of_fragments": 1},
                "body": {"fragment_size": 220, "number_of_fragments": 1},
            },
            "max_analyzed_offset": 1_000_000,  # long bill texts: truncate, don't fail
        },
    }
    result = _search(body)
    if result is None:
        return None
    hits = []
    for h in result["hits"]["hits"]:
        marked = h.get("highlight", {})
        hits.append(
            {
                "key": h["_source"]["key"],
                "title": nh3.clean(" / ".join(marked.get("title", [])), tags={"mark"}),
                "summary": nh3.clean(" ".join(marked.get("summary", [])), tags={"mark"}),
                "body": nh3.clean(" ".join(marked.get("body", [])), tags={"mark"}),
            }
        )
    return {"total": result["hits"]["total"]["value"], "hits": hits}
