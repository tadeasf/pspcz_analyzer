"""Tests for Elasticsearch search: queries, fallbacks and documents."""

import json

import httpx
import pytest

from pspcz_analyzer.services import law_service, search_index
from pspcz_analyzer.services.search_docs import period_docs
from tests.unit.services.test_law_service import _make_data_with_laws, _make_tisk


def _hits(keys: list[str], total: int | None = None, highlight: dict | None = None) -> dict:
    """An Elasticsearch search response with the given keys."""
    return {
        "hits": {
            "total": {"value": len(keys) if total is None else total},
            "hits": [{"_source": {"key": k}, "highlight": highlight or {}} for k in keys],
        }
    }


class FakeES:
    """Mock Elasticsearch: records request bodies, answers with ``response``.

    ``response`` is a search result dict or an HTTP status code.
    """

    def __init__(self) -> None:
        self.requests: list[dict] = []
        self.response: dict | int = _hits([])

    def handle(self, request: httpx.Request) -> httpx.Response:
        """MockTransport handler."""
        self.requests.append(json.loads(request.content or b"{}"))
        if isinstance(self.response, int):
            return httpx.Response(self.response)
        return httpx.Response(200, json=self.response)


@pytest.fixture()
def es(monkeypatch: pytest.MonkeyPatch) -> FakeES:
    """Route search_index to a FakeES."""
    fake = FakeES()
    monkeypatch.setattr(search_index, "ELASTIC_URL", "http://es")
    monkeypatch.setattr(search_index, "_paused_until", 0.0)
    monkeypatch.setattr(
        search_index, "_client", httpx.Client(transport=httpx.MockTransport(fake.handle))
    )
    return fake


def test_disabled_without_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(search_index, "ELASTIC_URL", "")
    assert search_index.search_keys(10, "tisk", "péče") is None


def test_keys_filtered_by_period_and_type(es: FakeES) -> None:
    es.response = _hits(["48", "67"])
    assert search_index.search_keys(10, "tisk", "péče") == {"48", "67"}
    filters = es.requests[0]["query"]["bool"]["filter"]
    assert {"term": {"period": 10}} in filters
    assert {"term": {"doc_type": "tisk"}} in filters
    assert es.requests[0]["query"]["bool"]["must"]["multi_match"]["operator"] == "and"


@pytest.mark.parametrize("reply", [_hits([]), _hits(["1"], total=20000)])
def test_no_or_truncated_hits_fall_back(es: FakeES, reply: dict) -> None:
    es.response = reply
    assert search_index.search_keys(10, "vote", "zákon") is None


def test_outage_pauses_elasticsearch(es: FakeES) -> None:
    es.response = 503
    assert search_index.search_keys(10, "tisk", "péče") is None
    assert search_index.search_keys(10, "tisk", "péče") is None
    assert len(es.requests) == 1  # second search skipped while paused


def test_highlights_keep_only_mark(es: FakeES) -> None:
    es.response = _hits(["48"], highlight={"summary": ["<mark>péči</mark> <script>x</script>"]})
    found = search_index.search_highlights(10, "tisk", "péče", 4)
    assert found is not None
    assert found["hits"][0]["summary"] == "<mark>péči</mark> "
    assert found["hits"][0]["body"] == ""


def test_law_list_uses_elasticsearch(es: FakeES) -> None:
    data = _make_data_with_laws()
    es.response = _hits(["200"])
    result = law_service.list_laws(data, search="cokoli")
    assert [r["ct"] for r in result["rows"]] == [200]
    assert "body" not in es.requests[0]["query"]["bool"]["must"]["multi_match"]["fields"]


def test_period_docs_cover_tisky_once() -> None:
    data = _make_data_with_laws()
    data.tisk_lookup[(99, 1)] = _make_tisk(200, "duplicate link")

    class NoTexts:
        def get_text(self, _period: int, _ct: int) -> None:
            return None

    docs = list(period_docs(data, NoTexts()))  # type: ignore[arg-type]
    tisky = [d for d in docs if d["doc_type"] == "tisk"]
    assert sorted(d["key"] for d in tisky) == sorted({str(t.ct) for t in data.tisk_lookup.values()})
    assert all(d["period"] == data.period for d in docs)
    assert {d["doc_type"] for d in docs} >= {"tisk", "vote"}
