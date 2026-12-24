"""psp.cz drops some connections: the client repeats the request instead of losing the page."""

import httpx
import pytest

from pspcz_analyzer import psp_http


def _client(monkeypatch: pytest.MonkeyPatch, answers: list) -> httpx.Client:
    """Client whose requests get ``answers`` (status or exception) one after another."""

    def _send(_self: httpx.HTTPTransport, _request: httpx.Request) -> httpx.Response:
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return httpx.Response(answer)

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", _send)
    monkeypatch.setattr(psp_http.time, "sleep", lambda _s: None)
    return psp_http.psp_client()


def test_dropped_connection_and_server_error_are_repeated(monkeypatch: pytest.MonkeyPatch) -> None:
    answers = [httpx.ConnectTimeout("handshake"), 503, 200, 200]
    with _client(monkeypatch, answers) as client:
        assert client.get("https://www.psp.cz/x").status_code == 200
    assert answers == [200]


def test_missing_page_is_not_repeated(monkeypatch: pytest.MonkeyPatch) -> None:
    answers = [404, 200]
    with _client(monkeypatch, answers) as client:
        assert client.get("https://www.psp.cz/x").status_code == 404
    assert answers == [200]


def test_lasting_failure_is_raised(monkeypatch: pytest.MonkeyPatch) -> None:
    answers: list = [httpx.ConnectError("down")] * (len(psp_http.RETRY_WAITS) + 1)
    with _client(monkeypatch, answers) as client, pytest.raises(httpx.ConnectError):
        client.get("https://www.psp.cz/x")
    assert answers == []
