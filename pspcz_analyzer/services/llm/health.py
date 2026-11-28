"""Is the LLM backend answering? Failure counting and a real test completion.

On 20 Nov 2026 the hlidacstatu proxy kept answering ``/models`` in 0.1 s while every chat
completion timed out; the pipelines went on and stored empty results. Now:

- ``is_available()`` sends a tiny completion (``probe_completion``) instead of listing models;
- a request that hit an outage error is repeated ``LLM_OUTAGE_RETRIES`` times with growing
  pauses, so a short blip of the shared backend does not skip the tisk;
- each failed request (timeout, connection error, HTTP 5xx or 429) is logged at WARNING and
  counted across threads and clients; a successful reply resets the count;
- after ``LLM_MAX_CONSECUTIVE_FAILURES`` in a row the request raises ``LLMUnavailable``,
  which the pipelines re-raise so a run stops instead of continuing without the model.
"""

import threading
import time
from datetime import datetime

import httpx
from loguru import logger

from pspcz_analyzer.config import (
    LLM_ENABLE_THINKING,
    LLM_MAX_CONSECUTIVE_FAILURES,
    LLM_PROBE_ATTEMPTS,
    LLM_PROBE_TIMEOUT,
)


class LLMUnavailable(Exception):
    """The LLM backend failed LLM_MAX_CONSECUTIVE_FAILURES requests in a row."""


def _now() -> str:
    """Local time for the admin LLM status card."""
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


class FailureCounter:
    """Consecutive failed LLM requests and request stats, shared by all threads of the process.

    The stats feed the admin LLM status card (``snapshot``).
    """

    def __init__(self, limit: int) -> None:
        self.limit = limit
        self._count = 0
        self._lock = threading.Lock()
        self._stats: dict = {}
        self._clear_stats()

    def _clear_stats(self) -> None:
        self._stats = {
            "in_flight": 0,
            "ok": 0,
            "failed": 0,
            "rejected": 0,
            "last_ok_at": None,
            "last_failure_at": None,
            "last_failure": None,
            "last_probe": None,
        }

    def started(self) -> None:
        """A generation request was sent."""
        with self._lock:
            self._stats["in_flight"] += 1

    def finished(self) -> None:
        """A generation request came back (answered or failed)."""
        with self._lock:
            self._stats["in_flight"] = max(0, self._stats["in_flight"] - 1)

    def ok(self) -> None:
        """A request got an HTTP answer: the backend is up."""
        with self._lock:
            self._count = 0
            self._stats["ok"] += 1
            self._stats["last_ok_at"] = _now()

    def rejected(self, reason: str) -> None:
        """The backend answered but refused this request (HTTP 4xx): up, the prompt is the problem.

        Args:
            reason: Short description (HTTP status).
        """
        with self._lock:
            self._count = 0
            self._stats["rejected"] += 1
            self._stats["last_failure_at"] = _now()
            self._stats["last_failure"] = f"rejected: {reason}"

    def failed(self, prefix: str, reason: str) -> None:
        """Log a failed request and stop the run when too many failed in a row.

        Args:
            prefix: Log prefix of the client (provider).
            reason: Short description (exception type and message, or HTTP status).

        Raises:
            LLMUnavailable: This was the ``limit``-th failure in a row.
        """
        with self._lock:
            self._count += 1
            count = self._count
            self._stats["failed"] += 1
            self._stats["last_failure_at"] = _now()
            self._stats["last_failure"] = reason
        logger.warning(
            "{} LLM request failed ({}/{} in a row): {}", prefix, count, self.limit, reason
        )
        if count >= self.limit:
            raise LLMUnavailable(f"{count} LLM requests in a row failed, last: {reason}")

    def probed(self, answered: bool, seconds: float, error: str = "") -> None:
        """Remember the last availability test completion.

        Args:
            answered: The model replied.
            seconds: How long the test took.
            error: Why it failed (empty when it answered).
        """
        with self._lock:
            self._stats["last_probe"] = {
                "at": _now(),
                "ok": answered,
                "seconds": round(seconds, 1),
                "error": error,
            }

    def snapshot(self) -> dict:
        """Current stats plus the consecutive failure count, for the admin status card."""
        with self._lock:
            return {**self._stats, "in_a_row": self._count, "limit": self.limit}

    def reset(self) -> None:
        """Forget earlier failures and stats (tests, a new run)."""
        with self._lock:
            self._count = 0
            self._clear_stats()


failures = FailureCounter(LLM_MAX_CONSECUTIVE_FAILURES)
PROBE_RETRY_PAUSE = 10.0  # seconds between test completions
OUTAGE_RETRY_PAUSE = 10.0  # first pause before repeating a request after an outage error


def outage_pause(attempt: int) -> float:
    """Seconds to wait before repeat ``attempt`` (1, 2, ...) of a failed request: 10, 20, 40, 60."""
    return min(60.0, OUTAGE_RETRY_PAUSE * 2 ** (attempt - 1))


def is_outage(exc: Exception) -> bool:
    """Whether a request error means the backend is down (not a rejected prompt).

    Args:
        exc: The error of an ``httpx`` request.

    Returns:
        True for timeouts, connection errors, HTTP 5xx and 429; False for other 4xx.
    """
    if isinstance(exc, httpx.HTTPStatusError):
        code = exc.response.status_code
        return code >= 500 or code == 429
    return isinstance(exc, httpx.TransportError)


def describe(exc: Exception) -> str:
    """Short reason for logs: exception type, HTTP status or message."""
    if isinstance(exc, httpx.HTTPStatusError):
        return f"HTTP {exc.response.status_code}"
    return f"{type(exc).__name__}: {exc}"[:200]


def _probe_once(url: str, headers: dict[str, str], payload: dict, key: str) -> bool:
    """One test completion; True when the reply carries ``key``."""
    start = time.monotonic()
    try:
        resp = httpx.post(url, headers=headers, json=payload, timeout=LLM_PROBE_TIMEOUT)
        resp.raise_for_status()
        answered = key in resp.json()
    except (httpx.HTTPError, ValueError) as exc:
        seconds = time.monotonic() - start
        logger.warning("[llm] test completion failed after {:.1f} s: {}", seconds, describe(exc))
        failures.probed(False, seconds, describe(exc))
        return False
    seconds = time.monotonic() - start
    logger.info("[llm] test completion answered in {:.1f} s", seconds)
    failures.probed(answered, seconds, "" if answered else f"reply without {key!r}")
    return answered


def probe_completion(
    base_url: str,
    headers: dict[str, str],
    model: str,
    openai_compat: bool,
    attempts: int = LLM_PROBE_ATTEMPTS,
) -> bool:
    """Ask the model for a one-word reply; any generated answer within the timeout is up.

    A shared backend busy with other work can miss one test, so it is tried
    ``LLM_PROBE_ATTEMPTS`` times, ``PROBE_RETRY_PAUSE`` seconds apart.

    Args:
        base_url: API base URL (without trailing slash).
        headers: Request headers (auth).
        model: Model name.
        openai_compat: ``/chat/completions`` when True, native Ollama ``/api/generate`` else.
        attempts: Test completions before giving up (the admin "Test now" button sends one).

    Returns:
        True when the backend generated a reply within ``LLM_PROBE_TIMEOUT`` seconds.
    """
    if openai_compat:
        url = f"{base_url}/chat/completions"
        payload: dict = {
            "model": model,
            "messages": [{"role": "user", "content": "Odpověz jedním slovem: ahoj"}],
            "max_tokens": 8,
            "stream": False,
        }
        if LLM_ENABLE_THINKING:
            payload["chat_template_kwargs"] = {"enable_thinking": LLM_ENABLE_THINKING == "1"}
        key = "choices"
    else:
        url = f"{base_url}/api/generate"
        payload = {"model": model, "prompt": "ahoj", "stream": False, "options": {"num_predict": 8}}
        key = "response"
    for attempt in range(1, attempts + 1):
        if _probe_once(url, headers, payload, key):
            return True
        if attempt < attempts:
            time.sleep(PROBE_RETRY_PAUSE)
    return False
