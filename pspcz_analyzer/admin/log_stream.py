"""Backend log capture for the admin: live SSE stream (pipelines page) and search (logs page)."""

import asyncio
import html
import re
from collections import deque
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import TYPE_CHECKING

from loguru import logger

if TYPE_CHECKING:  # loguru's Message/Record types exist only in its stubs
    from loguru import Message, Record

_MAX_BUFFER = 20000  # searchable lines kept in memory (~4 MB)
_LIVE_TAGS = (
    "[tisk pipeline]",
    "[amendment pipeline]",
    "[daily-refresh]",
    "[pipeline-lock]",
    "[runtime-config]",
    "[file-watcher]",
    "[queue]",
    "[llm]",
)
# HTTP access and client chatter: only warnings and errors from these are kept
_NOISY_MODULES = ("uvicorn", "httpx", "httpcore", "watchfiles", "slowapi")
_TAG_RE = re.compile(r"^\[([^\]]{1,40})\]")
WARNING_NO = 30
ERROR_NO = 40


@dataclass(frozen=True, slots=True)
class LogEntry:
    """One captured log line."""

    time: str
    level: str
    level_no: int
    source: str
    message: str

    @property
    def line(self) -> str:
        """The line as the live panel shows it."""
        return f"{self.time[11:]} | {self.level: <8} | {self.message}"


def _source(message: str, module: str) -> str:
    """The ``[tag]`` the message starts with, else the module's last name part."""
    m = _TAG_RE.match(message)
    return m.group(1) if m else module.rsplit(".", 1)[-1]


def _keep(record: "Record") -> bool:
    """INFO and up, without access-log noise below WARNING."""
    if record["level"].no >= WARNING_NO:
        return True
    return not (record["name"] or "").startswith(_NOISY_MODULES)


def search_entries(
    entries: list[LogEntry], query: str = "", min_level: int = 0, source: str = "", limit: int = 500
) -> list[LogEntry]:
    """Newest matching entries first.

    Args:
        entries: Captured entries, oldest first.
        query: Words that must all appear in the message or source (any case).
        min_level: Lowest loguru level number to keep (30 = WARNING).
        source: Exact source, or empty for all.
        limit: Most entries to return.

    Returns:
        Up to ``limit`` matching entries, newest first.
    """
    words = query.lower().split()
    out: list[LogEntry] = []
    for e in reversed(entries):
        if e.level_no < min_level or (source and e.source != source):
            continue
        text = f"{e.source} {e.message}".lower()
        if all(w in text for w in words):
            out.append(e)
            if len(out) >= limit:
                break
    return out


class LogBroadcaster:
    """Captures loguru messages, keeps them for search and streams pipeline lines to SSE."""

    def __init__(self) -> None:
        self._buffer: deque[LogEntry] = deque(maxlen=_MAX_BUFFER)
        self._subscribers: list[asyncio.Queue[str]] = []
        self._sink_id: int | None = None
        self._loop: asyncio.AbstractEventLoop | None = None

    def start(self) -> None:
        """Install the loguru sink (call from the running event loop)."""
        if self._sink_id is not None:
            return
        self._loop = asyncio.get_running_loop()
        self._sink_id = logger.add(self._handle_log, level="INFO", filter=_keep)
        logger.info("[log-stream] Broadcaster started")

    def stop(self) -> None:
        """Remove loguru sink."""
        if self._sink_id is not None:
            logger.remove(self._sink_id)
            self._sink_id = None

    def entries(self) -> list[LogEntry]:
        """Captured entries, oldest first."""
        return list(self._buffer)

    def sources(self) -> list[str]:
        """Distinct sources in the buffer, sorted."""
        return sorted({e.source for e in self._buffer})

    def _handle_log(self, message: "Message") -> None:
        """Loguru sink: buffer the entry, hand pipeline lines to the event loop for SSE."""
        record = message.record
        text = record["message"].strip()
        if not text:
            return
        entry = LogEntry(
            time=record["time"].strftime("%Y-%m-%d %H:%M:%S"),
            level=record["level"].name,
            level_no=record["level"].no,
            source=_source(text, record["name"] or ""),
            message=text,
        )
        self._buffer.append(entry)
        if self._loop is None or self._loop.is_closed():
            return
        if entry.level_no >= WARNING_NO or any(tag in text for tag in _LIVE_TAGS):
            # sinks run in pipeline worker threads; asyncio queues are not thread-safe
            self._loop.call_soon_threadsafe(self._publish, entry.line)

    def _publish(self, line: str) -> None:
        """Put a line on every subscriber queue (event loop thread)."""
        for q in list(self._subscribers):
            try:
                q.put_nowait(line)
            except asyncio.QueueFull:
                self._subscribers.remove(q)

    async def subscribe(self) -> AsyncGenerator[str, None]:
        """Yield pipeline log lines as SSE events wrapped in divs, recent history first."""
        q: asyncio.Queue[str] = asyncio.Queue(maxsize=200)
        self._subscribers.append(q)
        try:
            history = [
                e.line
                for e in self._buffer
                if e.level_no >= WARNING_NO or any(t in e.message for t in _LIVE_TAGS)
            ][-500:]
            for line in history:
                yield f'data: <div class="log-line">{html.escape(line)}</div>\n\n'
            while True:
                line = await q.get()
                yield f'data: <div class="log-line">{html.escape(line)}</div>\n\n'
        finally:
            if q in self._subscribers:
                self._subscribers.remove(q)


# Module-level singleton
log_broadcaster = LogBroadcaster()
