"""Admin: searchable backend logs and the LLM status card with a "Test now" button."""

import asyncio

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse
from loguru import logger

from pspcz_analyzer.admin.auth import get_session_username
from pspcz_analyzer.admin.log_stream import ERROR_NO, WARNING_NO, log_broadcaster, search_entries
from pspcz_analyzer.admin.routes import templates
from pspcz_analyzer.config import LLM_PROBE_TIMEOUT
from pspcz_analyzer.services import llm_issues
from pspcz_analyzer.services.data_service import DataService
from pspcz_analyzer.services.llm import create_llm_client
from pspcz_analyzer.services.llm.health import failures

router = APIRouter(prefix="/admin")

LEVELS = {"": 0, "warning": WARNING_NO, "error": ERROR_NO}


def _llm_state(stats: dict) -> tuple[str, str]:
    """``(badge class, label)`` for the LLM status card."""
    if stats["in_a_row"]:
        return "badge-error", f"Failing ({stats['in_a_row']}/{stats['limit']} in a row)"
    probe = stats["last_probe"]
    if probe and not probe["ok"] and not stats["last_ok_at"]:
        return "badge-error", "Test failed"
    if stats["last_ok_at"] or (probe and probe["ok"]):
        return "badge-success", "Answering"
    return "badge-idle", "No request yet"


def _llm_status(request: Request, note: str = "") -> HTMLResponse:
    """Render the LLM status card body."""
    svc: DataService = request.app.state.data
    stats = failures.snapshot()
    try:
        client = create_llm_client()
        target = {"provider": client.provider, "model": client.model, "url": client.base_url}
    except ValueError as exc:
        target = {"provider": "?", "model": "?", "url": str(exc)}
    badge, label = _llm_state(stats)
    return templates.TemplateResponse(
        "partials/llm_status.html",
        {
            "request": request,
            "s": stats,
            "target": target,
            "badge": badge,
            "label": label,
            "note": note,
            "probe_timeout": LLM_PROBE_TIMEOUT,
            "issues": len(llm_issues.load(svc.cache_dir)),
        },
    )


@router.get("/partials/llm-status", response_class=HTMLResponse)
async def llm_status_partial(request: Request) -> HTMLResponse:
    """LLM status card body (polled by the dashboard and the logs page)."""
    return _llm_status(request)


@router.post("/api/llm/test", response_class=HTMLResponse)
async def llm_test(request: Request) -> HTMLResponse:
    """Send one test completion now and show the result in the status card."""
    try:
        client = create_llm_client()
    except ValueError as exc:
        return _llm_status(request, f"Cannot create the LLM client: {exc}")
    ok = await asyncio.to_thread(client.is_available, 1)
    logger.info("[llm] Manual test from admin: {}", "answered" if ok else "failed")
    return _llm_status(request, "Test answered" if ok else "Test failed, see the last test row")


@router.get("/logs", response_class=HTMLResponse)
async def logs_page(request: Request) -> HTMLResponse:
    """Searchable backend logs."""
    return templates.TemplateResponse(
        "logs.html",
        {
            "request": request,
            "admin_user": get_session_username(request),
            "sources": log_broadcaster.sources(),
        },
    )


@router.get("/partials/logs", response_class=HTMLResponse)
async def logs_partial(
    request: Request, q: str = "", level: str = "", source: str = ""
) -> HTMLResponse:
    """Matching log lines, newest first."""
    entries = log_broadcaster.entries()
    found = search_entries(entries, q[:200], LEVELS.get(level, 0), source[:60])
    return templates.TemplateResponse(
        "partials/log_results.html",
        {
            "request": request,
            "found": found,
            "total": len(entries),
            "oldest": entries[0].time if entries else "",
        },
    )
