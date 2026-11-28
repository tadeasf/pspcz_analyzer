"""Admin: period queue (run many periods, pause, resume), coverage and LLM issues with retry."""

import asyncio

from fastapi import APIRouter, Form, Request
from fastapi.responses import HTMLResponse

from pspcz_analyzer.admin.routes import templates
from pspcz_analyzer.config import PERIOD_ORGAN_IDS
from pspcz_analyzer.services import llm_issues
from pspcz_analyzer.services.coverage import all_coverage
from pspcz_analyzer.services.data_service import DataService

router = APIRouter(prefix="/admin")


def _queue_partial(request: Request) -> HTMLResponse:
    """The queue card body (polled by the pipelines page and the dashboard)."""
    svc: DataService = request.app.state.data
    return templates.TemplateResponse(
        "partials/queue_status.html",
        {
            "request": request,
            "q": svc.queue.state,
            "running": svc.queue.running,
            "waiting": svc.queue.running
            and svc.queue.state.current is None
            and bool(svc.queue.state.pending)
            and not svc.queue.state.paused,
        },
    )


@router.get("/partials/queue", response_class=HTMLResponse)
async def queue_partial(request: Request) -> HTMLResponse:
    """Queue status partial."""
    return _queue_partial(request)


@router.post("/api/queue/start", response_class=HTMLResponse)
async def queue_start(request: Request, periods: list[int] = Form(...)) -> HTMLResponse:
    """Replace the queue with the checked periods (newest first) and start it."""
    request.app.state.data.queue.start([p for p in periods if p in PERIOD_ORGAN_IDS])
    return _queue_partial(request)


@router.post("/api/queue/add", response_class=HTMLResponse)
async def queue_add(request: Request, periods: list[int] = Form(...)) -> HTMLResponse:
    """Add periods to the queue (from the coverage table)."""
    request.app.state.data.queue.add([p for p in periods if p in PERIOD_ORGAN_IDS])
    return _queue_partial(request)


@router.get("/partials/coverage", response_class=HTMLResponse)
async def coverage_partial(request: Request) -> HTMLResponse:
    """Per-period table of what the cache holds and what is missing."""
    svc: DataService = request.app.state.data
    rows = await asyncio.to_thread(all_coverage, svc.cache_dir)
    return templates.TemplateResponse(
        "partials/coverage.html",
        {
            "request": request,
            "rows": rows,
            "incomplete": [r.period for r in rows if not r.complete],
            "queued": set(svc.queue.state.pending),
        },
    )


@router.post("/api/queue/pause", response_class=HTMLResponse)
async def queue_pause(request: Request) -> HTMLResponse:
    """Pause the queue; the running period is stopped and stays queued."""
    request.app.state.data.queue.pause()
    return _queue_partial(request)


@router.post("/api/queue/resume", response_class=HTMLResponse)
async def queue_resume(request: Request) -> HTMLResponse:
    """Continue a paused queue."""
    request.app.state.data.queue.resume()
    return _queue_partial(request)


@router.post("/api/queue/clear", response_class=HTMLResponse)
async def queue_clear(request: Request) -> HTMLResponse:
    """Drop the queue (the running period is stopped)."""
    request.app.state.data.queue.clear()
    return _queue_partial(request)


@router.get("/partials/llm-issues", response_class=HTMLResponse)
async def llm_issues_partial(request: Request) -> HTMLResponse:
    """Alert listing LLM work that did not happen, each with a retry button."""
    svc: DataService = request.app.state.data
    issues = sorted(
        llm_issues.load(svc.cache_dir).values(),
        key=lambda i: (-i["period"], i["pipeline_type"]),
    )
    return templates.TemplateResponse(
        "partials/llm_issues.html", {"request": request, "issues": issues}
    )
