"""Backend entrypoint – admin dashboard with pipeline management."""

from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI
from loguru import logger
from slowapi.errors import RateLimitExceeded
from starlette.responses import RedirectResponse

from pspcz_analyzer.admin.auth import AdminAuthMiddleware
from pspcz_analyzer.admin.corrections import router as corrections_router
from pspcz_analyzer.admin.log_stream import log_broadcaster
from pspcz_analyzer.admin.logs_routes import router as logs_router
from pspcz_analyzer.admin.pipeline_history import PipelineHistory
from pspcz_analyzer.admin.queue_routes import router as queue_router
from pspcz_analyzer.admin.routes import router as admin_router
from pspcz_analyzer.config import ADMIN_PASSWORD_HASH, ADMIN_PORT, DEFAULT_PERIOD, DEV
from pspcz_analyzer.logging_config import setup_logging
from pspcz_analyzer.rate_limit import html_rate_limit_exceeded_handler, limiter
from pspcz_analyzer.services.daily_refresh_service import DailyRefreshService
from pspcz_analyzer.services.data_service import DataService
from pspcz_analyzer.services.runtime_config import (
    apply_runtime_config,
    load_runtime_config,
)

setup_logging()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Initialize pipeline data service, log broadcaster, and daily refresh."""
    # First, so the admin logs page also has the startup lines
    log_broadcaster.start()
    # Load and apply runtime config overrides
    if not ADMIN_PASSWORD_HASH:
        logger.warning("ADMIN_PASSWORD_HASH not set – admin login will reject all passwords")

    svc = DataService()
    runtime_config = load_runtime_config(svc.cache_dir)
    apply_runtime_config(runtime_config)

    svc.initialize(period=DEFAULT_PERIOD)
    app.state.data = svc
    app.state.pipeline_history = PipelineHistory()
    logger.info("Backend data service initialized.")

    # Start background tisk pipeline for all periods (newest first)
    svc.start_all_tisk_pipelines()
    # Continue a queue left by the previous run (it waits for the startup run)
    svc.queue.ensure_running()

    # Start daily data refresh scheduler
    refresh_svc = DailyRefreshService(svc)
    refresh_svc.start()
    app.state.refresh = refresh_svc

    yield

    # Graceful shutdown: request cooperative cancellation of both
    # pipelines, then wait for their worker threads to drain
    await refresh_svc.stop()
    await svc.queue.stop()
    svc.tisk_pipeline.cancel_all()
    svc.amendment_pipeline.cancel_all()
    await svc.tisk_pipeline.wait_stopped()
    await svc.amendment_pipeline.wait_stopped()
    log_broadcaster.stop()


app = FastAPI(
    title="PSP.cz Analyzer – Admin Backend",
    description="Pipeline management and admin dashboard",
    version="0.1.0",
    lifespan=lifespan,
    docs_url=None,
    redoc_url=None,
)

# Security: rate limiting (login brute-force protection; 60/min default elsewhere)
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, html_rate_limit_exceeded_handler)  # type: ignore[arg-type]

# Admin auth: IP whitelist + session
app.add_middleware(AdminAuthMiddleware)

# Mount admin routes
app.include_router(admin_router)
app.include_router(corrections_router)
app.include_router(queue_router)
app.include_router(logs_router)


@app.get("/")
async def root_redirect() -> RedirectResponse:
    """Redirect bare root to admin dashboard."""
    return RedirectResponse(url="/admin/", status_code=307)


def main() -> None:
    """Run the backend admin server."""
    uvicorn.run(
        "pspcz_analyzer.main_backend:app",
        host="0.0.0.0",
        port=ADMIN_PORT,
        reload=DEV,
    )


if __name__ == "__main__":
    main()
