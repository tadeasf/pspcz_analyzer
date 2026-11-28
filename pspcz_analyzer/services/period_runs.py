"""Running whole periods for the period queue (mixed into DataService)."""

import asyncio
from pathlib import Path

from loguru import logger

from pspcz_analyzer.config import DEFAULT_PERIOD
from pspcz_analyzer.models.pipeline_progress import TiskMode
from pspcz_analyzer.models.tisk_models import PeriodData
from pspcz_analyzer.services import llm_issues
from pspcz_analyzer.services.amendments.pipeline import AmendmentPipelineService
from pspcz_analyzer.services.amendments.progress import AmendmentStatus
from pspcz_analyzer.services.period_queue import RunResult
from pspcz_analyzer.services.tisk import TiskPipelineService


def _live(task: asyncio.Task | None) -> list[asyncio.Task]:
    """The task in a list, or nothing when there is none."""
    return [task] if task is not None else []


class PeriodRunsMixin:
    """``pipelines_busy`` and ``run_full_period`` on top of DataService's pipelines."""

    tisk_pipeline: TiskPipelineService
    amendment_pipeline: AmendmentPipelineService
    _refresh_lock: asyncio.Lock
    _periods: dict[int, PeriodData]

    def get_period(self, period: int) -> PeriodData:  # provided by DataReader
        raise NotImplementedError

    def start_tisk_pipeline(  # provided by DataService
        self, period: int, mode: TiskMode = TiskMode.FULL, refresh_active: bool = False
    ) -> bool:
        raise NotImplementedError

    def pipelines_busy(self) -> bool:
        """Whether the daily refresh or any pipeline runs (the period queue waits)."""
        return (
            self._refresh_lock.locked()
            or self.tisk_pipeline.any_running()
            or self.amendment_pipeline.any_running()
        )

    cache_dir: Path

    def _llm_result(self, period: int) -> RunResult:
        """ "failed" when a stage of the run skipped the LLM, so the queue pauses on it."""
        skipped = [i for i in llm_issues.load(self.cache_dir).values() if i["period"] == period]
        if skipped:
            logger.warning(
                "[queue] Period {} ran without the LLM in {} stage(s), pausing",
                period,
                len(skipped),
            )
            return "failed"
        return "done"

    async def run_full_period(self, period: int) -> RunResult:
        """Run the full tisk -> amendment chain for one period and wait for it (queue).

        Loads the period first (downloads its votes), so the chain reaches the
        amendments and the search index. Periods other than the default one are
        dropped from memory afterwards, one queued period at a time.

        Args:
            period: Electoral period.

        Returns:
            "done", "cancelled" (refresh or pause; run it again later) or "failed"
            (an error, or a stage skipped the LLM, which would leave the period unfinished).
        """
        try:
            await asyncio.to_thread(self.get_period, period)
        except Exception:
            logger.opt(exception=True).error("[queue] Cannot load period {}", period)
            return "failed"
        try:
            if not self.start_tisk_pipeline(period, mode=TiskMode.FULL):
                return "failed"
            await asyncio.gather(
                *_live(self.tisk_pipeline.get_task(period)), return_exceptions=True
            )
            result = self.tisk_pipeline.last_result.get(period, "failed")
            if result != "done":
                return result  # type: ignore[return-value]
            # tisk on_complete started the amendment pipeline (unless amendments are off)
            amend_task = self.amendment_pipeline.get_task(period)
            if amend_task is not None:
                await asyncio.gather(amend_task, return_exceptions=True)
                prog = self.amendment_pipeline.progress.get(period)
                match prog.status if prog else None:
                    case AmendmentStatus.CANCELLED:
                        return "cancelled"
                    case AmendmentStatus.FAILED:
                        return "failed"
            return self._llm_result(period)
        finally:
            if period != DEFAULT_PERIOD:
                self._periods.pop(period, None)
