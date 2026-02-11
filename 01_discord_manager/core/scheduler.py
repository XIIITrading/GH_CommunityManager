"""
APScheduler configuration and job management.
Supports both YAML-based static jobs and Notion-based dynamic jobs.
"""
import importlib
from datetime import datetime
from functools import partial
from typing import Any, Callable

from apscheduler.jobstores.base import JobLookupError
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger

from utils.logger import get_logger

log = get_logger(__name__)

# Maps YAML automation module keys to importable Python paths
AUTOMATION_MODULES = {
    "reminders": "automations.reminders",
}


def _resolve_automation(automation_str: str) -> Callable:
    """
    Resolve 'module.function' string to a callable.
    Example: 'reminders.trading_room_open' -> automations.reminders.trading_room_open
    """
    parts = automation_str.split(".")
    if len(parts) != 2:
        raise ValueError(f"Invalid automation reference '{automation_str}'. Expected 'module.function'")

    module_key, func_name = parts
    module_path = AUTOMATION_MODULES.get(module_key)
    if module_path is None:
        raise ValueError(f"Unknown automation module '{module_key}'. Known: {list(AUTOMATION_MODULES.keys())}")

    module = importlib.import_module(module_path)
    func = getattr(module, func_name, None)
    if func is None:
        raise ValueError(f"Function '{func_name}' not found in module '{module_path}'")

    return func


class SchedulerManager:
    """Manages APScheduler with support for both YAML and Notion-driven jobs."""

    def __init__(self, timezone: str = "US/Eastern"):
        self._timezone = timezone
        self._scheduler = BackgroundScheduler(timezone=timezone)
        self._notion_sync = None
        self._queue_processor = None

    def load_yaml_jobs(self, schedules_config: dict, poster: Any, config: dict) -> int:
        """
        Load static jobs from schedules.yaml (fallback mode).
        Returns count of jobs loaded.
        """
        jobs = schedules_config.get("jobs", {})
        loaded = 0

        for job_id, job_config in jobs.items():
            if not job_config.get("enabled", True):
                log.info("yaml_job_skipped_disabled", job_id=job_id)
                continue

            if job_config.get("type", "cron") != "cron":
                log.warning("unsupported_job_type", job_id=job_id, type=job_config.get("type"))
                continue

            automation_str = job_config.get("automation", "")
            try:
                func = _resolve_automation(automation_str)
            except ValueError as exc:
                log.error("yaml_job_resolution_failed", job_id=job_id, error=str(exc))
                continue

            trigger_kwargs = {}
            for field in ("day_of_week", "hour", "minute", "month", "day"):
                if field in job_config:
                    trigger_kwargs[field] = job_config[field]

            trigger = CronTrigger(timezone=self._timezone, **trigger_kwargs)
            params = job_config.get("params", {})
            job_func = partial(func, poster=poster, config=config, **params)

            yaml_job_id = f"yaml_{job_id}"
            self._scheduler.add_job(
                job_func,
                trigger=trigger,
                id=yaml_job_id,
                name=job_id,
                replace_existing=True,
            )

            log.info("yaml_job_registered", job_id=yaml_job_id, automation=automation_str)
            loaded += 1

        log.info("yaml_jobs_loaded", count=loaded)
        return loaded

    def setup_notion_sync(
        self,
        notion_client: Any,
        discord_poster: Any,
        channels_config: dict,
        schedules_db_id: str,
        queue_db_id: str,
        poll_schedules_interval: int = 300,
        poll_queue_interval: int = 30,
        recovery_interval: int = 600,
    ) -> None:
        """Set up Notion polling jobs."""
        from core.notion_sync import NotionQueueProcessor, NotionScheduleSync

        self._notion_sync = NotionScheduleSync(
            notion_client=notion_client,
            scheduler_manager=self,
            discord_poster=discord_poster,
            channels_config=channels_config,
            schedules_db_id=schedules_db_id,
            timezone_str=self._timezone,
        )

        self._queue_processor = NotionQueueProcessor(
            notion_client=notion_client,
            discord_poster=discord_poster,
            channels_config=channels_config,
            queue_db_id=queue_db_id,
        )

        # Register poll loops as APScheduler interval jobs
        self._scheduler.add_job(
            self._notion_sync.sync,
            trigger="interval",
            seconds=poll_schedules_interval,
            id="notion_schedule_sync",
            name="Notion Schedule Sync",
            next_run_time=datetime.now(),
            replace_existing=True,
        )

        self._scheduler.add_job(
            self._queue_processor.process,
            trigger="interval",
            seconds=poll_queue_interval,
            id="notion_queue_processor",
            name="Notion Queue Processor",
            next_run_time=datetime.now(),
            replace_existing=True,
        )

        self._scheduler.add_job(
            self._queue_processor.recover_stuck,
            trigger="interval",
            seconds=recovery_interval,
            id="notion_queue_recovery",
            name="Notion Queue Recovery",
            replace_existing=True,
        )

        log.info("notion_sync_configured",
                 poll_schedules=poll_schedules_interval,
                 poll_queue=poll_queue_interval,
                 recovery=recovery_interval)

    def add_job(self, job_id: str, func: Callable, trigger: Any, name: str = "") -> None:
        """Add a single job dynamically (used by NotionScheduleSync)."""
        self._scheduler.add_job(
            func,
            trigger=trigger,
            id=job_id,
            name=name or job_id,
            replace_existing=True,
            max_instances=1,
        )

    def remove_job(self, job_id: str) -> None:
        """Remove a job by ID."""
        try:
            self._scheduler.remove_job(job_id)
        except JobLookupError:
            pass

    def get_jobs(self) -> list:
        """Return all scheduled jobs."""
        return self._scheduler.get_jobs()

    def start(self) -> None:
        """Start the scheduler."""
        self._scheduler.start()
        log.info("scheduler_started", total_jobs=len(self._scheduler.get_jobs()))

    def shutdown(self) -> None:
        """Gracefully shut down the scheduler."""
        if self._scheduler.running:
            self._scheduler.shutdown(wait=False)
            log.info("scheduler_shutdown")
