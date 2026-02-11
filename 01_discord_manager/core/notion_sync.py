"""
Notion -> APScheduler sync engine.
Polls Notion databases and manages Discord posting jobs dynamically.

Two poll loops:
  1. NotionScheduleSync - syncs recurring schedules every 5 minutes
  2. NotionQueueProcessor - processes one-off posts every 30 seconds
"""
import asyncio
import json
import sys
from datetime import datetime, timedelta, timezone
from functools import partial
from typing import TYPE_CHECKING

from apscheduler.triggers.cron import CronTrigger


class _QuietEventLoopPolicy(asyncio.DefaultEventLoopPolicy):
    """Custom event loop policy that silences the Windows 'Event loop is closed' error.

    On Windows, Python's ProactorEventLoop raises RuntimeError('Event loop is closed')
    when SSL transports try to call `call_soon()` during garbage collection after
    the loop is already closed. This is a well-known CPython bug:
    https://github.com/python/cpython/issues/83413

    This policy creates loops with a patched `close()` that suppresses the error.
    """

    def new_event_loop(self):
        loop = super().new_event_loop()
        if sys.platform == "win32":
            _original_close = loop.close

            def _quiet_close():
                # Suppress the RuntimeError that fires from SSL cleanup
                _original_close()

            # Patch call_soon to silently ignore calls after close
            _original_call_soon = loop.call_soon

            def _safe_call_soon(callback, *args, context=None):
                try:
                    if context is not None:
                        return _original_call_soon(callback, *args, context=context)
                    return _original_call_soon(callback, *args)
                except RuntimeError:
                    pass  # Silently ignore "Event loop is closed"

            loop.call_soon = _safe_call_soon
        return loop


def _safe_async_run(coro):
    """Run an async coroutine safely, avoiding Windows event loop errors."""
    policy = _QuietEventLoopPolicy()
    loop = policy.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(coro)
    finally:
        try:
            loop.run_until_complete(loop.shutdown_asyncgens())
            loop.run_until_complete(loop.shutdown_default_executor())
        except Exception:
            pass
        finally:
            asyncio.set_event_loop(None)
            loop.close()

from core.notion_client import (
    NotionAPIError,
    NotionClient,
    build_date_property,
    build_rich_text_property,
    build_select_property,
    extract_files,
)
from models.notion_models import (
    FileAttachment,
    PostStatus,
    QueuedPost,
    RecurringSchedule,
)
from utils.logger import get_logger

if TYPE_CHECKING:
    from core.discord_poster import DiscordPoster
    from core.scheduler import SchedulerManager

log = get_logger(__name__)

NOTION_JOB_PREFIX = "notion_"


def parse_cron_expression(expr: str) -> dict:
    """
    Parse a cron string into CronTrigger kwargs.
    Full format: 'minute hour day month day_of_week'
    Example: '15 6 * * mon,wed' -> {minute: 15, hour: 6, day: '*', month: '*', day_of_week: 'mon,wed'}

    Also handles short forms where Notion strips '*' characters:
      '50 12 tue'       -> minute=50, hour=12, day=*, month=*, day_of_week=tue
      '15 6 mon,wed'    -> minute=15, hour=6, day=*, month=*, day_of_week=mon,wed
      '0 20 sun'        -> minute=0, hour=20, day=*, month=*, day_of_week=sun
    """
    parts = expr.strip().split()
    if len(parts) == 5:
        pass  # Full 5-field cron, use as-is
    elif len(parts) == 3:
        # Short form: minute hour day_of_week (Notion stripped the * fields)
        parts = [parts[0], parts[1], "*", "*", parts[2]]
    elif len(parts) == 4:
        # 4 fields: assume minute hour day/month day_of_week
        # Most likely: minute hour * day_of_week with one * kept
        if parts[2] == "*":
            parts = [parts[0], parts[1], "*", "*", parts[3]]
        else:
            parts = [parts[0], parts[1], parts[2], "*", parts[3]]
    else:
        raise ValueError(f"Invalid cron expression '{expr}'. Expected 3-5 fields: minute hour [day] [month] day_of_week")
    return {
        "minute": parts[0],
        "hour": parts[1],
        "day": parts[2],
        "month": parts[3],
        "day_of_week": parts[4],
    }


class NotionScheduleSync:
    """Syncs 'Discord Recurring Schedules' database with APScheduler jobs."""

    def __init__(
        self,
        notion_client: NotionClient,
        scheduler_manager: "SchedulerManager",
        discord_poster: "DiscordPoster",
        channels_config: dict,
        schedules_db_id: str,
        timezone_str: str = "US/Eastern",
    ):
        self._notion = notion_client
        self._scheduler = scheduler_manager
        self._poster = discord_poster
        self._channels = channels_config.get("channels", channels_config)
        self._db_id = schedules_db_id
        self._timezone = timezone_str
        self._known_hashes: dict[str, str] = {}

    def sync(self) -> None:
        """Called by APScheduler (sync wrapper for the async implementation)."""
        _safe_async_run(self._sync_async())

    async def _sync_async(self) -> None:
        """Query Notion and reconcile with current scheduler jobs."""
        try:
            pages = await self._notion.query_database(self._db_id)
        except NotionAPIError as exc:
            log.error("notion_schedule_sync_failed", error=str(exc))
            return

        seen_page_ids: set[str] = set()

        for page in pages:
            try:
                schedule = RecurringSchedule.from_notion_page(page)
            except Exception as exc:
                log.error("notion_schedule_parse_error", page_id=page.get("id"), error=str(exc))
                continue

            seen_page_ids.add(schedule.page_id)
            job_id = f"{NOTION_JOB_PREFIX}{schedule.page_id}"
            current_hash = schedule.config_hash()
            previous_hash = self._known_hashes.get(schedule.page_id)

            if schedule.enabled:
                if previous_hash is None:
                    # New job — register it
                    self._register_cron_job(job_id, schedule)
                    self._known_hashes[schedule.page_id] = current_hash
                    log.info("notion_job_added", job_id=job_id, name=schedule.name)
                elif current_hash != previous_hash:
                    # Config changed — re-register
                    self._scheduler.remove_job(job_id)
                    self._register_cron_job(job_id, schedule)
                    self._known_hashes[schedule.page_id] = current_hash
                    log.info("notion_job_updated", job_id=job_id, name=schedule.name)
                # else: no change, skip
            else:
                # Disabled — remove if exists
                if previous_hash is not None:
                    self._scheduler.remove_job(job_id)
                    del self._known_hashes[schedule.page_id]
                    log.info("notion_job_disabled", job_id=job_id, name=schedule.name)

        # Remove jobs for pages that were deleted from Notion
        for page_id in list(self._known_hashes.keys()):
            if page_id not in seen_page_ids:
                job_id = f"{NOTION_JOB_PREFIX}{page_id}"
                self._scheduler.remove_job(job_id)
                del self._known_hashes[page_id]
                log.info("notion_job_removed_deleted_row", job_id=job_id)

        log.info("notion_schedule_sync_complete",
                 active_jobs=len(self._known_hashes),
                 total_rows=len(pages))

    def _register_cron_job(self, job_id: str, schedule: RecurringSchedule) -> None:
        """Register a cron job in APScheduler for this schedule."""
        try:
            cron_kwargs = parse_cron_expression(schedule.cron_expression)
        except ValueError as exc:
            log.error("invalid_cron", job_id=job_id, cron=schedule.cron_expression, error=str(exc))
            return

        trigger = CronTrigger(timezone=self._timezone, **cron_kwargs)

        job_func = partial(
            self._execute_scheduled_post,
            schedule_page_id=schedule.page_id,
            channel=schedule.channel,
            persona=schedule.persona,
            message=schedule.message,
            embed_title=schedule.embed_title,
            embed_description=schedule.embed_description,
            embed_color=schedule.embed_color,
        )

        self._scheduler.add_job(
            job_id=job_id,
            func=job_func,
            trigger=trigger,
            name=schedule.name,
        )

    def _execute_scheduled_post(
        self,
        schedule_page_id: str,
        channel: str,
        persona: str,
        message: str,
        embed_title: str | None,
        embed_description: str | None,
        embed_color: str | None,
    ) -> None:
        """Called by APScheduler when a cron job fires. Sync wrapper."""
        _safe_async_run(self._execute_async(
            schedule_page_id, channel, persona, message,
            embed_title, embed_description, embed_color,
        ))

    async def _execute_async(
        self,
        schedule_page_id: str,
        channel: str,
        persona: str,
        message: str,
        embed_title: str | None,
        embed_description: str | None,
        embed_color: str | None,
    ) -> None:
        """Execute a scheduled post: send to Discord, update Notion."""
        channel_data = self._channels.get(channel)
        if not channel_data:
            log.error("notion_job_unknown_channel", channel=channel)
            await self._update_last_status(schedule_page_id, "failed")
            return

        webhook_url = channel_data["webhook_url"]

        # Re-fetch page for fresh file URLs
        try:
            page = await self._notion.get_page(schedule_page_id)
            file_urls = extract_files(page, "Attachment")
        except NotionAPIError:
            file_urls = []

        # Build embed if embed_title is set
        embed = None
        if embed_title:
            color = int(embed_color.lstrip("#"), 16) if embed_color else 0x2F3136
            embed = {
                "title": embed_title,
                "description": embed_description or "",
                "color": color,
                "footer": {"text": "Growth Hub Trading Education"},
            }

        # Send to Discord
        if file_urls:
            success = await self._poster.download_and_send(
                webhook_url, message, persona, embed, file_urls
            )
        elif embed:
            success = await self._poster.send_message(
                webhook_url, message, persona, embed=embed
            )
        else:
            success = await self._poster.send_message(
                webhook_url, message, persona
            )

        status = "success" if success else "failed"
        await self._update_last_status(schedule_page_id, status)
        log.info("notion_scheduled_post_executed",
                 page_id=schedule_page_id, channel=channel, status=status)

    async def _update_last_status(self, page_id: str, status: str) -> None:
        """Update the Last Run and Last Status fields in Notion."""
        try:
            await self._notion.update_page(page_id, {
                "Last Run": build_date_property(datetime.now(timezone.utc)),
                "Last Status": build_select_property(status),
            })
        except NotionAPIError as exc:
            log.error("notion_status_update_failed", page_id=page_id, error=str(exc))


class NotionQueueProcessor:
    """Processes one-off posts from 'Discord Post Queue' database."""

    def __init__(
        self,
        notion_client: NotionClient,
        discord_poster: "DiscordPoster",
        channels_config: dict,
        queue_db_id: str,
    ):
        self._notion = notion_client
        self._poster = discord_poster
        self._channels = channels_config.get("channels", channels_config)
        self._db_id = queue_db_id

    def process(self) -> None:
        """Called by APScheduler. Sync wrapper."""
        _safe_async_run(self._process_async())

    async def _process_async(self) -> None:
        """Find queued posts ready to send and process them."""
        try:
            pages = await self._notion.query_database(
                self._db_id,
                filter={
                    "property": "Status",
                    "select": {"equals": "queued"},
                },
            )
        except NotionAPIError as exc:
            log.error("notion_queue_poll_failed", error=str(exc))
            return

        now = datetime.now(timezone.utc)
        threshold = now + timedelta(seconds=30)

        for page in pages:
            try:
                post = QueuedPost.from_notion_page(page)
            except Exception as exc:
                log.error("notion_queue_parse_error", page_id=page.get("id"), error=str(exc))
                continue

            # Check if it's time to send
            if post.scheduled_for:
                scheduled_utc = post.scheduled_for
                if scheduled_utc.tzinfo is None:
                    # Naive datetime — assume US/Eastern
                    from zoneinfo import ZoneInfo
                    scheduled_utc = scheduled_utc.replace(tzinfo=ZoneInfo("US/Eastern"))
                # Convert to UTC for comparison
                scheduled_utc = scheduled_utc.astimezone(timezone.utc)
                if scheduled_utc > threshold:
                    continue

            await self._process_post(post)

    async def _process_post(self, post: QueuedPost) -> None:
        """Send a single queued post to Discord."""
        # Mark as sending (lock)
        try:
            await self._notion.update_page(post.page_id, {
                "Status": build_select_property("sending"),
            })
        except NotionAPIError as exc:
            log.error("notion_queue_lock_failed", page_id=post.page_id, error=str(exc))
            return

        channel_data = self._channels.get(post.channel)
        if not channel_data:
            await self._mark_failed(post.page_id, f"Unknown channel: {post.channel}")
            return

        webhook_url = channel_data["webhook_url"]

        # Re-fetch for fresh file URLs
        file_urls = []
        if post.attachments:
            try:
                fresh_page = await self._notion.get_page(post.page_id)
                file_urls = extract_files(fresh_page, "Attachments")
            except NotionAPIError:
                pass

        # Build embed if needed
        embed = None
        if post.embed_title:
            color = int(post.embed_color.lstrip("#"), 16) if post.embed_color else 0x2F3136
            embed = {
                "title": post.embed_title,
                "description": post.embed_description or "",
                "color": color,
                "footer": {"text": "Growth Hub Trading Education"},
            }
            if post.embed_fields:
                try:
                    embed["fields"] = json.loads(post.embed_fields)
                except json.JSONDecodeError:
                    log.warning("invalid_embed_fields_json", page_id=post.page_id)

        # Send to Discord
        try:
            if file_urls:
                success = await self._poster.download_and_send(
                    webhook_url, post.message, post.persona, embed, file_urls
                )
            elif embed:
                success = await self._poster.send_message(
                    webhook_url, post.message, post.persona, embed=embed
                )
            else:
                success = await self._poster.send_message(
                    webhook_url, post.message, post.persona
                )
        except Exception as exc:
            await self._mark_failed(post.page_id, str(exc))
            return

        if success:
            await self._mark_sent(post.page_id)
            log.info("notion_queued_post_sent", page_id=post.page_id, channel=post.channel)
        else:
            await self._mark_failed(post.page_id, "Discord webhook returned non-204 status")

    async def _mark_sent(self, page_id: str) -> None:
        """Update Notion page to 'sent' status."""
        try:
            await self._notion.update_page(page_id, {
                "Status": build_select_property("sent"),
                "Sent At": build_date_property(datetime.now(timezone.utc)),
            })
        except NotionAPIError as exc:
            log.error("notion_mark_sent_failed", page_id=page_id, error=str(exc))

    async def _mark_failed(self, page_id: str, error_msg: str) -> None:
        """Update Notion page to 'failed' status with error message."""
        log.error("notion_queued_post_failed", page_id=page_id, error=error_msg)
        try:
            await self._notion.update_page(page_id, {
                "Status": build_select_property("failed"),
                "Error Message": build_rich_text_property(error_msg[:2000]),
            })
        except NotionAPIError as exc:
            log.error("notion_mark_failed_failed", page_id=page_id, error=str(exc))

    def recover_stuck(self) -> None:
        """Called by APScheduler. Resets posts stuck in 'sending' for >5 min."""
        _safe_async_run(self._recover_stuck_async())

    async def _recover_stuck_async(self) -> None:
        """Find posts in 'sending' state for too long and reset to 'queued'."""
        try:
            pages = await self._notion.query_database(
                self._db_id,
                filter={
                    "property": "Status",
                    "select": {"equals": "sending"},
                },
            )
        except NotionAPIError as exc:
            log.error("notion_recovery_poll_failed", error=str(exc))
            return

        cutoff = datetime.now(timezone.utc) - timedelta(minutes=5)

        for page in pages:
            last_edited = page.get("last_edited_time", "")
            if not last_edited:
                continue
            try:
                edited_dt = datetime.fromisoformat(last_edited.replace("Z", "+00:00"))
            except ValueError:
                continue

            if edited_dt < cutoff:
                page_id = page["id"]
                try:
                    await self._notion.update_page(page_id, {
                        "Status": build_select_property("queued"),
                        "Error Message": build_rich_text_property("Reset from stuck 'sending' state"),
                    })
                    log.info("notion_stuck_post_recovered", page_id=page_id)
                except NotionAPIError as exc:
                    log.error("notion_recovery_update_failed", page_id=page_id, error=str(exc))
