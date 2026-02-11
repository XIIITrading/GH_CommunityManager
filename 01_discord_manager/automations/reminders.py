"""
Trading Room reminders and community announcements.
Called by APScheduler based on schedules.yaml (YAML fallback mode).

When Notion sync is enabled, these functions are NOT used — Notion jobs
post directly through the DiscordPoster. These exist as fallback for
YAML-only mode.
"""
import asyncio

from utils.logger import get_logger

log = get_logger(__name__)


def trading_room_open(poster, config: dict, **params) -> None:
    """
    Post a Trading Room reminder. Called by the scheduler.

    Params (from schedules.yaml):
        persona: str - persona key (e.g., "cody")
        channel: str - channel key (e.g., "trading_room")
        message: str - the message text
    """
    persona = params.get("persona", "cody")
    channel = params.get("channel", "trading_room")
    message = params.get("message", "Trading Room opens in 15 minutes!")

    webhook_url = poster.get_webhook_url(channel)
    log.info("trading_room_reminder_triggered", persona=persona, channel=channel)

    success = asyncio.run(
        poster.send_message(webhook_url=webhook_url, content=message, persona=persona)
    )

    if success:
        log.info("trading_room_reminder_sent", channel=channel)
    else:
        log.error("trading_room_reminder_failed", channel=channel)


def weekly_announcement(poster, config: dict, **params) -> None:
    """Post the weekly recap announcement."""
    persona = params.get("persona", "cody")
    channel = params.get("channel", "announcements")
    message = params.get(
        "message",
        "Happy Sunday! Here's a quick look at what's coming this week "
        "in the Trading Room. Check the pinned schedule for session times. "
        "Let's make it a great week!"
    )

    webhook_url = poster.get_webhook_url(channel)
    log.info("weekly_announcement_triggered", persona=persona, channel=channel)

    success = asyncio.run(
        poster.send_message(webhook_url=webhook_url, content=message, persona=persona)
    )

    if success:
        log.info("weekly_announcement_sent", channel=channel)
    else:
        log.error("weekly_announcement_failed", channel=channel)


def custom_reminder(poster, config: dict, **params) -> None:
    """Generic reminder for ad-hoc scheduled messages."""
    persona = params.get("persona", "growth_hub")
    channel = params.get("channel", "general")
    message = params.get("message", "")

    if not message:
        log.error("custom_reminder_no_message")
        return

    webhook_url = poster.get_webhook_url(channel)

    asyncio.run(
        poster.send_message(webhook_url=webhook_url, content=message, persona=persona)
    )
