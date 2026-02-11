"""
Entry point for GH Community Manager.
Starts FastAPI server with APScheduler running in background.
Optionally enables Notion sync for database-driven schedule management.
"""
import asyncio
import sys
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI

# Fix Windows "Event loop is closed" error with asyncio + SSL connections
if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

from core.config_loader import load_config
from core.discord_poster import DiscordPoster
from core.scheduler import SchedulerManager
from utils.logger import get_logger, setup_logging


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Startup and shutdown lifecycle."""
    # -- Startup --
    setup_logging()
    log = get_logger(__name__)
    log.info("starting_up")

    config = load_config()
    timezone = config.get("settings", {}).get("app", {}).get("timezone", "US/Eastern")

    # Build core components
    personas = config.get("personas", {})
    channels = config.get("channels", {})
    poster = DiscordPoster(personas=personas, channels=channels)

    scheduler = SchedulerManager(timezone=timezone)

    # Load YAML fallback jobs
    schedules_config = config.get("schedules", {})
    yaml_count = scheduler.load_yaml_jobs(schedules_config, poster, config)

    # Conditionally enable Notion sync
    notion_config = config.get("notion", {})
    notion_client = None

    if notion_config.get("enabled") and notion_config.get("api_key"):
        from core.notion_client import NotionClient

        notion_client = NotionClient(api_key=notion_config["api_key"])
        scheduler.setup_notion_sync(
            notion_client=notion_client,
            discord_poster=poster,
            channels_config=channels,
            schedules_db_id=notion_config.get("db_schedules", ""),
            queue_db_id=notion_config.get("db_post_queue", ""),
            poll_schedules_interval=notion_config.get("poll_schedules_interval", 300),
            poll_queue_interval=notion_config.get("poll_queue_interval", 30),
            recovery_interval=notion_config.get("recovery_interval", 600),
        )
        log.info("notion_sync_enabled",
                 schedules_db=notion_config.get("db_schedules"),
                 queue_db=notion_config.get("db_post_queue"))
    else:
        log.info("notion_sync_disabled", reason="using YAML-only mode")

    # Start scheduler
    scheduler.start()

    # Store on app.state for route access if needed
    app.state.config = config
    app.state.poster = poster
    app.state.scheduler = scheduler
    app.state.notion_client = notion_client

    log.info("startup_complete",
             yaml_jobs=yaml_count,
             total_jobs=len(scheduler.get_jobs()),
             notion_enabled=notion_config.get("enabled", False))

    yield

    # -- Shutdown --
    log.info("shutting_down")
    scheduler.shutdown()
    await poster.close()
    if notion_client:
        await notion_client.close()
    log.info("shutdown_complete")


app = FastAPI(
    title="GH Community Manager",
    description="Growth Hub Discord community automation service",
    lifespan=lifespan,
)


@app.get("/health")
async def health():
    """Health check endpoint for Railway and monitoring."""
    return {"status": "ok", "service": "gh-community-manager"}


if __name__ == "__main__":
    import os
    port = int(os.environ.get("PORT", 8090))
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=port,
        reload=False,
    )
