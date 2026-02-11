"""
Pydantic models for Notion database rows.
Typed representations of the Discord Recurring Schedules and Post Queue databases.
"""
import hashlib
from datetime import datetime
from enum import Enum
from typing import Optional

from pydantic import BaseModel, Field

from core.notion_client import (
    extract_checkbox,
    extract_date,
    extract_files,
    extract_rich_text,
    extract_select,
    extract_title,
)


class PostStatus(str, Enum):
    DRAFT = "draft"
    QUEUED = "queued"
    SENDING = "sending"
    SENT = "sent"
    FAILED = "failed"
    CANCELLED = "cancelled"


class ScheduleStatus(str, Enum):
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"


class FileAttachment(BaseModel):
    name: str
    url: str


class RecurringSchedule(BaseModel):
    """One row in the 'Discord Recurring Schedules' database."""
    page_id: str
    name: str
    enabled: bool
    cron_expression: str
    channel: str
    persona: str
    message: str
    embed_title: Optional[str] = None
    embed_description: Optional[str] = None
    embed_color: Optional[str] = None
    attachments: list[FileAttachment] = Field(default_factory=list)
    last_run: Optional[datetime] = None
    last_status: Optional[str] = None
    notes: Optional[str] = None

    def config_hash(self) -> str:
        """Hash of fields that affect job behavior. Change = re-register job."""
        content = (
            f"{self.cron_expression}|{self.channel}|{self.persona}|"
            f"{self.message}|{self.embed_title}|{self.embed_description}|"
            f"{self.embed_color}"
        )
        return hashlib.md5(content.encode()).hexdigest()

    @classmethod
    def from_notion_page(cls, page: dict) -> "RecurringSchedule":
        """Parse a Notion API page object into this model."""
        files_raw = extract_files(page, "Attachment")
        attachments = [FileAttachment(name=f["name"], url=f["url"]) for f in files_raw]

        return cls(
            page_id=page["id"],
            name=extract_title(page, "Name"),
            enabled=extract_checkbox(page, "Enabled"),
            cron_expression=extract_rich_text(page, "Cron Expression"),
            channel=extract_select(page, "Channel") or "",
            persona=extract_select(page, "Persona") or "cody",
            message=extract_rich_text(page, "Message"),
            embed_title=extract_rich_text(page, "Embed Title") or None,
            embed_description=extract_rich_text(page, "Embed Description") or None,
            embed_color=extract_rich_text(page, "Embed Color") or None,
            attachments=attachments,
            last_run=extract_date(page, "Last Run"),
            last_status=extract_select(page, "Last Status"),
            notes=extract_rich_text(page, "Notes") or None,
        )


class QueuedPost(BaseModel):
    """One row in the 'Discord Post Queue' database."""
    page_id: str
    title: str
    status: PostStatus
    scheduled_for: Optional[datetime] = None
    channel: str
    persona: str
    message: str
    embed_title: Optional[str] = None
    embed_description: Optional[str] = None
    embed_color: Optional[str] = None
    embed_fields: Optional[str] = None
    attachments: list[FileAttachment] = Field(default_factory=list)
    sent_at: Optional[datetime] = None
    error_message: Optional[str] = None

    @classmethod
    def from_notion_page(cls, page: dict) -> "QueuedPost":
        """Parse a Notion API page object into this model."""
        status_str = extract_select(page, "Status") or "draft"
        try:
            status = PostStatus(status_str)
        except ValueError:
            status = PostStatus.DRAFT

        files_raw = extract_files(page, "Attachments")
        attachments = [FileAttachment(name=f["name"], url=f["url"]) for f in files_raw]

        return cls(
            page_id=page["id"],
            title=extract_title(page, "Name"),
            status=status,
            scheduled_for=extract_date(page, "Scheduled For"),
            channel=extract_select(page, "Channel") or "",
            persona=extract_select(page, "Persona") or "cody",
            message=extract_rich_text(page, "Message"),
            embed_title=extract_rich_text(page, "Embed Title") or None,
            embed_description=extract_rich_text(page, "Embed Description") or None,
            embed_color=extract_rich_text(page, "Embed Color") or None,
            embed_fields=extract_rich_text(page, "Embed Fields") or None,
            attachments=attachments,
            sent_at=extract_date(page, "Sent At"),
            error_message=extract_rich_text(page, "Error Message") or None,
        )
