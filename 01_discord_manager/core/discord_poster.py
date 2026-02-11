"""
Discord webhook posting engine with persona support and rate limit handling.
Posts messages, embeds, and files to Discord via webhooks.
Each post uses a configurable persona (display name + avatar).
"""
import asyncio
import json
import os
import tempfile
from pathlib import Path
from typing import Any

import httpx

from utils.logger import get_logger

log = get_logger(__name__)

MAX_RETRIES = 3
INITIAL_BACKOFF = 1.0


class DiscordPoster:
    def __init__(self, personas: dict, channels: dict):
        """
        Args:
            personas: dict from personas.yaml
                e.g. {"cody": {"display_name": "Cody Silva", "avatar_url": "https://..."}}
            channels: dict from channels.yaml (already env-resolved)
                e.g. {"channels": {"trading_room": {"webhook_url": "https://..."}}}
        """
        self._personas = personas
        self._channels = channels.get("channels", channels)

    def get_webhook_url(self, channel_name: str) -> str:
        """Resolve a logical channel name to its webhook URL."""
        channel = self._channels.get(channel_name)
        if not channel:
            raise ValueError(f"Unknown channel: {channel_name}")
        return channel["webhook_url"]

    def _build_persona_payload(self, persona: str) -> dict:
        """Return {"username": "...", "avatar_url": "..."} for the given persona."""
        persona_data = self._personas.get(persona)
        if not persona_data:
            log.warning("unknown_persona", persona=persona)
            return {}
        payload = {"username": persona_data["display_name"]}
        avatar_url = persona_data.get("avatar_url", "")
        if avatar_url and "placeholder" not in avatar_url:
            payload["avatar_url"] = avatar_url
        return payload

    async def send_message(
        self,
        webhook_url: str,
        content: str,
        persona: str = "cody",
        embed: dict | None = None,
        file_paths: list[str] | None = None,
    ) -> bool:
        """
        Post a text message to a Discord webhook with persona identity.
        Optionally include an embed and/or file attachments.
        Returns True on success, False on failure.
        """
        payload = self._build_persona_payload(persona)
        if content:
            payload["content"] = content[:2000]
        if embed:
            payload["embeds"] = [embed]

        if file_paths:
            return await self._post_with_files(webhook_url, payload, file_paths)
        return await self._post_json(webhook_url, payload)

    async def send_embed(
        self,
        webhook_url: str,
        title: str,
        description: str,
        color: int = 0x2F3136,
        persona: str = "cody",
        fields: list[dict] | None = None,
        thumbnail_url: str | None = None,
    ) -> bool:
        """Send a rich embed message."""
        embed: dict[str, Any] = {
            "title": title[:256],
            "description": description[:4096],
            "color": color,
            "footer": {"text": "Growth Hub Trading Education"},
        }
        if fields:
            embed["fields"] = fields[:25]
        if thumbnail_url:
            embed["thumbnail"] = {"url": thumbnail_url}

        payload = self._build_persona_payload(persona)
        payload["embeds"] = [embed]
        return await self._post_json(webhook_url, payload)

    async def download_and_send(
        self,
        webhook_url: str,
        content: str,
        persona: str,
        embed: dict | None,
        file_urls: list[dict],
    ) -> bool:
        """
        Download files from URLs (e.g. Notion S3), then send to Discord.
        file_urls: [{"name": "chart.png", "url": "https://s3..."}]
        """
        temp_dir = tempfile.mkdtemp(prefix="gh_discord_")
        downloaded_paths = []

        try:
            async with httpx.AsyncClient(timeout=60.0) as client:
                for file_info in file_urls:
                    file_name = file_info.get("name", "attachment")
                    file_url = file_info["url"]
                    dest_path = os.path.join(temp_dir, file_name)

                    try:
                        response = await client.get(file_url)
                        response.raise_for_status()
                        with open(dest_path, "wb") as f:
                            f.write(response.content)
                        downloaded_paths.append(dest_path)
                        log.info("file_downloaded", name=file_name, size=len(response.content))
                    except httpx.HTTPError as exc:
                        log.error("file_download_failed", name=file_name, error=str(exc))

            if not downloaded_paths:
                return await self.send_message(webhook_url, content, persona, embed)

            return await self.send_message(
                webhook_url, content, persona, embed, file_paths=downloaded_paths
            )
        finally:
            for path in downloaded_paths:
                try:
                    os.remove(path)
                except OSError:
                    pass
            try:
                os.rmdir(temp_dir)
            except OSError:
                pass

    async def _post_json(self, webhook_url: str, payload: dict) -> bool:
        """POST JSON payload to webhook with retry logic."""
        async with httpx.AsyncClient(timeout=30.0) as client:
            return await self._retry_post(client, webhook_url, payload, is_multipart=False)

    async def _post_with_files(self, webhook_url: str, payload: dict, file_paths: list[str]) -> bool:
        """POST multipart form data with files to webhook."""
        async with httpx.AsyncClient(timeout=60.0) as client:
            return await self._retry_post(client, webhook_url, payload, is_multipart=True, file_paths=file_paths)

    async def _retry_post(
        self,
        client: httpx.AsyncClient,
        webhook_url: str,
        payload: dict,
        is_multipart: bool = False,
        file_paths: list[str] | None = None,
    ) -> bool:
        """POST with exponential backoff retry on rate limit (429)."""
        backoff = INITIAL_BACKOFF

        for attempt in range(1, MAX_RETRIES + 1):
            try:
                if is_multipart and file_paths:
                    files = {}
                    file_handles = []
                    for i, path in enumerate(file_paths):
                        fh = open(path, "rb")
                        file_handles.append(fh)
                        files[f"files[{i}]"] = (Path(path).name, fh)
                    try:
                        response = await client.post(
                            webhook_url,
                            data={"payload_json": json.dumps(payload)},
                            files=files,
                        )
                    finally:
                        for fh in file_handles:
                            fh.close()
                else:
                    response = await client.post(webhook_url, json=payload)

                if response.status_code == 204:
                    log.info("discord_message_sent",
                             status=204,
                             persona=payload.get("username"))
                    return True

                if response.status_code == 429:
                    retry_after = float(response.headers.get("Retry-After", backoff))
                    log.warning("discord_rate_limited",
                                retry_after=retry_after, attempt=attempt)
                    await asyncio.sleep(retry_after)
                    backoff *= 2
                    continue

                log.error("discord_post_failed",
                          status=response.status_code,
                          body=response.text[:500],
                          attempt=attempt)
                return False

            except httpx.HTTPError as exc:
                log.error("discord_http_error", error=str(exc), attempt=attempt)
                if attempt < MAX_RETRIES:
                    await asyncio.sleep(backoff)
                    backoff *= 2
                    continue
                return False

        log.error("discord_max_retries_exhausted", url=webhook_url[:50])
        return False

    async def close(self) -> None:
        """No persistent client to close — clients are per-call."""
        pass
