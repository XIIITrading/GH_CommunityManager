"""
Notion API client for GH Community Manager.
Handles authentication, pagination, rate limiting, and property extraction.
"""
import asyncio
from datetime import datetime
from typing import Any

import httpx

from utils.logger import get_logger

log = get_logger(__name__)

NOTION_BASE_URL = "https://api.notion.com/v1"
NOTION_VERSION = "2022-06-28"
MAX_REQUESTS_PER_SECOND = 3


class NotionAPIError(Exception):
    """Raised when the Notion API returns a non-2xx response."""
    def __init__(self, status_code: int, code: str, message: str):
        self.status_code = status_code
        self.code = code
        super().__init__(f"Notion API error {status_code} ({code}): {message}")


class NotionClient:
    def __init__(self, api_key: str):
        self._api_key = api_key
        self._semaphore = asyncio.Semaphore(MAX_REQUESTS_PER_SECOND)
        self._client: httpx.AsyncClient | None = None

    def _get_headers(self) -> dict:
        return {
            "Authorization": f"Bearer {self._api_key}",
            "Notion-Version": NOTION_VERSION,
            "Content-Type": "application/json",
        }

    async def _request(self, method: str, path: str, **kwargs) -> dict:
        """Make a rate-limited request to the Notion API. Creates a fresh client per call."""
        async with self._semaphore:
            async with httpx.AsyncClient(
                base_url=NOTION_BASE_URL,
                headers=self._get_headers(),
                timeout=30.0,
            ) as client:
                response = await client.request(method, path, **kwargs)

                if response.status_code == 429:
                    retry_after = float(response.headers.get("Retry-After", 1.0))
                    log.warning("notion_rate_limited", retry_after=retry_after)
                    await asyncio.sleep(retry_after)
                    response = await client.request(method, path, **kwargs)

                if response.status_code >= 400:
                    body = response.json() if response.content else {}
                    raise NotionAPIError(
                        status_code=response.status_code,
                        code=body.get("code", "unknown"),
                        message=body.get("message", response.text[:500]),
                    )

                if response.status_code == 204:
                    return {}
                return response.json()

    async def query_database(
        self,
        database_id: str,
        filter: dict | None = None,
        sorts: list[dict] | None = None,
        page_size: int = 100,
    ) -> list[dict]:
        """Query a Notion database with optional filter and sort. Handles pagination."""
        all_results = []
        start_cursor = None

        while True:
            body: dict[str, Any] = {"page_size": page_size}
            if filter:
                body["filter"] = filter
            if sorts:
                body["sorts"] = sorts
            if start_cursor:
                body["start_cursor"] = start_cursor

            data = await self._request("POST", f"/databases/{database_id}/query", json=body)
            all_results.extend(data.get("results", []))

            if not data.get("has_more"):
                break
            start_cursor = data.get("next_cursor")

        log.debug("notion_query_complete", database_id=database_id, total=len(all_results))
        return all_results

    async def update_page(self, page_id: str, properties: dict) -> dict:
        """Update properties on a Notion page."""
        return await self._request("PATCH", f"/pages/{page_id}", json={"properties": properties})

    async def get_page(self, page_id: str) -> dict:
        """Get a single page by ID (used to re-fetch fresh file URLs)."""
        return await self._request("GET", f"/pages/{page_id}")

    async def download_file(self, file_url: str, destination: str) -> str:
        """Download a file from a URL (e.g., Notion S3) to a local path."""
        async with httpx.AsyncClient(timeout=60.0) as dl_client:
            response = await dl_client.get(file_url)
            response.raise_for_status()
            with open(destination, "wb") as f:
                f.write(response.content)
        return destination

    async def close(self) -> None:
        """Close the HTTP client."""
        if self._client and not self._client.is_closed:
            await self._client.aclose()


# -- Property Extraction Helpers --

def extract_title(page: dict, prop_name: str = "Name") -> str:
    """Extract the title text from a Notion page property."""
    prop = page.get("properties", {}).get(prop_name, {})
    title_arr = prop.get("title", [])
    if not title_arr:
        return ""
    return "".join(t.get("text", {}).get("content", "") for t in title_arr)


def extract_rich_text(page: dict, prop_name: str) -> str:
    """Extract concatenated plain text from a rich_text property."""
    prop = page.get("properties", {}).get(prop_name, {})
    texts = prop.get("rich_text", [])
    if not texts:
        return ""
    return "".join(t.get("text", {}).get("content", "") for t in texts)


def extract_select(page: dict, prop_name: str) -> str | None:
    """Extract the selected option name from a select property."""
    prop = page.get("properties", {}).get(prop_name, {})
    select = prop.get("select")
    if not select:
        return None
    return select.get("name")


def extract_checkbox(page: dict, prop_name: str) -> bool:
    """Extract a checkbox value."""
    prop = page.get("properties", {}).get(prop_name, {})
    return prop.get("checkbox", False)


def extract_date(page: dict, prop_name: str) -> datetime | None:
    """Extract a date value as a datetime object."""
    prop = page.get("properties", {}).get(prop_name, {})
    date_obj = prop.get("date")
    if not date_obj or not date_obj.get("start"):
        return None
    date_str = date_obj["start"]
    try:
        if "T" in date_str:
            return datetime.fromisoformat(date_str)
        return datetime.fromisoformat(date_str + "T00:00:00")
    except ValueError:
        return None


def extract_files(page: dict, prop_name: str) -> list[dict]:
    """
    Extract files from a files property.
    Returns [{"name": "...", "url": "..."}].
    """
    prop = page.get("properties", {}).get(prop_name, {})
    files = prop.get("files", [])
    result = []
    for f in files:
        name = f.get("name", "attachment")
        if f.get("type") == "file":
            url = f.get("file", {}).get("url", "")
        elif f.get("type") == "external":
            url = f.get("external", {}).get("url", "")
        else:
            url = ""
        if url:
            result.append({"name": name, "url": url})
    return result


# -- Property Building Helpers (for updating pages) --

def build_select_property(value: str) -> dict:
    """Build a select property update payload."""
    return {"select": {"name": value}}


def build_date_property(dt: datetime | None) -> dict:
    """Build a date property update payload."""
    if dt is None:
        return {"date": None}
    return {"date": {"start": dt.isoformat()}}


def build_rich_text_property(text: str) -> dict:
    """Build a rich_text property update payload."""
    return {"rich_text": [{"text": {"content": text[:2000]}}]}
