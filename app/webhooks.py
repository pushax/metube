"""Outgoing webhooks: POST a small JSON event to WEBHOOK_URL.

Fork addition (not in upstream MeTube). Events are sent fire-and-forget in
the background: a slow, unreachable or failing endpoint is logged and never
delays or fails a download or a subscription check.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Optional

import bg_tasks

log = logging.getLogger("webhooks")

EVENT_SUBSCRIPTION_NEW_VIDEO = "subscription.new_video"
EVENT_DOWNLOAD_COMPLETED = "download.completed"
EVENT_DOWNLOAD_FAILED = "download.failed"

EVENTS = (
    EVENT_SUBSCRIPTION_NEW_VIDEO,
    EVENT_DOWNLOAD_COMPLETED,
    EVENT_DOWNLOAD_FAILED,
)

DEFAULT_TIMEOUT_SECONDS = 10.0


def parse_events(raw: str) -> tuple[set[str], list[str]]:
    """Parse WEBHOOK_EVENTS ("all" or a comma-separated list).

    Returns (events, unknown_names)."""
    names = [part.strip() for part in (raw or "").split(",") if part.strip()]
    if not names or names == ["all"]:
        return set(EVENTS), []
    unknown = [name for name in names if name not in EVENTS]
    return {name for name in names if name in EVENTS}, unknown


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def subscription_video_payload(sub: Any, entry: dict) -> dict:
    """The `data` of a subscription.new_video event."""
    video_id = entry.get("id")
    return {
        "subscription": {
            "id": getattr(sub, "id", None),
            "name": getattr(sub, "name", None),
            "url": getattr(sub, "url", None),
        },
        "video": {
            "id": video_id,
            "title": entry.get("title"),
            "url": entry.get("webpage_url") or entry.get("url"),
            "channel": entry.get("channel") or entry.get("uploader"),
            "duration": entry.get("duration"),
            "live_status": entry.get("live_status"),
        },
    }


def download_payload(dl: Any) -> dict:
    """The `data` of a download.completed / download.failed event."""
    return {
        "id": getattr(dl, "id", None),
        "title": getattr(dl, "title", None),
        "url": getattr(dl, "url", None),
        "status": getattr(dl, "status", None),
        "msg": getattr(dl, "msg", None),
        "error": getattr(dl, "error", None),
        "filename": getattr(dl, "filename", None),
        "folder": getattr(dl, "folder", None),
        "download_type": getattr(dl, "download_type", None),
        "size": getattr(dl, "size", None),
    }


def download_event(dl: Any) -> Optional[str]:
    status = getattr(dl, "status", None)
    if status == "finished":
        return EVENT_DOWNLOAD_COMPLETED
    if status == "error":
        return EVENT_DOWNLOAD_FAILED
    return None


class WebhookSender:
    def __init__(
        self,
        url: str,
        events: Iterable[str],
        *,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        session_factory: Optional[Callable[[], Any]] = None,
    ):
        self.url = (url or "").strip()
        self.events = set(events)
        self.timeout = timeout
        self._session_factory = session_factory
        self._session = None

    @property
    def enabled(self) -> bool:
        return bool(self.url)

    def wants(self, event: str) -> bool:
        return self.enabled and event in self.events

    def build(self, event: str, data: dict) -> dict:
        return {"event": event, "timestamp": _utc_now_iso(), "data": data}

    def send(self, event: str, data: dict):
        """Queue one event for delivery. Returns the background task, or None
        when webhooks are off or this event isn't selected."""
        if not self.wants(event):
            return None
        payload = self.build(event, data)
        return bg_tasks.create_task(self._post(payload), name=f"webhook:{event}")

    async def _get_session(self):
        if self._session is None:
            if self._session_factory is not None:
                self._session = self._session_factory()
            else:
                import aiohttp

                self._session = aiohttp.ClientSession(
                    timeout=aiohttp.ClientTimeout(total=self.timeout),
                    headers={"User-Agent": "MeTube-webhooks"},
                )
        return self._session

    async def _post(self, payload: dict) -> bool:
        event = payload.get("event")
        try:
            session = await self._get_session()
            async with session.post(self.url, json=payload) as resp:
                if resp.status >= 400:
                    log.warning("Webhook %s returned HTTP %s", event, resp.status)
                    return False
                return True
        except Exception as exc:  # never let a webhook break anything else
            log.warning("Webhook %s failed: %s", event, exc)
            return False

    async def close(self) -> None:
        session, self._session = self._session, None
        if session is not None:
            try:
                await session.close()
            except Exception:
                pass
