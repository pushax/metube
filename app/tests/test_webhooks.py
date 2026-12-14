"""Tests for outgoing webhooks (fork addition)."""

from __future__ import annotations

import asyncio
import types
import unittest

import webhooks


class _Resp:
    def __init__(self, status):
        self.status = status

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _Session:
    def __init__(self, status=200, exc=None):
        self.status = status
        self.exc = exc
        self.posts = []
        self.closed = False

    def post(self, url, json=None):
        if self.exc is not None:
            raise self.exc
        self.posts.append((url, json))
        return _Resp(self.status)

    async def close(self):
        self.closed = True


class ParseEventsTests(unittest.TestCase):
    def test_all_and_blank_select_every_event(self):
        for raw in ("all", "", "  "):
            events, unknown = webhooks.parse_events(raw)
            self.assertEqual(events, set(webhooks.EVENTS))
            self.assertEqual(unknown, [])

    def test_list_and_unknown_names(self):
        events, unknown = webhooks.parse_events("subscription.new_video, nope")
        self.assertEqual(events, {"subscription.new_video"})
        self.assertEqual(unknown, ["nope"])


class PayloadTests(unittest.TestCase):
    def test_download_event_mapping(self):
        ns = types.SimpleNamespace
        self.assertEqual(webhooks.download_event(ns(status="finished")), "download.completed")
        self.assertEqual(webhooks.download_event(ns(status="error")), "download.failed")
        self.assertIsNone(webhooks.download_event(ns(status="pending")))

    def test_subscription_video_payload(self):
        sub = types.SimpleNamespace(id="s1", name="Chan", url="https://example.com/c")
        data = webhooks.subscription_video_payload(
            sub, {"id": "v1", "title": "T", "webpage_url": "https://example.com/v1", "uploader": "U"}
        )
        self.assertEqual(data["subscription"], {"id": "s1", "name": "Chan", "url": "https://example.com/c"})
        self.assertEqual(data["video"]["url"], "https://example.com/v1")
        self.assertEqual(data["video"]["channel"], "U")

    def test_download_payload_has_no_entry(self):
        dl = types.SimpleNamespace(id="i", title="T", url="u", status="finished", entry={"big": 1})
        data = webhooks.download_payload(dl)
        self.assertNotIn("entry", data)
        self.assertEqual(data["status"], "finished")


class SenderTests(unittest.IsolatedAsyncioTestCase):
    async def test_disabled_or_unselected_sends_nothing(self):
        self.assertIsNone(webhooks.WebhookSender("", webhooks.EVENTS).send("download.completed", {}))
        sender = webhooks.WebhookSender("http://hook", {"download.failed"})
        self.assertIsNone(sender.send("download.completed", {}))

    async def test_send_posts_json_envelope(self):
        session = _Session()
        sender = webhooks.WebhookSender("http://hook", webhooks.EVENTS, session_factory=lambda: session)
        task = sender.send("download.completed", {"id": "x"})
        self.assertTrue(await task)
        url, body = session.posts[0]
        self.assertEqual(url, "http://hook")
        self.assertEqual(body["event"], "download.completed")
        self.assertEqual(body["data"], {"id": "x"})
        self.assertTrue(body["timestamp"].endswith("Z"))
        await sender.close()
        self.assertTrue(session.closed)

    async def test_http_error_and_exception_never_raise(self):
        for session in (_Session(status=500), _Session(exc=OSError("down")), _Session(exc=asyncio.TimeoutError())):
            sender = webhooks.WebhookSender("http://hook", webhooks.EVENTS, session_factory=lambda s=session: s)
            with self.assertLogs("webhooks", level="WARNING"):
                self.assertFalse(await sender.send("download.failed", {}))
