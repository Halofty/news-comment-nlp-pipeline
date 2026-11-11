from __future__ import annotations

import json
from datetime import timedelta, timezone
from typing import Any

from collectors.current.google_news import GoogleNewsWindowResult
from collectors.current.models import CollectionManifest, CollectionWindow
from collectors.current.dcinside import DEFAULT_GALLERIES, DcinsideWindowResult
from core.events import stable_event_id


def fixture_google_news_window(window: CollectionWindow) -> GoogleNewsWindowResult:
    event_time = window.start_utc + min(
        timedelta(minutes=5), (window.end_utc - window.start_utc) / 2
    )
    url = f"https://example.com/economy/{int(event_time.timestamp())}"
    collected_at = window.end_utc.isoformat().replace("+00:00", "Z")
    event = {
        "event_id": stable_event_id("web_news", url),
        "source_type": "news",
        "source_name": "web_news",
        "event_time": event_time.isoformat().replace("+00:00", "Z"),
        "collected_at": collected_at,
        "language": "ko",
        "title": "fixture 경제 전망 보합세",
        "text": "fixture 경제 전망 보합세",
        "url": url,
        "community": None,
        "engagement": None,
        "schema_version": 1,
        "metadata": {
            "publisher": "Fixture News",
            "google_news_topic_group": "economy",
            "text_scope": "title_only",
            "fixture": True,
        },
    }
    raw = (
        "<?xml version=\"1.0\"?><rss><channel><item>"
        f"<title>{event['title']} - Fixture News</title><link>{url}</link>"
        "<pubDate>Wed, 23 Sep 2026 00:05:00 GMT</pubDate>"
        "<source>Fixture News</source></item></channel></rss>"
    ).encode("utf-8")
    manifest = CollectionManifest(
        source="google_news",
        window=window,
        requested=1,
        received=1,
        normalized=1,
        duplicate_in_window=0,
        rejected=0,
        cursor_before=window.start_utc.isoformat(),
        cursor_after=window.end_utc.isoformat(),
        metadata={"source_mode": "fixture", "fixture": True},
    )
    return GoogleNewsWindowResult((raw,), (event,), manifest)


def fixture_dcinside_window(window: CollectionWindow) -> DcinsideWindowResult:
    created = window.start + min(
        timedelta(minutes=10), (window.end - window.start) / 2
    )
    collected_at = window.end_utc.isoformat().replace("+00:00", "Z")
    raw_rows: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []
    for index, gallery in enumerate(DEFAULT_GALLERIES, start=1):
        number = int(window.start_utc.timestamp())
        text = f"{gallery} 갤러리 경제 동향에 대한 fixture 게시글입니다."
        raw_rows.append(
            {
                "gallery": gallery,
                "no": number,
                "title": "fixture 게시글",
                "body": text,
                "created_at": created.isoformat(),
                "view_count": 10,
                "recommend": index,
                "comment_count": 0,
            }
        )
        events.append(
            {
                "event_id": stable_event_id("dcinside", f"fixture-{gallery}:{number}"),
                "source_type": "comment",
                "source_name": "dcinside",
                "event_time": created.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
                "collected_at": collected_at,
                "language": "ko",
                "title": "fixture 게시글",
                "text": text,
                "url": f"https://gall.dcinside.com/board/view/?id={gallery}&no=fixture",
                "community": gallery,
                "engagement": index,
                "schema_version": 1,
                "metadata": {
                    "collection_scope": "current_dcinside_posts",
                    "fixture": True,
                },
            }
        )
    manifest = CollectionManifest(
        source="dcinside",
        window=window,
        requested=len(DEFAULT_GALLERIES),
        received=len(events),
        normalized=len(events),
        duplicate_in_window=0,
        rejected=0,
        cursor_before=window.start_utc.isoformat(),
        cursor_after=window.end_utc.isoformat(),
        metadata={
            "source_mode": "fixture",
            "fixture": True,
            "galleries": list(DEFAULT_GALLERIES),
            "raw_rows_exclude_author_fields": True,
        },
    )
    return DcinsideWindowResult(tuple(raw_rows), tuple(events), manifest)
