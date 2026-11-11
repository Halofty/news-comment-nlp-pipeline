from __future__ import annotations

import json
from datetime import timedelta
from typing import Any

from collectors.current.google_news import GoogleNewsWindowResult
from collectors.current.models import CollectionManifest, CollectionWindow
from collectors.current.reddit import DEFAULT_SUBREDDITS, RedditWindowResult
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
        "language": "en",
        "title": "Fixture economy outlook remains steady",
        "text": "Fixture economy outlook remains steady",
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


def fixture_reddit_window(window: CollectionWindow) -> RedditWindowResult:
    event_time = window.start_utc + min(
        timedelta(minutes=10), (window.end_utc - window.start_utc) / 2
    )
    collected_at = window.end_utc.isoformat().replace("+00:00", "Z")
    raw_rows: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []
    for index, subreddit in enumerate(DEFAULT_SUBREDDITS, start=1):
        comment_id = f"fixture-{subreddit.casefold()}-{int(window.start_utc.timestamp())}"
        text = f"Fixture public discussion about the economy in {subreddit}."
        raw_rows.append(
            {
                "id": comment_id,
                "body": text,
                "subreddit": subreddit,
                "created_utc": event_time.timestamp(),
                "score": index,
                "permalink": f"/r/{subreddit}/comments/fixture/{comment_id}/",
                "link_id": "t3_fixture",
                "controversiality": 0,
                "edited": False,
            }
        )
        events.append(
            {
                "event_id": stable_event_id("reddit", comment_id),
                "source_type": "comment",
                "source_name": "reddit",
                "event_time": event_time.isoformat().replace("+00:00", "Z"),
                "collected_at": collected_at,
                "language": "en",
                "title": None,
                "text": text,
                "url": f"https://www.reddit.com/r/{subreddit}/comments/fixture/{comment_id}/",
                "community": subreddit,
                "engagement": index,
                "schema_version": 1,
                "metadata": {
                    "collection_scope": "current_reddit_comments",
                    "fixture": True,
                },
            }
        )
    manifest = CollectionManifest(
        source="reddit",
        window=window,
        requested=len(DEFAULT_SUBREDDITS),
        received=len(events),
        normalized=len(events),
        duplicate_in_window=0,
        rejected=0,
        cursor_before=window.start_utc.isoformat(),
        cursor_after=window.end_utc.isoformat(),
        metadata={
            "source_mode": "fixture",
            "fixture": True,
            "subreddits": list(DEFAULT_SUBREDDITS),
            "raw_rows_exclude_author_fields": True,
        },
    )
    return RedditWindowResult(tuple(raw_rows), tuple(events), manifest)

