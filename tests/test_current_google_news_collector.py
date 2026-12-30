from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
import requests

from collectors.current.google_news import collect_google_news_window, window_queries
from collectors.current.models import CollectionWindow
from core.events import validate_event

RSS = b"""<?xml version="1.0"?><rss><channel>
<item><title>Markets rise - Example</title>
<link>https://news.google.com/rss/articles/one</link>
<pubDate>Tue, 22 Sep 2026 16:10:00 GMT</pubDate>
<source>Example</source></item>
<item><title>Markets rise - Example</title>
<link>https://news.google.com/rss/articles/one</link>
<pubDate>Tue, 22 Sep 2026 16:10:00 GMT</pubDate>
<source>Example</source></item>
<item><title>Missing date</title><link>https://example.com/two</link></item>
</channel></rss>"""


class _Response:
    content = RSS

    def raise_for_status(self) -> None:
        pass


class _Session:
    def __init__(self) -> None:
        self.headers = {}
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return _Response()


def test_current_google_news_collects_snapshot_and_exact_publish_time() -> None:
    kst = timezone(timedelta(hours=9))
    window = CollectionWindow(
        datetime(2026, 9, 23, 0, 5, tzinfo=kst),
        datetime(2026, 9, 23, 0, 35, tzinfo=kst),
    )
    session = _Session()
    result = collect_google_news_window(window, topic_groups=("economy",), session=session)

    assert len(session.calls) == 1
    assert len(result.events) == 1
    assert result.events[0]["event_time"] == "2026-09-22T16:10:00Z"
    assert result.events[0]["title"] == "Markets rise"
    validate_event(result.events[0])
    assert result.manifest.received == 3
    assert result.manifest.normalized == 1
    assert result.manifest.duplicate_in_window == 1
    assert result.manifest.rejected == 1


def test_kst_day_windows_query_both_overlapping_pacific_days() -> None:
    """Regression: KST 2026-11-10 spans Pacific 11-09 07:00 ~ 11-10 07:00, so a
    KST-date-only query silently lost KST 00:00~17:00."""
    kst = timezone(timedelta(hours=9))
    now = datetime(2026, 11, 20, tzinfo=kst)
    queries = set()
    for hour in range(24):
        start = datetime(2026, 11, 10, hour, tzinfo=kst)
        _, window_queries_ = window_queries(
            CollectionWindow(start, start + timedelta(hours=1)), ("경제",), now=now
        )
        queries.update(window_queries_)
    assert queries == {
        '("경제") after:2026-11-09 before:2026-11-10',
        '("경제") after:2026-11-10 before:2026-11-11',
    }


def test_recent_window_uses_dense_recency_search() -> None:
    kst = timezone(timedelta(hours=9))
    window = CollectionWindow(
        datetime(2026, 11, 11, 14, 35, tzinfo=kst),
        datetime(2026, 11, 11, 15, 5, tzinfo=kst),
    )
    session = _Session()
    result = collect_google_news_window(
        window, topic_groups=("economy",), session=session, now=datetime(2026, 11, 11, 15, 5, tzinfo=kst)
    )
    assert [call[1]["params"]["q"] for call in session.calls] == [
        '("경제" OR "증시" OR "금리" OR "물가") when:1h'
    ]
    assert session.calls[0][1]["params"]["hl"] == "ko"
    assert result.manifest.metadata["query_mode"] == "recent"


class _DeskSession(_Session):
    """economy returns one article, desk_kr_semis the same article plus another, desk_kr_bio is blocked."""

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        q = kwargs["params"]["q"]
        response = _Response()
        if "바이오" in q:
            def blocked() -> None:
                raise requests.HTTPError("429 Too Many Requests")
            response.raise_for_status = blocked
        elif "반도체" in q:
            response.content = RSS.replace(b"</channel>", b"""<item><title>HBM orders - Example</title>
<link>https://news.google.com/rss/articles/two</link><pubDate>Tue, 22 Sep 2026 16:20:00 GMT</pubDate>
<source>Example</source></item></channel>""")
        return response


def test_desk_groups_tag_shared_articles_and_never_fail_the_economy_window() -> None:
    kst = timezone(timedelta(hours=9))
    window = CollectionWindow(datetime(2026, 9, 23, 0, 5, tzinfo=kst), datetime(2026, 9, 23, 0, 35, tzinfo=kst))
    session = _DeskSession()
    result = collect_google_news_window(
        window, topic_groups=("economy", "desk_kr_semis", "desk_kr_bio"), session=session, gap=0
    )
    assert len(session.calls) == 3
    tags = {e["title"]: e["metadata"]["google_news_topic_group"] for e in result.events}
    assert tags == {"Markets rise": "economy,desk_kr_semis", "HBM orders": "desk_kr_semis"}
    assert set(result.manifest.metadata["failed_groups"]) == {"desk_kr_bio"}
    assert len(result.raw_responses) == 2


def test_economy_failure_still_fails_the_window() -> None:
    kst = timezone(timedelta(hours=9))
    window = CollectionWindow(datetime(2026, 9, 23, 0, 5, tzinfo=kst), datetime(2026, 9, 23, 0, 35, tzinfo=kst))

    class _Down(_Session):
        def get(self, url, **kwargs):
            raise requests.ConnectionError("down")

    with pytest.raises(requests.ConnectionError):
        collect_google_news_window(window, topic_groups=("economy", "desk_kr_semis"), session=_Down(), gap=0)
