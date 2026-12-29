from __future__ import annotations

from datetime import datetime

import pytest
import requests

from collectors.current.dcinside import (
    DcinsideAccessDenied,
    collect_dcinside_window,
    parse_robots,
    robots_allows,
)
from collectors.current.models import KST, CollectionWindow
from core.events import validate_event

ROBOTS = """
User-agent: GPTBot
Disallow: /
User-agent: *
Allow: /
Disallow: /board/lists/?id=stock_new
Disallow: /board/view/?id=economy&no=103
"""


def _row(no: int, created: str, title: str) -> str:
    # Mirrors the real list markup, including the author cells that must be dropped.
    return f"""
<tr class="ub-content us-post" data-no="{no}" data-type="icon_txt">
  <td class="gall_num">{no}</td>
  <td class="gall_tit ub-word"><a href="/board/view/?id=economy&no={no}&page=1">
    <em class="icon_img icon_txt"></em>{title}</a>
    <a class="reply_numbox" href="#"><span class="reply_num">[2]</span></a></td>
  <td class="gall_writer ub-writer" data-nick="닉네임" data-uid="secret-uid" data-ip="1.245"></td>
  <td class="gall_date" title="{created}">11.09</td>
  <td class="gall_count">57</td>
  <td class="gall_recommend">4</td>
</tr>"""


LIST_PAGE = f"""<table>
<tr class="ub-content" data-no="1" data-type="icon_notice"><td class="gall_tit"><a>공지</a></td>
<td class="gall_date" title="2005-05-27 18:38:59"></td></tr>
{_row(104, "2026-11-10 12:40:00", "창 밖 이후 글")}
{_row(103, "2026-11-10 12:20:00", "robots 차단 글")}
{_row(102, "2026-11-10 12:10:00", "금리 동결 이야기")}
{_row(101, "2026-11-10 11:50:00", "창 이전 글")}
</table>"""

VIEW_PAGE = """<div class="write_div" style="width:900px;">
<p>한은이 금리를</p><p>동결했네요</p><script>ignored()</script></div>"""


class _Response:
    def __init__(self, text: str, status_code: int = 200) -> None:
        self.text = text
        self.status_code = status_code

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(str(self.status_code), response=self)


class _Session:
    def __init__(self) -> None:
        self.headers: dict[str, str] = {}
        self.paths: list[str] = []

    def get(self, url: str, **kwargs) -> _Response:
        path = url.removeprefix("https://gall.dcinside.com")
        self.paths.append(path)
        if path == "/robots.txt":
            return _Response(ROBOTS)
        if path.startswith("/board/lists/"):
            return _Response(LIST_PAGE)
        return _Response(VIEW_PAGE)


WINDOW = CollectionWindow(
    datetime(2026, 11, 10, 12, 0, tzinfo=KST),
    datetime(2026, 11, 10, 12, 30, tzinfo=KST),
)


def test_dcinside_collects_window_posts_without_author_fields() -> None:
    session = _Session()
    result = collect_dcinside_window(
        WINDOW, galleries=["economy"], session=session, delay_seconds=0
    )

    assert len(result.events) == 1
    event = validate_event(result.events[0])
    assert event["source_name"] == "dcinside"
    assert event["event_time"] == "2026-11-10T03:10:00Z"
    assert event["title"] == "금리 동결 이야기"
    assert event["text"].endswith("한은이 금리를\n동결했네요")
    assert "ignored" not in event["text"]
    assert event["engagement"] == 4
    assert event["metadata"]["comment_count"] == 2
    serialized = repr(result.raw_rows) + repr(result.events)
    for author_value in ("닉네임", "secret-uid", "1.245"):
        assert author_value not in serialized
    # One list page was enough (it reached posts older than the window), and the
    # robots-disallowed post 103 was never fetched.
    assert "/board/view/?id=economy&no=103" not in session.paths
    assert result.manifest.status == "complete"
    assert result.manifest.received == 2
    assert result.manifest.metadata["robots_skipped_posts"] == 1


class _ViewSession(_Session):
    """Serves the given responses, in order, for post pages."""

    def __init__(self, *views: _Response) -> None:
        super().__init__()
        self.views = list(views)

    def get(self, url: str, **kwargs) -> _Response:
        response = super().get(url, **kwargs)
        return self.views.pop(0) if "/board/view/" in url else response


def _collect(session: _Session):
    return collect_dcinside_window(
        WINDOW, galleries=["economy"], session=session, delay_seconds=0
    )


def test_post_deleted_after_listing_does_not_fail_the_window() -> None:
    result = _collect(_ViewSession(_Response("", 404)))
    assert result.events == ()
    assert result.manifest.status == "complete"
    assert result.manifest.metadata["deleted_posts"] == 1


def test_transient_errors_and_empty_pages_are_retried() -> None:
    result = _collect(_ViewSession(_Response("", 520), _Response(""), _Response(VIEW_PAGE)))
    assert len(result.events) == 1
    assert result.manifest.metadata["deleted_posts"] == 0


@pytest.mark.parametrize("status_code,attempts", [(503, 3), (403, 1)])
def test_other_http_errors_still_fail_the_window(status_code, attempts) -> None:
    session = _ViewSession(*[_Response("", status_code)] * 3)
    with pytest.raises(requests.HTTPError):
        _collect(session)
    assert 3 - len(session.views) == attempts


def test_refused_gallery_list_is_access_denied_and_asked_once() -> None:
    class _Refused(_Session):
        def get(self, url: str, **kwargs) -> _Response:
            response = super().get(url, **kwargs)
            return _Response("", 403) if "/board/lists/" in url else response

    session = _Refused()
    with pytest.raises(DcinsideAccessDenied, match="403"):
        _collect(session)
    assert len(session.paths) == 2  # robots.txt and one list request

    with pytest.raises(requests.HTTPError) as single_post:
        _collect(_ViewSession(_Response("", 403)))
    assert not isinstance(single_post.value, DcinsideAccessDenied)


def test_dcinside_refuses_robots_blocked_gallery() -> None:
    with pytest.raises(ValueError, match="stock_new"):
        collect_dcinside_window(
            WINDOW, galleries=["stock_new"], session=_Session(), delay_seconds=0
        )


def test_robots_uses_longest_match_not_first_match() -> None:
    rules = parse_robots(ROBOTS)
    assert robots_allows(rules, "/board/lists/?id=economy&page=1")
    assert not robots_allows(rules, "/board/lists/?id=stock_new&page=1")
    assert not robots_allows(rules, "/board/view/?id=economy&no=103")
