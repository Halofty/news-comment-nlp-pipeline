from __future__ import annotations

import os
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Sequence

import requests
from lxml import html as lxml_html

from collectors.current.models import KST, CollectionManifest, CollectionWindow
from core.events import stable_event_id, utc_now_iso
from core.text_quality import analyze_text_quality

BASE_URL = "https://gall.dcinside.com"
USER_AGENT = "news-comment-nlp-pipeline/0.3 (research; current data collector)"
# 경제 갤러리, 부동산 갤러리. stock_new* is disallowed by robots.txt.
DEFAULT_GALLERIES = ("economy", "immovables")
FETCH_ATTEMPTS = 3


class DcinsideAccessDenied(requests.HTTPError):
    """The site answered 403 to robots.txt or a gallery list: it refuses this collector.

    Never retried or worked around. A 403 on a single post is not this error.
    """


def galleries_from_env() -> tuple[str, ...]:
    value = os.getenv("DCINSIDE_GALLERIES", "")
    galleries = tuple(item.strip() for item in value.split(",") if item.strip())
    return galleries or DEFAULT_GALLERIES


@dataclass(frozen=True)
class DcinsideWindowResult:
    raw_rows: tuple[dict[str, Any], ...]
    events: tuple[dict[str, Any], ...]
    manifest: CollectionManifest


def parse_robots(text: str) -> tuple[tuple[bool, str], ...]:
    """Allow/Disallow rules of the `User-agent: *` group."""
    rules: list[tuple[bool, str]] = []
    agents: set[str] = set()
    rules_started = False
    for raw in text.splitlines():
        key, _, value = raw.split("#", 1)[0].partition(":")
        key, value = key.strip().casefold(), value.strip()
        if key == "user-agent":
            if rules_started:
                agents, rules_started = set(), False
            agents.add(value.casefold())
        elif key in {"allow", "disallow"}:
            rules_started = True
            if "*" in agents and value:
                rules.append((key == "allow", value))
    return tuple(rules)


def robots_allows(rules: Sequence[tuple[bool, str]], path: str) -> bool:
    # Longest match wins (RFC 9309). urllib.robotparser uses first match, which
    # would let DC's leading `Allow: /` override every gallery block.
    best_length, allowed = -1, True
    for rule_allows, pattern in rules:
        anchored = pattern.endswith("$")
        regex = re.escape(pattern.rstrip("$")).replace(r"\*", ".*") + ("$" if anchored else "")
        if re.match(regex, path) and (
            len(pattern) > best_length or (len(pattern) == best_length and rule_allows)
        ):
            best_length, allowed = len(pattern), rule_allows
    return allowed


def _int(values: list[str]) -> int:
    digits = re.sub(r"[^0-9]", "", "".join(values))
    return int(digits) if digits else 0


def _has_class(name: str) -> str:
    return f"contains(concat(' ', normalize-space(@class), ' '), ' {name} ')"


def parse_list_page(html: str) -> list[dict[str, Any]]:
    rows = []
    document = lxml_html.fromstring(html)
    for row in document.xpath(f"//tr[{_has_class('ub-content')} and {_has_class('us-post')}]"):
        number = (row.get("data-no") or "").strip()
        created = next(iter(row.xpath(f"./td[{_has_class('gall_date')}]/@title")), None)
        title = " ".join(
            text.strip()
            for text in row.xpath(
                f"./td[{_has_class('gall_tit')}]/a[not({_has_class('reply_numbox')})]//text()"
            )
            if text.strip()
        )
        if not number.isdigit() or not created or not title:
            continue
        rows.append(
            {
                "no": int(number),
                "title": title,
                # The list shows KST wall-clock time without an offset.
                "created_at": datetime.fromisoformat(created).replace(tzinfo=KST),
                "view_count": _int(row.xpath(f"./td[{_has_class('gall_count')}]/text()")),
                "recommend": _int(row.xpath(f"./td[{_has_class('gall_recommend')}]/text()")),
                "comment_count": _int(row.xpath(f".//span[{_has_class('reply_num')}]/text()")),
            }
        )
    return rows


def parse_view_body(html: str) -> str:
    texts = lxml_html.fromstring(html).xpath(
        f"//div[{_has_class('write_div')}]//text()"
        "[not(ancestor::script) and not(ancestor::style)]"
    )
    return "\n".join(text.strip() for text in texts if text.strip())


def collect_dcinside_window(
    window: CollectionWindow,
    *,
    galleries: Sequence[str] | None = None,
    session: requests.Session | None = None,
    timeout: float = 30,
    # ~50 posts per page: enough for a full-day catch-up of a busy gallery.
    max_pages_per_gallery: int = 50,
    delay_seconds: float = 1.0,
) -> DcinsideWindowResult:
    selected = tuple(galleries or galleries_from_env())
    if len({value.casefold() for value in selected}) != len(selected):
        raise ValueError("galleries must be unique")
    client = session or requests.Session()
    client.headers["User-Agent"] = USER_AGENT

    def fetch(path: str) -> str:
        """GET with backoff for 429, 5xx, connection errors and empty pages."""
        for attempt in range(1, FETCH_ATTEMPTS + 1):
            last = attempt == FETCH_ATTEMPTS
            try:
                response = client.get(BASE_URL + path, timeout=timeout)
            except (requests.ConnectionError, requests.Timeout):
                if last:
                    raise
            else:
                if response.status_code == 403 and not path.startswith("/board/view/"):
                    raise DcinsideAccessDenied(
                        f"403 Forbidden: {BASE_URL + path}", response=response
                    )
                transient = response.status_code == 429 or response.status_code >= 500
                if not transient or last:
                    response.raise_for_status()
                    if response.text.strip():
                        time.sleep(delay_seconds)
                        return response.text
                    if last:
                        raise RuntimeError(f"dcinside returned an empty page: {path}")
            time.sleep(delay_seconds * 5 * attempt)
        raise AssertionError("unreachable")

    rules = parse_robots(fetch("/robots.txt"))
    collected_at = utc_now_iso()
    raw_rows: list[dict[str, Any]] = []
    events: dict[str, dict[str, Any]] = {}
    requests_made = 1
    received = rejected = duplicates = robots_skipped = deleted = 0
    truncated: list[str] = []

    for gallery in selected:
        list_path = f"/board/lists/?id={gallery}"
        if not robots_allows(rules, list_path):
            raise ValueError(f"robots.txt disallows dcinside gallery: {gallery}")
        in_window: list[dict[str, Any]] = []
        reached_start = False
        for page in range(1, max_pages_per_gallery + 1):
            rows = parse_list_page(fetch(f"{list_path}&page={page}"))
            requests_made += 1
            if not rows:
                reached_start = True
                break
            for row in rows:
                if row["created_at"] < window.start:
                    reached_start = True
                elif row["created_at"] < window.end:
                    in_window.append(row)
            if reached_start:
                break
        if not reached_start:
            truncated.append(gallery)

        for row in in_window:
            received += 1
            view_path = f"/board/view/?id={gallery}&no={row['no']}"
            if not robots_allows(rules, view_path):
                robots_skipped += 1
                rejected += 1
                continue
            requests_made += 1
            try:
                body = parse_view_body(fetch(view_path))
            except requests.HTTPError as error:
                if error.response is None or error.response.status_code != 404:
                    raise
                # Deleted between the list page and this request: not a collection gap.
                deleted += 1
                rejected += 1
                continue
            # Author nickname, user id and IP prefix are never read or stored.
            raw = {
                "gallery": gallery,
                "no": row["no"],
                "title": row["title"],
                "body": body,
                "created_at": row["created_at"].isoformat(),
                "view_count": row["view_count"],
                "recommend": row["recommend"],
                "comment_count": row["comment_count"],
            }
            raw_rows.append(raw)
            quality = analyze_text_quality(f"{row['title']}\n{body}".strip())
            if quality.quality_status in {"reject", "quarantine"}:
                rejected += 1
                continue
            event_id = stable_event_id("dcinside", f"{gallery}:{row['no']}")
            if event_id in events:
                duplicates += 1
                continue
            events[event_id] = {
                "event_id": event_id,
                "source_type": "comment",
                "source_name": "dcinside",
                "event_time": row["created_at"]
                .astimezone(timezone.utc)
                .isoformat()
                .replace("+00:00", "Z"),
                "collected_at": collected_at,
                "language": "ko",
                "title": row["title"],
                "text": quality.text_clean,
                "url": BASE_URL + view_path,
                "community": gallery,
                "engagement": row["recommend"],
                "schema_version": 1,
                "metadata": {
                    "post_no": row["no"],
                    "view_count": row["view_count"],
                    "comment_count": row["comment_count"],
                    "collection_scope": "current_dcinside_posts",
                    "quality_policy_version": quality.quality_policy_version,
                    "quality_status": quality.quality_status,
                    "quality_flags": list(quality.quality_flags),
                },
            }

    status = "partial" if truncated else "complete"
    manifest = CollectionManifest(
        source="dcinside",
        window=window,
        requested=requests_made,
        received=received,
        normalized=len(events),
        duplicate_in_window=duplicates,
        rejected=rejected,
        status=status,
        cursor_before=window.start_utc.isoformat(),
        cursor_after=window.end_utc.isoformat() if status == "complete" else None,
        metadata={
            "galleries": list(selected),
            "truncated_galleries": truncated,
            "robots_skipped_posts": robots_skipped,
            "deleted_posts": deleted,
            "raw_rows_exclude_author_fields": True,
        },
    )
    return DcinsideWindowResult(tuple(raw_rows), tuple(events.values()), manifest)
