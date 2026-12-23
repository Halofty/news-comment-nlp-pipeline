from __future__ import annotations

import math
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Iterable, Sequence
from zoneinfo import ZoneInfo

import requests

from collectors.current.models import CollectionManifest, CollectionWindow
from collectors.google_news import RSS_URL, build_query
from collectors.web_news.normalization import canonicalize_url, normalize_title
from core.events import stable_event_id, utc_now_iso


@dataclass(frozen=True)
class GoogleNewsWindowResult:
    raw_responses: tuple[bytes, ...]
    events: tuple[dict[str, Any], ...]
    manifest: CollectionManifest


# Korean-language search; the analysis day itself is still a KST day.
# "economy" feeds the daily LLM analysis (group_daily selects it by google_news_topic_group).
# The desk_* groups follow Stock-Lab's Korean sector desks (Stock-Lab firm/desks.yaml) and only
# feed per-stock headline counts there (stock_lab.altdata news_count); no LLM request reads them.
TOPIC_GROUPS = {
    "economy": ("경제", "증시", "금리", "물가"),
    "desk_kr_bio": ("바이오", "신약", "임상", "기술이전", "제약사"),
    "desk_kr_medtech": ("의료기기", "진단키트", "미용의료", "디지털헬스"),
    "desk_kr_semis": ("반도체", "HBM", "파운드리", "D램", "낸드"),
    "desk_kr_it": ("소프트웨어", "인공지능", "게임주", "통신사", "엔터주", "플랫폼 기업"),
    "desk_kr_energy": ("정유사", "전력", "원전", "도시가스", "태양광"),
    "desk_kr_materials": ("철강", "석유화학", "2차전지 소재", "비철금속", "시멘트"),
    "desk_kr_industrials": ("조선", "방산", "건설사", "기계", "해운"),
    "desk_kr_discretionary": ("자동차", "유통업계", "화장품", "면세점", "여행업계"),
    "desk_kr_staples": ("식품업계", "음료", "주류", "라면", "담배"),
    "desk_kr_financials": ("은행", "증권사", "보험사", "금융지주", "카드사"),
}
# Only the economy group may fail the window: a blocked or broken desk query is recorded in
# the manifest (failed_groups) and the economy collection and cursor still advance.
REQUIRED_GROUPS = frozenset({"economy"})
REQUEST_GAP_SECONDS = 1.0
RSS_PARAMS = {"hl": "ko", "gl": "KR", "ceid": "KR:ko"}
# Google News resolves after:/before: dates as US Pacific days even for hl=ko
# (verified 2026-11-11: after:11-09 returned KST 11-09 17:00 ~ 11-10 17:00).
QUERY_DAY_TZ = ZoneInfo("America/Los_Angeles")
# Windows starting within this many hours of now use the denser `when:Nh`
# recency search; older windows fall back to Pacific-day date queries.
RECENT_QUERY_MAX_HOURS = 48


def _days_touched(window: CollectionWindow) -> Iterable[date]:
    current = window.start.astimezone(QUERY_DAY_TZ).date()
    final = (window.end.astimezone(QUERY_DAY_TZ) - timedelta(microseconds=1)).date()
    while current <= final:
        yield current
        current += timedelta(days=1)


def _parse_items(xml: bytes, *, topic_group: str, collected_at: str) -> list[dict[str, Any]]:
    root = ET.fromstring(xml)
    events: list[dict[str, Any]] = []
    for item in root.findall("./channel/item"):
        raw_title = (item.findtext("title") or "").strip()
        raw_url = (item.findtext("link") or "").strip()
        raw_published = (item.findtext("pubDate") or "").strip()
        source = item.find("source")
        publisher = ((source.text if source is not None else "") or "Unknown").strip()
        if not raw_title or not raw_url or not raw_published:
            continue
        try:
            published_at = parsedate_to_datetime(raw_published)
        except (TypeError, ValueError):
            continue
        if published_at.tzinfo is None:
            published_at = published_at.replace(tzinfo=timezone.utc)
        published_at = published_at.astimezone(timezone.utc)
        title = raw_title
        suffix = f" - {publisher}"
        if publisher != "Unknown" and title.endswith(suffix):
            title = title[: -len(suffix)].strip()
        url = canonicalize_url(raw_url)
        events.append(
            {
                "event_id": stable_event_id("web_news", url),
                "source_type": "news",
                "source_name": "web_news",
                "event_time": published_at.isoformat().replace("+00:00", "Z"),
                "collected_at": collected_at,
                "language": "ko",
                "title": title,
                "text": title,
                "url": url,
                "community": None,
                "engagement": None,
                "schema_version": 1,
                "metadata": {
                    "publisher": publisher,
                    "source_page_url": RSS_URL,
                    "normalized_title": normalize_title(title),
                    "matched_keywords": topic_group,
                    "google_news_topic_group": topic_group,
                    "google_news_pub_date": raw_published,
                    "text_scope": "title_only",
                },
            }
        )
    return events


def window_queries(
    window: CollectionWindow, keywords: tuple[str, ...], *, now: datetime
) -> tuple[str, list[str]]:
    hours = math.ceil((now - window.start).total_seconds() / 3600)
    if 1 <= hours <= RECENT_QUERY_MAX_HOURS:
        terms = " OR ".join(f'"{keyword}"' for keyword in keywords)
        return "recent", [f"({terms}) when:{hours}h"]
    return "pacific_day", [build_query(keywords, day) for day in _days_touched(window)]


def collect_google_news_window(
    window: CollectionWindow,
    *,
    topic_groups: Sequence[str] | None = None,
    session: requests.Session | None = None,
    timeout: float = 60,
    now: datetime | None = None,
    gap: float = REQUEST_GAP_SECONDS,
) -> GoogleNewsWindowResult:
    """Search every topic group for the window. An article several groups return is kept once
    and tagged with all of them (google_news_topic_group = "economy,desk_kr_semis")."""
    groups = tuple(topic_groups or TOPIC_GROUPS)
    unknown = [group for group in groups if group not in TOPIC_GROUPS]
    if unknown:
        raise ValueError(f"unknown Google News topic group: {unknown}")
    client = session or requests.Session()
    client.headers.setdefault(
        "User-Agent", "news-comment-nlp-pipeline/0.2 (current data collector)"
    )
    collected_at = utc_now_iso()
    raw_responses: list[bytes] = []
    received = 0
    rejected = 0
    unique: dict[str, dict[str, Any]] = {}
    duplicate_count = 0
    capped_requests = 0
    all_queries: list[str] = []
    failed: dict[str, str] = {}
    query_mode = ""
    for group in groups:
        query_mode, queries = window_queries(
            window, TOPIC_GROUPS[group], now=now or datetime.now(timezone.utc)
        )
        for query in queries:
            if all_queries and gap:
                time.sleep(gap)
            all_queries.append(query)
            try:
                response = client.get(
                    RSS_URL, params={"q": query, **RSS_PARAMS}, timeout=timeout
                )
                response.raise_for_status()
                item_count = len(ET.fromstring(response.content).findall("./channel/item"))
            except (requests.RequestException, ET.ParseError) as error:
                if group in REQUIRED_GROUPS:
                    raise
                failed[group] = f"{type(error).__name__}: {str(error)[:200]}"
                break
            raw_responses.append(response.content)
            parsed = _parse_items(response.content, topic_group=group, collected_at=collected_at)
            received += item_count
            rejected += item_count - len(parsed)
            capped_requests += int(item_count >= 100)
            for event in parsed:
                event_id = str(event["event_id"])
                if event_id not in unique:
                    unique[event_id] = event
                    continue
                duplicate_count += 1
                metadata = unique[event_id]["metadata"]
                tags = metadata["google_news_topic_group"].split(",")
                if group not in tags:
                    metadata["google_news_topic_group"] = metadata["matched_keywords"] = ",".join([*tags, group])
    manifest = CollectionManifest(
        source="google_news",
        window=window,
        requested=len(all_queries),
        received=received,
        normalized=len(unique),
        duplicate_in_window=duplicate_count,
        rejected=rejected,
        cursor_before=window.start_utc.isoformat(),
        cursor_after=window.end_utc.isoformat(),
        metadata={
            "topic_group": groups[0],
            "topic_groups": list(groups),
            "failed_groups": failed,
            "query_mode": query_mode,
            "queries": all_queries,
            "requests_hitting_100_result_cap": capped_requests,
            "completeness": "search_index_snapshot_not_complete_news_corpus",
        },
    )
    return GoogleNewsWindowResult(tuple(raw_responses), tuple(unique.values()), manifest)
