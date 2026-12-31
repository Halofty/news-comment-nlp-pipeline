from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from core.events import stable_event_id
from orchestration.current_daily import (
    catch_up_current_day,
    finalize_current_day,
    missing_collection_windows,
    resolve_analysis_dates,
)
from storage.collection_cursor import FileCollectionCursorStore


@pytest.fixture(autouse=True)
def _dcinside_on(monkeypatch) -> None:
    monkeypatch.setattr("orchestration.current_daily.DCINSIDE_ENABLED", True)


def _event(source: str, source_id: str, event_time: str) -> dict:
    return {
        "event_id": stable_event_id(source, source_id),
        "source_type": "news" if source == "web_news" else "comment",
        "source_name": source,
        "event_time": event_time,
        "collected_at": "2026-09-24T00:05:00+09:00",
        "language": "en",
        "title": "Economy headline" if source == "web_news" else None,
        "text": "Economy headline" if source == "web_news" else "A community comment",
        "url": "https://example.com/news" if source == "web_news" else None,
        "community": None if source == "web_news" else "economy",
        "engagement": None if source == "web_news" else 3,
        "schema_version": 1,
        "metadata": {},
    }


def _write_window(root: Path, source: str, events: list[dict], *, status: str = "complete") -> None:
    relative = (
        Path("data/raw/current/google-news")
        if source == "google_news"
        else Path("data/raw/current/community/provider=dcinside")
    )
    directory = root / relative / "collected_date=2026-09-23/window_start=2026-09-23T000000+0900"
    directory.mkdir(parents=True)
    (directory / "events.jsonl").write_text(
        "".join(json.dumps(event) + "\n" for event in events), encoding="utf-8"
    )
    (directory / "manifest.json").write_text(
        json.dumps(
            {
                "source": source,
                "window_start": "2026-09-23T00:00:00+09:00",
                "window_end": "2026-09-24T00:05:00+09:00",
                "requested": 1,
                "received": len(events),
                "normalized": len(events),
                "duplicate_in_window": 0,
                "rejected": 0,
                "status": status,
            }
        ),
        encoding="utf-8",
    )


def _advance_cursors(root: Path) -> None:
    store = FileCollectionCursorStore(root / "data/raw/current/_state")
    boundary = datetime(2026, 9, 23, 15, 5, tzinfo=timezone.utc)
    store.advance(source="google_news", window_end=boundary)
    store.advance(source="dcinside", window_end=boundary)


def test_scheduled_date_uses_interval_end_in_kst() -> None:
    assert resolve_analysis_dates(
        data_interval_end=datetime(2026, 9, 24, 0, 10, tzinfo=timezone.utc),
        scheduled=True,
        start_date="2020-01-01",
        end_date="2020-01-03",
    ) == ["2026-09-23"]


def test_manual_date_range_expands_inclusive_dates() -> None:
    assert resolve_analysis_dates(
        data_interval_end=datetime(2026, 9, 24, tzinfo=timezone.utc),
        scheduled=False,
        start_date="2026-09-20",
        end_date="2026-09-22",
    ) == ["2026-09-20", "2026-09-21", "2026-09-22"]


def test_manual_date_range_does_not_require_data_interval_end() -> None:
    """Regression: Airflow 3 omits data_interval_end from context entirely for a
    manual trigger, so ``context.get("data_interval_end")`` yields None. An explicit
    start_date/end_date must resolve without ever touching that value."""
    assert resolve_analysis_dates(
        data_interval_end=None,
        scheduled=False,
        start_date="2026-09-20",
        end_date="2026-09-22",
    ) == ["2026-09-20", "2026-09-21", "2026-09-22"]


def test_manual_run_without_explicit_dates_still_requires_data_interval_end() -> None:
    with pytest.raises(ValueError, match="data_interval_end"):
        resolve_analysis_dates(data_interval_end=None, scheduled=False)


def test_finalization_filters_kst_day_and_is_idempotent(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("PIPELINE_STORAGE_BACKEND", "local")
    shared = _event("web_news", "shared", "2026-09-23T12:00:00Z")
    _write_window(
        tmp_path,
        "google_news",
        [shared, _event("web_news", "next-day", "2026-09-24T00:00:00+09:00")],
    )
    _write_window(
        tmp_path,
        "dcinside",
        [_event("dcinside", "comment-1", "2026-09-23T14:30:00Z")],
    )
    _advance_cursors(tmp_path)

    first = finalize_current_day(project_root=tmp_path, analysis_date=date(2026, 9, 23))
    second = finalize_current_day(project_root=tmp_path, analysis_date=date(2026, 9, 23))

    assert first["input_rows"] == 2
    assert first["stored_rows"] == 2
    assert first["source_rows"] == {"google_news": 1, "dcinside": 1}
    assert second["events_sha256"] == first["events_sha256"]


def test_finalization_fails_closed_for_partial_source(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("PIPELINE_STORAGE_BACKEND", "local")
    _write_window(tmp_path, "google_news", [_event("web_news", "n", "2026-09-23T12:00:00Z")])
    _write_window(
        tmp_path,
        "dcinside",
        [_event("dcinside", "r", "2026-09-23T12:00:00Z")],
        status="partial",
    )
    _advance_cursors(tmp_path)

    with pytest.raises(RuntimeError, match="incomplete dcinside"):
        finalize_current_day(project_root=tmp_path, analysis_date=date(2026, 9, 23))


def test_finalization_fails_closed_for_collection_gap(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("PIPELINE_STORAGE_BACKEND", "local")
    _write_window(tmp_path, "google_news", [_event("web_news", "n", "2026-09-23T12:00:00Z")])
    _write_window(tmp_path, "dcinside", [_event("dcinside", "r", "2026-09-23T12:00:00Z")])
    manifest_path = next(
        (tmp_path / "data/raw/current/google-news").glob("**/manifest.json")
    )
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["window_start"] = "2026-09-23T00:30:00+09:00"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    _advance_cursors(tmp_path)

    with pytest.raises(RuntimeError, match="google_news collection gap"):
        finalize_current_day(project_root=tmp_path, analysis_date=date(2026, 9, 23))


def test_offset_windows_jointly_cover_slots_and_only_real_gaps_are_missing(tmp_path) -> None:
    root = tmp_path / "data/raw/current/google-news/collected_date=2026-09-23"
    first = datetime.fromisoformat("2026-09-22T23:35:00+09:00")
    for index in range(49):  # :05-:35 schedule, 23:35 the day before to 00:05 the day after
        if index == 20:  # 09:35-10:05 was never collected
            continue
        start = first + timedelta(minutes=30 * index)
        directory = root / f"window_start={index:02d}"
        directory.mkdir(parents=True)
        (directory / "manifest.json").write_text(
            json.dumps(
                {
                    "window_start": start.isoformat(),
                    "window_end": (start + timedelta(minutes=30)).isoformat(),
                    "status": "complete",
                }
            ),
            encoding="utf-8",
        )

    missing = missing_collection_windows(
        project_root=tmp_path, analysis_date=date(2026, 9, 23), source="google_news"
    )
    assert [window.start.strftime("%H:%M") for window in missing] == ["09:30", "10:00"]


def test_fixture_catch_up_fills_day_and_finalizes_without_api_keys(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setenv("PIPELINE_STORAGE_BACKEND", "local")
    selected = date(2026, 9, 23)

    assert len(
        missing_collection_windows(
            project_root=tmp_path,
            analysis_date=selected,
            source="dcinside",
            interval_minutes=720,
        )
    ) == 2

    catch_up = catch_up_current_day(
        project_root=tmp_path,
        analysis_date=selected,
        source_mode="fixture",
        interval_minutes=720,
    )
    finalized = finalize_current_day(
        project_root=tmp_path,
        analysis_date=selected,
    )

    assert catch_up["collected_windows"] == {"google_news": 1, "dcinside": 1}
    assert finalized["source_rows"] == {"google_news": 1, "dcinside": 2}
    assert finalized["stored_rows"] == 3


def test_provisional_today_is_built_then_replaced_by_finalization(
    tmp_path, monkeypatch
) -> None:
    from orchestration.current_daily import build_provisional_current_day
    from serving.snapshot import load_latest_provisional

    monkeypatch.setenv("PIPELINE_STORAGE_BACKEND", "local")
    _write_window(
        tmp_path,
        "google_news",
        [
            _event("web_news", "morning", "2026-09-23T01:00:00Z"),
            _event("web_news", "after-now", "2026-09-23T14:00:00Z"),
        ],
    )
    _write_window(tmp_path, "dcinside", [_event("dcinside", "p", "2026-09-23T02:00:00Z")])

    provisional = build_provisional_current_day(
        project_root=tmp_path,
        analysis_date=date(2026, 9, 23),
        now=datetime(2026, 9, 23, 12, 0, tzinfo=timezone.utc),
    )
    assert provisional["status"] == "provisional"
    # Events after "now" are excluded even if a window already contains them.
    assert provisional["source_rows"] == {"google_news": 1, "dcinside": 1}
    assert load_latest_provisional(data_root=tmp_path / "data/provisional/current")[
        "analysis_date"
    ] == "2026-09-23"

    _advance_cursors(tmp_path)
    finalize_current_day(project_root=tmp_path, analysis_date=date(2026, 9, 23))
    assert load_latest_provisional(data_root=tmp_path / "data/provisional/current") is None


def test_duplicate_article_keeps_topic_groups_of_every_window(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("PIPELINE_STORAGE_BACKEND", "local")
    rows = []
    for tags in ("desk_kr_semis", "economy,desk_kr_semis"):
        row = _event("web_news", "same", "2026-09-23T12:00:00Z")
        row["metadata"] = {"google_news_topic_group": tags, "matched_keywords": tags}
        rows.append(row)
    _write_window(tmp_path, "google_news", rows)
    _write_window(tmp_path, "dcinside", [_event("dcinside", "p", "2026-09-23T12:00:00Z")])
    _advance_cursors(tmp_path)

    finalized = finalize_current_day(project_root=tmp_path, analysis_date=date(2026, 9, 23))
    stored = [
        json.loads(line)
        for line in (tmp_path / finalized["events_path"]).read_text(encoding="utf-8").splitlines()
    ]
    news = next(row for row in stored if row["source_name"] == "web_news")
    assert news["metadata"]["google_news_topic_group"] == "desk_kr_semis,economy"
    assert news["metadata"]["matched_keywords"] == "desk_kr_semis,economy"
    community = next(row for row in stored if row["source_name"] == "dcinside")
    assert community["metadata"] == {}


def test_day_is_finalized_from_news_only_when_dcinside_refuses_access(
    tmp_path, monkeypatch
) -> None:
    from collectors.current.dcinside import DcinsideAccessDenied
    from orchestration import current_daily

    monkeypatch.setenv("PIPELINE_STORAGE_BACKEND", "local")
    selected = date(2026, 9, 23)
    _write_window(tmp_path, "google_news", [_event("web_news", "n", "2026-09-23T12:00:00Z")])
    # A partially collected DC day: the refused source is left out entirely.
    _write_window(
        tmp_path,
        "dcinside",
        [_event("dcinside", "p", "2026-09-23T02:00:00Z")],
        status="partial",
    )
    store = FileCollectionCursorStore(tmp_path / "data/raw/current/_state")
    store.advance(source="google_news", window_end=datetime(2026, 9, 23, 15, 5, tzinfo=timezone.utc))
    store.advance(source="dcinside", window_end=datetime(2026, 9, 23, 3, 0, tzinfo=timezone.utc))
    calls = []

    def refuse(**kwargs):
        calls.append(kwargs["requested_window"])
        raise DcinsideAccessDenied("403 Forbidden")

    monkeypatch.setattr(current_daily, "collect_dcinside_raw", refuse)
    catch_up = catch_up_current_day(
        project_root=tmp_path, analysis_date=selected, source_mode="live"
    )
    assert len(calls) == 1
    assert catch_up["unavailable_sources"] == {"dcinside": "403 Forbidden"}

    finalized = finalize_current_day(
        project_root=tmp_path,
        analysis_date=selected,
        unavailable_sources=catch_up["unavailable_sources"],
    )
    assert finalized["source_rows"] == {"google_news": 1, "dcinside": 0}
    assert finalized["unavailable_sources"] == {"dcinside": "403 Forbidden"}
    # The next window after access returns starts at the day boundary, not at the outage.
    assert store.load("dcinside")["window_end"] == "2026-09-23T15:00:00Z"

    with pytest.raises(ValueError, match="cannot be skipped"):
        finalize_current_day(
            project_root=tmp_path,
            analysis_date=selected,
            unavailable_sources={"google_news": "403"},
        )


def test_dcinside_off_makes_no_request_and_keeps_fully_collected_days(tmp_path, monkeypatch) -> None:
    from orchestration import current_daily

    def fail(**kwargs):
        raise AssertionError("DC Inside must not be requested while it is off")

    monkeypatch.setenv("PIPELINE_STORAGE_BACKEND", "local")
    monkeypatch.setattr(current_daily, "DCINSIDE_ENABLED", False)
    monkeypatch.setattr(current_daily, "collect_dcinside_raw", fail)
    selected = date(2026, 9, 23)
    _write_window(tmp_path, "google_news", [_event("web_news", "n", "2026-09-23T12:00:00Z")])
    _advance_cursors(tmp_path)

    def run() -> dict:
        catch_up = catch_up_current_day(
            project_root=tmp_path, analysis_date=selected, source_mode="live"
        )
        return finalize_current_day(
            project_root=tmp_path,
            analysis_date=selected,
            unavailable_sources=catch_up["unavailable_sources"],
        )

    news_only = run()
    assert news_only["source_rows"] == {"google_news": 1, "dcinside": 0}
    assert news_only["unavailable_sources"] == {"dcinside": "수집 중단"}

    _write_window(tmp_path, "dcinside", [_event("dcinside", "p", "2026-09-23T12:00:00Z")])
    collected = run()
    assert collected["source_rows"] == {"google_news": 1, "dcinside": 1}
    assert collected["unavailable_sources"] == {}


def test_other_dcinside_errors_still_block_the_day(tmp_path, monkeypatch) -> None:
    import requests

    from orchestration import current_daily

    _write_window(tmp_path, "google_news", [_event("web_news", "n", "2026-09-23T12:00:00Z")])

    def fail(**kwargs):
        raise requests.HTTPError("503")

    monkeypatch.setattr(current_daily, "collect_dcinside_raw", fail)
    with pytest.raises(requests.HTTPError):
        catch_up_current_day(
            project_root=tmp_path, analysis_date=date(2026, 9, 23), source_mode="live"
        )
