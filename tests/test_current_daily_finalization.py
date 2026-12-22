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
