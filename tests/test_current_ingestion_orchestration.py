from __future__ import annotations

from datetime import datetime, timedelta, timezone

from collectors.current.models import CollectionWindow
from orchestration.current_ingestion import _effective_window
from orchestration.current_ingestion import (
    collect_google_news_raw,
    collect_dcinside_raw,
    resolve_collection_window,
    validate_source_mode,
)
import pytest


def test_effective_window_backfills_gap_from_cursor() -> None:
    requested = CollectionWindow(
        datetime(2026, 9, 23, 1, tzinfo=timezone.utc),
        datetime(2026, 9, 23, 1, 30, tzinfo=timezone.utc),
    )
    effective = _effective_window(
        requested,
        cursor={"window_end": "2026-09-23T00:30:00Z"},
    )
    assert effective.start_utc == datetime(2026, 9, 23, 0, 30, tzinfo=timezone.utc)
    assert effective.end_utc - effective.start_utc == timedelta(hours=1)


def test_resolve_collection_window_prefers_explicit_manual_params() -> None:
    window = resolve_collection_window(
        window_start="2026-09-23T01:00:00+09:00",
        window_end="2026-09-23T01:30:00+09:00",
        data_interval_end=datetime(2026, 9, 23, tzinfo=timezone.utc),
    )
    assert window.start == datetime.fromisoformat("2026-09-23T01:00:00+09:00")
    assert window.end == datetime.fromisoformat("2026-09-23T01:30:00+09:00")


def test_resolve_collection_window_rejects_partial_manual_params() -> None:
    with pytest.raises(ValueError, match="must be provided together"):
        resolve_collection_window(
            window_start="2026-09-23T01:00:00+09:00",
            window_end=None,
            data_interval_end=datetime(2026, 9, 23, tzinfo=timezone.utc),
        )


def test_resolve_collection_window_derives_fixed_width_from_zero_width_interval() -> None:
    """Regression: Airflow 3's CronTriggerTimetable reports data_interval_start ==
    data_interval_end == trigger time for a plain cron-string schedule, so the
    window must come from data_interval_end and this DAG's own 30-minute cadence,
    never from comparing it against data_interval_start."""
    trigger_time = datetime(2026, 9, 29, 16, 35, tzinfo=timezone.utc)
    window = resolve_collection_window(
        window_start=None,
        window_end=None,
        data_interval_end=trigger_time,
    )
    assert window.end_utc == trigger_time
    assert window.end_utc - window.start_utc == timedelta(minutes=30)


def test_resolve_collection_window_manual_run_without_params_needs_data_interval_end() -> None:
    """Regression: Airflow 3 omits data_interval_end from context entirely for a
    manual trigger with no params, so this must fail with an actionable message
    instead of the caller's bare KeyError."""
    with pytest.raises(ValueError, match="window_start and window_end explicitly"):
        resolve_collection_window(window_start=None, window_end=None, data_interval_end=None)


def test_fixture_mode_collects_both_sources_without_credentials(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("PIPELINE_STORAGE_BACKEND", "local")
    window = CollectionWindow(
        datetime(2026, 9, 23, 0, tzinfo=timezone.utc),
        datetime(2026, 9, 23, 0, 30, tzinfo=timezone.utc),
    )

    news = collect_google_news_raw(
        project_root=tmp_path,
        requested_window=window,
        source_mode="fixture",
    )
    community = collect_dcinside_raw(
        project_root=tmp_path,
        requested_window=window,
        source_mode="fixture",
    )

    assert news["normalized"] == 1
    assert community["normalized"] == 2
    assert news["source_mode"] == community["source_mode"] == "fixture"


def test_shadow_mode_only_requires_live_google_news_session(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("PIPELINE_STORAGE_BACKEND", "local")
    window = CollectionWindow(
        datetime(2026, 9, 23, 0, tzinfo=timezone.utc),
        datetime(2026, 9, 23, 0, 30, tzinfo=timezone.utc),
    )

    community = collect_dcinside_raw(
        project_root=tmp_path,
        requested_window=window,
        source_mode="shadow",
    )

    assert community["normalized"] == 2
    assert community["source_mode"] == "shadow"


def test_source_mode_rejects_unknown_values() -> None:
    with pytest.raises(ValueError, match="source_mode"):
        validate_source_mode("scrape")
