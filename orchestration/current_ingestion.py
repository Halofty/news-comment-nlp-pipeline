from __future__ import annotations

import json
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Iterable, Mapping

from collectors.current.google_news import collect_google_news_window
from collectors.current.dcinside import collect_dcinside_window
from collectors.current.fixtures import fixture_dcinside_window, fixture_google_news_window
from collectors.current.models import KST, CollectionManifest, CollectionWindow
from storage.collection_cursor import FileCollectionCursorStore
from storage.data_lake import publish_artifact_if_enabled
from storage.jsonl import write_jsonl

SOURCE_MODES = frozenset({"fixture", "shadow", "live"})


def validate_source_mode(value: str) -> str:
    mode = value.strip().casefold()
    if mode not in SOURCE_MODES:
        raise ValueError("source_mode must be fixture, shadow, or live")
    return mode


def _atomic_bytes(path: Path, value: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    try:
        temporary.write_bytes(value)
        temporary.replace(path)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise


def _atomic_json(path: Path, value: Mapping[str, Any]) -> None:
    _atomic_bytes(
        path,
        (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode("utf-8"),
    )


def _atomic_raw_jsonl(path: Path, rows: Iterable[Mapping[str, Any]]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    count = 0
    try:
        with temporary.open("w", encoding="utf-8") as handle:
            for row in rows:
                handle.write(json.dumps(dict(row), ensure_ascii=False) + "\n")
                count += 1
        temporary.replace(path)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise
    return count


def _parse_timestamp(value: str) -> datetime:
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    parsed = datetime.fromisoformat(normalized)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("cursor timestamp must include a timezone")
    return parsed


def _parse_optional_timestamp(value: str | None) -> datetime | None:
    if not value:
        return None
    return _parse_timestamp(str(value))


def resolve_collection_window(
    *,
    window_start: str | None,
    window_end: str | None,
    data_interval_end: datetime | None,
    window_minutes: int = 30,
) -> CollectionWindow:
    """Resolve the raw-ingestion window for a manual or scheduled DAG trigger.

    Airflow 3's default CronTriggerTimetable reports a zero-width data_interval
    (data_interval_start == data_interval_end == trigger time) for a plain
    cron-string schedule, so a scheduled run's window cannot be read off
    data_interval_start -- it is derived here from data_interval_end and this
    DAG's own fixed cadence instead. A manual trigger without explicit
    window_start/window_end also omits data_interval_end entirely in Airflow 3,
    which must fail with a clear message rather than a bare KeyError.
    """
    manual_start = _parse_optional_timestamp(window_start)
    manual_end = _parse_optional_timestamp(window_end)
    if (manual_start is None) != (manual_end is None):
        raise ValueError("window_start and window_end must be provided together")
    if manual_start is not None and manual_end is not None:
        return CollectionWindow(manual_start, manual_end)
    if data_interval_end is None:
        raise ValueError(
            "manual runs without window_start/window_end need a scheduled "
            "data_interval_end; pass window_start and window_end explicitly"
        )
    if data_interval_end.tzinfo is None or data_interval_end.utcoffset() is None:
        raise ValueError("data_interval_end must include a timezone")
    # Airflow's context passes a pendulum.DateTime. Subtracting a stdlib
    # timedelta from one whose tzinfo is a zoneinfo.ZoneInfo (rather than
    # pendulum's own Timezone) silently drops tzinfo on the result, so the
    # value is round-tripped through isoformat() into a plain stdlib
    # datetime first, where timedelta arithmetic behaves normally.
    end = datetime.fromisoformat(data_interval_end.astimezone(KST).isoformat())
    return CollectionWindow(end - timedelta(minutes=window_minutes), end)


def _effective_window(
    requested: CollectionWindow,
    *,
    cursor: Mapping[str, Any] | None,
) -> CollectionWindow:
    if cursor is None:
        return requested
    cursor_end = _parse_timestamp(str(cursor["window_end"]))
    if cursor_end < requested.start_utc:
        return CollectionWindow(cursor_end, requested.end)
    return requested


def _window_directory(project_root: Path, source: str, window: CollectionWindow) -> Path:
    return (
        project_root
        / "data"
        / "raw"
        / "current"
        / source
        / f"collected_date={window.collected_date}"
        / f"window_start={window.window_id}"
    )


def _publish(paths: Iterable[Path]) -> list[dict[str, Any]]:
    published: list[dict[str, Any]] = []
    for path in paths:
        result = publish_artifact_if_enabled(path)
        if result is not None:
            published.append(result.to_dict())
    return published


def _finalize_source(
    *,
    source: str,
    manifest: CollectionManifest,
    artifact_paths: list[Path],
    cursor_store: FileCollectionCursorStore,
) -> dict[str, Any]:
    manifest_path = artifact_paths[-1]
    published = _publish(artifact_paths)
    if manifest.status != "complete":
        return {
            "source": source,
            "status": manifest.status,
            "manifest_path": str(manifest_path),
            "cursor_advanced": False,
            "published": published,
        }
    existing_cursor = cursor_store.load(source)
    cursor_advanced = True
    if existing_cursor is not None and _parse_timestamp(
        str(existing_cursor["window_end"])
    ) >= manifest.window.end_utc:
        cursor = existing_cursor
        cursor_advanced = False
    else:
        cursor = cursor_store.advance(
            source=source,
            window_end=manifest.window.end,
            metadata={"manifest_path": str(manifest_path)},
        )
    cursor_path = cursor_store.path_for(source)
    cursor_publication = publish_artifact_if_enabled(cursor_path)
    if cursor_publication is not None:
        published.append(cursor_publication.to_dict())
    return {
        "source": source,
        "status": manifest.status,
        "manifest_path": str(manifest_path),
        "cursor": cursor,
        "cursor_advanced": cursor_advanced,
        "published": published,
    }


def collect_google_news_raw(
    *,
    project_root: Path,
    requested_window: CollectionWindow,
    session: Any | None = None,
    source_mode: str = "live",
) -> dict[str, Any]:
    mode = validate_source_mode(source_mode)
    cursor_store = FileCollectionCursorStore(
        project_root / "data/raw/current/_state"
    )
    window = _effective_window(
        requested_window, cursor=cursor_store.load("google_news")
    )
    result = (
        fixture_google_news_window(window)
        if mode == "fixture"
        else collect_google_news_window(window, session=session)
    )
    directory = _window_directory(project_root, "google-news", window)
    raw_paths: list[Path] = []
    for index, raw in enumerate(result.raw_responses, start=1):
        path = directory / f"response-{index:02d}.xml"
        _atomic_bytes(path, raw)
        raw_paths.append(path)
    events_path = directory / "events.jsonl"
    # Publish the complete artifact set only after raw, events and manifest all exist.
    write_jsonl(result.events, events_path, publish=False)
    manifest_path = directory / "manifest.json"
    _atomic_json(manifest_path, result.manifest.to_dict())
    finalized = _finalize_source(
        source="google_news",
        manifest=result.manifest,
        artifact_paths=[*raw_paths, events_path, manifest_path],
        cursor_store=cursor_store,
    )
    finalized.update(
        {
            "events_path": str(events_path),
            "normalized": result.manifest.normalized,
            "window": window.to_dict(),
            "source_mode": mode,
        }
    )
    return finalized


# Off since 2026-12-31: the site answers 403. Set True to collect again.
DCINSIDE_ENABLED = False


def collect_dcinside_raw(
    *,
    project_root: Path,
    requested_window: CollectionWindow,
    session: Any | None = None,
    source_mode: str = "live",
    delay_seconds: float = 1.0,
) -> dict[str, Any]:
    mode = validate_source_mode(source_mode)
    cursor_store = FileCollectionCursorStore(
        project_root / "data/raw/current/_state"
    )
    window = _effective_window(requested_window, cursor=cursor_store.load("dcinside"))
    result = (
        fixture_dcinside_window(window)
        if mode in {"fixture", "shadow"}
        else collect_dcinside_window(
            window, session=session, delay_seconds=delay_seconds
        )
    )
    directory = _window_directory(project_root, "community/provider=dcinside", window)
    raw_path = directory / "response.jsonl"
    _atomic_raw_jsonl(raw_path, result.raw_rows)
    events_path = directory / "events.jsonl"
    # Publish the complete artifact set only after raw, events and manifest all exist.
    write_jsonl(result.events, events_path, publish=False)
    manifest_path = directory / "manifest.json"
    _atomic_json(manifest_path, result.manifest.to_dict())
    finalized = _finalize_source(
        source="dcinside",
        manifest=result.manifest,
        artifact_paths=[raw_path, events_path, manifest_path],
        cursor_store=cursor_store,
    )
    finalized.update(
        {
            "events_path": str(events_path),
            "normalized": result.manifest.normalized,
            "window": window.to_dict(),
            "source_mode": mode,
        }
    )
    return finalized
