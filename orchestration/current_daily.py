from __future__ import annotations

import hashlib
import json
import shutil
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any, Iterable, Mapping
from zoneinfo import ZoneInfo

from core.events import parse_event_time, validate_event
from storage.collection_cursor import FileCollectionCursorStore
from storage.data_lake import publish_artifact_if_enabled
from storage.jsonl import write_jsonl
from collectors.current.dcinside import DcinsideAccessDenied
from collectors.current.models import CollectionWindow
from orchestration.current_ingestion import (
    DCINSIDE_ENABLED,
    collect_dcinside_raw,
    collect_google_news_raw,
)

KST = ZoneInfo("Asia/Seoul")
CURRENT_SOURCES = ("google_news", "dcinside")
# TextEvent source_name -> current source key
SOURCE_ROW_KEYS = {"web_news": "google_news", "dcinside": "dcinside"}


def resolve_analysis_dates(
    *,
    data_interval_end: datetime | None,
    scheduled: bool,
    start_date: str | None = None,
    end_date: str | None = None,
) -> list[str]:
    """Resolve deterministic KST dates for scheduled runs and manual backfills.

    A manual trigger with an explicit start_date/end_date never needs
    data_interval_end -- Airflow 3 omits that context key entirely for
    manual runs, so it must stay optional and unchecked on this branch.
    """
    if bool(start_date) != bool(end_date):
        raise ValueError("start_date and end_date must be provided together")
    if not scheduled and start_date:
        try:
            first = date.fromisoformat(str(start_date))
            last = date.fromisoformat(str(end_date))
        except ValueError as error:
            raise ValueError("start_date and end_date must use YYYY-MM-DD") from error
        if last < first:
            raise ValueError("end_date must be on or after start_date")
        return [
            (first + timedelta(days=offset)).isoformat()
            for offset in range((last - first).days + 1)
        ]
    if data_interval_end is None or data_interval_end.tzinfo is None or data_interval_end.utcoffset() is None:
        raise ValueError("data_interval_end must include a timezone")
    return [(data_interval_end.astimezone(KST).date() - timedelta(days=1)).isoformat()]


def _day_bounds(analysis_date: date) -> tuple[datetime, datetime]:
    start = datetime.combine(analysis_date, time.min, tzinfo=KST)
    return start, start + timedelta(days=1)


def _read_json(path: Path) -> dict[str, Any]:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError(f"expected JSON object: {path}")
    return value


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _source_root(project_root: Path, source: str) -> Path:
    if source == "google_news":
        return project_root / "data/raw/current/google-news"
    if source == "dcinside":
        return project_root / "data/raw/current/community/provider=dcinside"
    raise ValueError(f"unsupported current source: {source}")


def _source_manifests(project_root: Path, source: str) -> list[Path]:
    return sorted(_source_root(project_root, source).glob("collected_date=*/window_start=*/manifest.json"))


def _manifest_overlaps_day(manifest: Mapping[str, Any], start: datetime, end: datetime) -> bool:
    window_start = datetime.fromisoformat(str(manifest["window_start"]))
    window_end = datetime.fromisoformat(str(manifest["window_end"]))
    if window_start.tzinfo is None or window_end.tzinfo is None:
        raise ValueError("manifest window must include a timezone")
    return window_start < end and window_end > start


def missing_collection_windows(
    *,
    project_root: Path,
    analysis_date: date,
    source: str,
    interval_minutes: int = 30,
) -> list[CollectionWindow]:
    if interval_minutes < 1 or 1440 % interval_minutes:
        raise ValueError("interval_minutes must divide one day exactly")
    start, end = _day_bounds(analysis_date)
    complete_ranges: list[tuple[datetime, datetime]] = []
    for path in _source_manifests(project_root, source):
        manifest = _read_json(path)
        if manifest.get("status") != "complete":
            continue
        window_start = datetime.fromisoformat(str(manifest["window_start"]))
        window_end = datetime.fromisoformat(str(manifest["window_end"]))
        complete_ranges.append((window_start, window_end))
    # Scheduled windows run :05-:35, so a :00-:30 slot is only covered by two of them
    # together: join touching ranges before checking the slots.
    merged: list[tuple[datetime, datetime]] = []
    for window_start, window_end in sorted(complete_ranges):
        if merged and window_start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], window_end))
        else:
            merged.append((window_start, window_end))

    missing: list[CollectionWindow] = []
    current = start
    step = timedelta(minutes=interval_minutes)
    while current < end:
        window_end = min(current + step, end)
        covered = any(
            known_start <= current and known_end >= window_end
            for known_start, known_end in merged
        )
        if not covered:
            missing.append(CollectionWindow(current, window_end))
        current = window_end
    return missing


def catch_up_current_day(
    *,
    project_root: Path,
    analysis_date: date,
    source_mode: str,
    interval_minutes: int = 30,
) -> dict[str, Any]:
    results: dict[str, list[dict[str, Any]]] = {source: [] for source in CURRENT_SOURCES}
    unavailable: dict[str, str] = {}
    for source in CURRENT_SOURCES:
        # Contiguous gaps are collected as one window so paging sources (DC Inside)
        # walk their list once instead of once per 30-minute slice.
        windows: list[CollectionWindow] = []
        for window in missing_collection_windows(
            project_root=project_root,
            analysis_date=analysis_date,
            source=source,
            interval_minutes=interval_minutes,
        ):
            if windows and windows[-1].end == window.start:
                windows[-1] = CollectionWindow(windows[-1].start, window.end)
            else:
                windows.append(window)
        for window in windows:
            if source == "google_news":
                result = collect_google_news_raw(
                    project_root=project_root,
                    requested_window=window,
                    source_mode=source_mode,
                )
            elif not DCINSIDE_ENABLED:
                # Only days with gaps get here: a day already fully collected keeps its posts.
                unavailable[source] = "수집 중단"
                break
            else:
                try:
                    result = collect_dcinside_raw(
                        project_root=project_root,
                        requested_window=window,
                        source_mode=source_mode,
                    )
                except DcinsideAccessDenied as error:
                    unavailable[source] = str(error)
                    break
            if result["status"] != "complete":
                raise RuntimeError(
                    f"catch-up produced incomplete {source} window: {window.to_dict()}"
                )
            results[source].append(result)
    return {
        "analysis_date": analysis_date.isoformat(),
        "source_mode": source_mode,
        "collected_windows": {
            source: len(source_results)
            for source, source_results in results.items()
        },
        "unavailable_sources": unavailable,
    }


def verify_daily_completeness(
    *, project_root: Path, analysis_date: date, sources_required: Iterable[str] = CURRENT_SOURCES
) -> dict[str, Any]:
    """Fail closed unless every required source's cursor and stored windows cover the KST day."""
    start, end = _day_bounds(analysis_date)
    cursor_store = FileCollectionCursorStore(project_root / "data/raw/current/_state")
    sources: dict[str, Any] = {}
    for source in sources_required:
        cursor = cursor_store.load(source)
        if cursor is None:
            raise RuntimeError(f"{source} cursor is missing")
        cursor_end = datetime.fromisoformat(str(cursor["window_end"]).replace("Z", "+00:00"))
        if cursor_end < end:
            raise RuntimeError(f"{source} cursor has not reached {end.isoformat()}")
        selected: list[dict[str, Any]] = []
        coverage: list[tuple[datetime, datetime]] = []
        for path in _source_manifests(project_root, source):
            manifest = _read_json(path)
            if not _manifest_overlaps_day(manifest, start, end):
                continue
            if manifest.get("status") != "complete":
                raise RuntimeError(f"incomplete {source} collection window: {path}")
            events_path = path.with_name("events.jsonl")
            if not events_path.is_file():
                raise FileNotFoundError(events_path)
            window_start = datetime.fromisoformat(str(manifest["window_start"]))
            window_end = datetime.fromisoformat(str(manifest["window_end"]))
            coverage.append((max(window_start, start), min(window_end, end)))
            selected.append(
                {
                    "manifest_path": str(path.relative_to(project_root)),
                    "events_path": str(events_path.relative_to(project_root)),
                    "events_sha256": _sha256(events_path),
                    "normalized": int(manifest.get("normalized", 0)),
                }
            )
        if not selected:
            raise RuntimeError(f"no complete {source} windows overlap {analysis_date}")
        covered_until = start
        for window_start, window_end in sorted(coverage):
            if window_start > covered_until:
                raise RuntimeError(
                    f"{source} collection gap from {covered_until.isoformat()} "
                    f"to {window_start.isoformat()}"
                )
            if window_end > covered_until:
                covered_until = window_end
        if covered_until < end:
            raise RuntimeError(
                f"{source} collection gap from {covered_until.isoformat()} "
                f"to {end.isoformat()}"
            )
        sources[source] = {"cursor": cursor, "windows": selected}
    return {
        "analysis_date": analysis_date.isoformat(),
        "day_start": start.isoformat(),
        "day_end": end.isoformat(),
        "sources": sources,
    }


def _iter_daily_events(
    *, project_root: Path, events_paths: Iterable[str], start: datetime, end: datetime
) -> Iterable[dict[str, Any]]:
    for events_path in events_paths:
        path = project_root / str(events_path)
        for line_number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if not line.strip():
                continue
            event = validate_event(json.loads(line), line_number=line_number)
            timestamp = parse_event_time(event["event_time"]).astimezone(KST)
            if start <= timestamp < end:
                yield event


def _dedup_events(
    *, project_root: Path, events_paths: Iterable[str], start: datetime, end: datetime
) -> tuple[dict[str, dict[str, Any]], dict[str, int], int]:
    unique: dict[str, dict[str, Any]] = {}
    source_rows = {source: 0 for source in CURRENT_SOURCES}
    input_rows = 0
    for event in _iter_daily_events(
        project_root=project_root, events_paths=events_paths, start=start, end=end
    ):
        input_rows += 1
        source_rows[SOURCE_ROW_KEYS[event["source_name"]]] += 1
        kept = unique.setdefault(str(event["event_id"]), event)
        # Another window may have found the same article through other keyword groups;
        # group_daily and Stock-Lab select by this tag, so keep the union.
        tags = [
            tag
            for row in (kept, event)
            for tag in str(row["metadata"].get("google_news_topic_group") or "").split(",")
            if tag
        ]
        if tags:
            merged = ",".join(dict.fromkeys(tags))
            kept["metadata"]["google_news_topic_group"] = merged
            kept["metadata"]["matched_keywords"] = merged
    return unique, source_rows, input_rows


def _provisional_dir(project_root: Path, analysis_date: date) -> Path:
    return project_root / "data/provisional/current" / f"date={analysis_date.isoformat()}"


def build_provisional_current_day(
    *, project_root: Path, analysis_date: date, now: datetime
) -> dict[str, Any]:
    """Best-effort view of a KST day still being collected.

    No completeness gate and no downstream processing: the result is never
    mixed with finalized partitions and is deleted once the day is finalized.
    """
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must include a timezone")
    start, end = _day_bounds(analysis_date)
    until = min(now, end)
    if until <= start:
        raise ValueError(f"{analysis_date} has not started yet")
    events_paths: list[str] = []
    sources: dict[str, Any] = {}
    for source in CURRENT_SOURCES:
        collected_until: datetime | None = None
        windows = 0
        for path in _source_manifests(project_root, source):
            manifest = _read_json(path)
            events_path = path.with_name("events.jsonl")
            if (
                manifest.get("status") != "complete"
                or not _manifest_overlaps_day(manifest, start, until)
                or not events_path.is_file()
            ):
                continue
            windows += 1
            events_paths.append(str(events_path.relative_to(project_root)))
            window_end = datetime.fromisoformat(str(manifest["window_end"]))
            collected_until = max(collected_until or window_end, window_end)
        sources[source] = {
            "complete_windows": windows,
            "collected_until": collected_until.isoformat() if collected_until else None,
        }
    unique, source_rows, input_rows = _dedup_events(
        project_root=project_root, events_paths=events_paths, start=start, end=until
    )
    output_dir = _provisional_dir(project_root, analysis_date)
    events_path = output_dir / "events.jsonl"
    write_jsonl(unique.values(), events_path, publish=False)
    manifest = {
        "analysis_date": analysis_date.isoformat(),
        "status": "provisional",
        "day_start": start.isoformat(),
        "built_until": until.isoformat(),
        "built_at": datetime.now(tz=KST).isoformat(),
        "sources": sources,
        "input_rows": input_rows,
        "stored_rows": len(unique),
        "source_rows": source_rows,
        "events_path": str(events_path.relative_to(project_root)),
    }
    temporary = output_dir / "manifest.json.tmp"
    temporary.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temporary.replace(output_dir / "manifest.json")
    return manifest


def finalize_current_day(
    *,
    project_root: Path,
    analysis_date: date,
    unavailable_sources: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Finalize a day. A source that refused access (catch_up_current_day reports it) is left
    out entirely, partial windows included, and named in the manifest. News is always required."""
    unavailable = dict(unavailable_sources or {})
    if set(unavailable) - {"dcinside"}:
        raise ValueError(f"these sources cannot be skipped: {sorted(unavailable)}")
    required = [source for source in CURRENT_SOURCES if source not in unavailable]
    gate = verify_daily_completeness(
        project_root=project_root, analysis_date=analysis_date, sources_required=required
    )
    start, end = _day_bounds(analysis_date)
    events_paths = [
        window["events_path"]
        for source in required
        for window in gate["sources"][source]["windows"]
    ]
    unique, source_rows, input_rows = _dedup_events(
        project_root=project_root, events_paths=events_paths, start=start, end=end
    )

    output_dir = project_root / "data/finalized/current" / f"date={analysis_date.isoformat()}"
    events_path = output_dir / "events.jsonl"
    # The finalized event file and manifest are uploaded together below.
    write_jsonl(unique.values(), events_path, publish=False)
    manifest = {
        **gate,
        "status": "finalized",
        "input_rows": input_rows,
        "stored_rows": len(unique),
        "duplicate_rows": input_rows - len(unique),
        "source_rows": source_rows,
        "unavailable_sources": unavailable,
        "events_path": str(events_path.relative_to(project_root)),
        "events_sha256": _sha256(events_path),
        "finalized_at": datetime.now(tz=KST).isoformat(),
    }
    manifest_path = output_dir / "manifest.json"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = manifest_path.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temporary.replace(manifest_path)
    publications = []
    for path in (events_path, manifest_path):
        result = publish_artifact_if_enabled(path)
        if result is not None:
            publications.append(result.to_dict())
    # The day is closed without these sources: move their cursor past it, or the first window
    # after access returns would span the whole outage and exceed the paging limit.
    cursor_store = FileCollectionCursorStore(project_root / "data/raw/current/_state")
    for source in unavailable:
        cursor = cursor_store.load(source)
        if cursor is None or datetime.fromisoformat(cursor["window_end"]) < end:
            cursor_store.advance(
                source=source, window_end=end, metadata={"skipped": unavailable[source]}
            )
            publish_artifact_if_enabled(cursor_store.path_for(source))
    # The finalized partition replaces today's provisional view of the same date.
    shutil.rmtree(_provisional_dir(project_root, analysis_date), ignore_errors=True)
    return {**manifest, "manifest_path": str(manifest_path.relative_to(project_root)), "published": publications}
