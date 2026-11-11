from __future__ import annotations

import json
import os
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

from core.events import validate_event
from storage.data_lake import publish_artifact_if_enabled, route_artifact
from storage.jsonl import write_jsonl
from storage.object_store import ObjectStoreConfig


def find_expired_current_windows(
    *, project_root: Path, now: datetime, retention_hours: int
) -> list[Path]:
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must include a timezone")
    if retention_hours < 1:
        raise ValueError("retention_hours must be positive")
    cutoff = now.astimezone(timezone.utc) - timedelta(hours=retention_hours)
    root = project_root / "data/raw/current"
    expired: list[Path] = []
    for manifest_path in sorted(root.glob("**/window_start=*/manifest.json")):
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        end = datetime.fromisoformat(str(manifest["window_end"]).replace("Z", "+00:00"))
        if end.astimezone(timezone.utc) < cutoff:
            expired.append(manifest_path.parent)
    return expired


def purge_expired_current_windows(
    *,
    project_root: Path,
    now: datetime,
    retention_hours: int | None = None,
    execute: bool = False,
    object_client: Any | None = None,
) -> dict[str, Any]:
    hours = retention_hours or int(os.getenv("CURRENT_RAW_RETENTION_HOURS", "48"))
    windows = find_expired_current_windows(
        project_root=project_root, now=now, retention_hours=hours
    )
    objects: list[dict[str, str]] = []
    data_root = project_root / "data"
    for directory in windows:
        for path in sorted(item for item in directory.rglob("*") if item.is_file()):
            artifact = route_artifact(path, data_root=data_root)
            objects.append({"bucket": artifact.bucket, "key": artifact.key})
    if execute:
        client = object_client
        if client is None and os.getenv("PIPELINE_STORAGE_BACKEND", "local").casefold() == "minio":
            client = ObjectStoreConfig.from_env().create_client()
        if client is not None:
            for item in objects:
                client.delete_object(Bucket=item["bucket"], Key=item["key"])
        for directory in windows:
            shutil.rmtree(directory)
    return {
        "status": "executed" if execute else "dry_run",
        "retention_hours": hours,
        "window_count": len(windows),
        "object_count": len(objects),
        "windows": [str(path.relative_to(project_root)) for path in windows],
        "objects": objects,
    }


def apply_event_tombstones(
    *,
    project_root: Path,
    event_ids: Iterable[str],
    execute: bool = False,
) -> dict[str, Any]:
    targets = {str(value).strip() for value in event_ids if str(value).strip()}
    if not targets:
        raise ValueError("event_ids must not be empty")
    scanned_rows = removed_rows = changed_files = 0
    changes: list[tuple[Path, list[dict[str, Any]]]] = []
    for path in sorted((project_root / "data/finalized/current").glob("date=*/events.jsonl")):
        kept: list[dict[str, Any]] = []
        removed_here = 0
        for line_number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if not line.strip():
                continue
            event = validate_event(json.loads(line), line_number=line_number)
            scanned_rows += 1
            if str(event["event_id"]) in targets:
                removed_rows += 1
                removed_here += 1
            else:
                kept.append(event)
        if removed_here:
            changed_files += 1
            changes.append((path, kept))
    if execute:
        for path, kept in changes:
            write_jsonl(kept, path, publish=False)
            publish_artifact_if_enabled(path)
            manifest_path = path.with_name("manifest.json")
            if manifest_path.is_file():
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                manifest["stored_rows"] = len(kept)
                manifest["tombstone_revision_at"] = datetime.now(timezone.utc).isoformat()
                temporary = manifest_path.with_suffix(".json.tmp")
                temporary.write_text(
                    json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
                    encoding="utf-8",
                )
                temporary.replace(manifest_path)
                publish_artifact_if_enabled(manifest_path)
    return {
        "status": "executed" if execute else "dry_run",
        "requested_event_ids": len(targets),
        "scanned_rows": scanned_rows,
        "removed_rows": removed_rows,
        "changed_files": changed_files,
    }
