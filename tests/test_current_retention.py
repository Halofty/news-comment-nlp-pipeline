from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from core.events import stable_event_id
from storage.current_retention import (
    apply_event_tombstones,
    purge_expired_current_windows,
)


def _event(event_id: str) -> dict:
    return {
        "event_id": event_id,
        "source_type": "comment",
        "source_name": "reddit",
        "event_time": "2026-09-20T00:00:00Z",
        "collected_at": "2026-09-20T00:30:00Z",
        "language": "en",
        "title": None,
        "text": "public fixture comment",
        "url": None,
        "community": "Economics",
        "engagement": 1,
        "schema_version": 1,
        "metadata": {},
    }


def test_raw_retention_is_dry_run_by_default(tmp_path: Path) -> None:
    directory = (
        tmp_path
        / "data/raw/current/google-news/collected_date=2026-09-20/window_start=old"
    )
    directory.mkdir(parents=True)
    (directory / "events.jsonl").write_text("", encoding="utf-8")
    (directory / "manifest.json").write_text(
        json.dumps({"window_end": "2026-09-20T00:30:00Z"}), encoding="utf-8"
    )

    result = purge_expired_current_windows(
        project_root=tmp_path,
        now=datetime(2026, 9, 24, tzinfo=timezone.utc),
        retention_hours=48,
    )

    assert result["status"] == "dry_run"
    assert result["window_count"] == 1
    assert directory.is_dir()


def test_raw_retention_deletes_exact_expired_window(tmp_path: Path) -> None:
    directory = (
        tmp_path
        / "data/raw/current/community/provider=reddit/collected_date=2026-09-20/window_start=old"
    )
    directory.mkdir(parents=True)
    (directory / "events.jsonl").write_text("", encoding="utf-8")
    (directory / "manifest.json").write_text(
        json.dumps({"window_end": "2026-09-20T00:30:00Z"}), encoding="utf-8"
    )

    result = purge_expired_current_windows(
        project_root=tmp_path,
        now=datetime(2026, 9, 24, tzinfo=timezone.utc),
        retention_hours=48,
        execute=True,
    )

    assert result["status"] == "executed"
    assert not directory.exists()


def test_tombstone_dry_run_and_execution_are_auditable(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("PIPELINE_STORAGE_BACKEND", "local")
    target = stable_event_id("reddit", "remove-me")
    keep = stable_event_id("reddit", "keep-me")
    directory = tmp_path / "data/finalized/current/date=2026-09-20"
    directory.mkdir(parents=True)
    events_path = directory / "events.jsonl"
    events_path.write_text(
        json.dumps(_event(target)) + "\n" + json.dumps(_event(keep)) + "\n",
        encoding="utf-8",
    )
    (directory / "manifest.json").write_text(
        json.dumps({"stored_rows": 2}), encoding="utf-8"
    )

    dry_run = apply_event_tombstones(
        project_root=tmp_path, event_ids=[target], execute=False
    )
    executed = apply_event_tombstones(
        project_root=tmp_path, event_ids=[target], execute=True
    )

    assert dry_run["removed_rows"] == 1
    assert executed["removed_rows"] == 1
    assert target not in events_path.read_text(encoding="utf-8")
    assert keep in events_path.read_text(encoding="utf-8")
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["stored_rows"] == 1
    assert "tombstone_revision_at" in manifest
