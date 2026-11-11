from __future__ import annotations

import json
from pathlib import Path

import pytest

from orchestration.current_processing import (
    prepare_current_kafka_spark_config,
    prepare_current_processing_payload,
    write_current_run_summary,
)


def _finalization(root: Path) -> dict:
    path = root / "data/finalized/current/date=2026-09-23/events.jsonl"
    path.parent.mkdir(parents=True)
    path.write_text("{}\n", encoding="utf-8")
    return {
        "catch_up": {"source_mode": "fixture"},
        "finalized": {
            "analysis_date": "2026-09-23",
            "status": "finalized",
            "stored_rows": 5,
            "source_rows": {"google_news": 1, "reddit": 4},
            "events_path": str(path.relative_to(root)),
            "manifest_path": "data/finalized/current/date=2026-09-23/manifest.json",
        },
    }


def test_prepare_current_payload_uses_finalized_input(tmp_path: Path) -> None:
    payload = prepare_current_processing_payload(
        project_root=tmp_path,
        finalization=_finalization(tmp_path),
        airflow_run_id="manual__2026-09-24T00:10:00+09:00",
    )

    assert payload["analysis_date"] == "2026-09-23"
    assert payload["source_mode"] == "fixture"
    assert payload["expected_rows"] == 5
    assert payload["run_directory"].startswith(
        "data/airflow-output/current/date=2026-09-23/"
    )


def test_prepare_current_payload_rejects_unfinalized_partition(tmp_path: Path) -> None:
    value = _finalization(tmp_path)
    value["finalized"]["status"] = "partial"
    with pytest.raises(ValueError, match="finalized"):
        prepare_current_processing_payload(
            project_root=tmp_path,
            finalization=value,
            airflow_run_id="test",
        )


def test_current_kafka_spark_config_keeps_bounded_ledger(tmp_path: Path) -> None:
    payload = prepare_current_processing_payload(
        project_root=tmp_path,
        finalization=_finalization(tmp_path),
        airflow_run_id="test",
    )
    ledger = {
        "topic": "raw-text",
        "pipeline_run_id": "test",
        "analysis_date": "2026-09-23",
        "starting_offsets": {"raw-text": {"0": 0}},
        "ending_offsets": {"raw-text": {"0": 5}},
        "published_rows": 5,
        "offset_span_rows": 5,
        "ledger_path": "data/airflow-output/current/ledger.json",
    }

    result = prepare_current_kafka_spark_config(
        project_root=tmp_path,
        payload=payload,
        airflow_run_id="test",
        kafka_ledger=ledger,
    )

    assert result["spark_config"]["kafka"]["expected_published_rows"] == 5
    assert result["spark_config"]["kafka"]["analysis_date"] == "2026-09-23"


def test_write_current_summary_is_atomic(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("PIPELINE_STORAGE_BACKEND", "local")
    payload = prepare_current_processing_payload(
        project_root=tmp_path,
        finalization=_finalization(tmp_path),
        airflow_run_id="test",
    )
    payload["llm"] = {"submission_status": "dry_run"}

    result = write_current_run_summary(project_root=tmp_path, payload=payload)

    stored = json.loads((tmp_path / result["summary_path"]).read_text(encoding="utf-8"))
    assert stored["source_mode"] == "fixture"
    assert stored["llm"]["submission_status"] == "dry_run"
