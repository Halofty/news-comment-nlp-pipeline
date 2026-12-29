from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Mapping

from orchestration.spark_batch import prepare_kafka_run_config

SAFE_COMPONENT = re.compile(r"[^a-zA-Z0-9_.-]+")


def _safe(value: str, fallback: str) -> str:
    cleaned = SAFE_COMPONENT.sub("-", value).strip("-._")
    return cleaned[:120] or fallback


def prepare_current_processing_payload(
    *,
    project_root: Path,
    finalization: Mapping[str, Any],
    airflow_run_id: str,
) -> dict[str, Any]:
    finalized = finalization.get("finalized", finalization)
    analysis_date = str(finalized["analysis_date"])
    input_file = str(finalized["events_path"])
    input_path = project_root / input_file
    if not input_path.is_file():
        raise FileNotFoundError(input_path)
    if finalized.get("status") != "finalized":
        raise ValueError("current partition must be finalized before processing")
    stored_rows = int(finalized["stored_rows"])
    if stored_rows < 1:
        raise ValueError("current finalized partition contains no events")
    safe_run_id = _safe(airflow_run_id, "manual-run")
    run_directory = Path("data/airflow-output/current") / f"date={analysis_date}" / safe_run_id
    return {
        "analysis_date": analysis_date,
        "input_file": input_file,
        "expected_rows": stored_rows,
        "source_rows": dict(finalized["source_rows"]),
        "unavailable_sources": dict(finalized.get("unavailable_sources") or {}),
        "source_mode": str(
            finalization.get("catch_up", {}).get("source_mode", "unknown")
        ),
        "run_directory": str(run_directory),
        "finalization_manifest": str(finalized["manifest_path"]),
    }


def prepare_current_kafka_spark_config(
    *,
    project_root: Path,
    payload: Mapping[str, Any],
    airflow_run_id: str,
    kafka_ledger: Mapping[str, Any],
    output_format: str = "parquet",
    partitions: int = 2,
    spark_master: str = "local[2]",
    kafka_bootstrap_servers: str = "kafka:29092",
    kafka_dlq_topic: str = "raw-text-dlq",
    spark_kafka_package: str = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7",
) -> dict[str, Any]:
    config = prepare_kafka_run_config(
        project_root=project_root,
        params={
            "input_file": str(payload["input_file"]),
            "run_label": f"current-{payload['analysis_date']}",
            "output_root": "data/airflow-output/current-processed",
            "output_format": output_format,
            "partitions": partitions,
            "spark_master": spark_master,
            "kafka_bootstrap_servers": kafka_bootstrap_servers,
            "kafka_dlq_topic": kafka_dlq_topic,
            "spark_kafka_package": spark_kafka_package,
        },
        airflow_run_id=airflow_run_id,
        kafka_ledger=kafka_ledger,
    )
    return {**dict(payload), "spark_config": config}


def write_current_run_summary(
    *, project_root: Path, payload: Mapping[str, Any]
) -> dict[str, Any]:
    run_directory = project_root / str(payload["run_directory"])
    run_directory.mkdir(parents=True, exist_ok=True)
    summary = {
        "analysis_date": payload["analysis_date"],
        "source_mode": payload["source_mode"],
        "source_rows": payload["source_rows"],
        "unavailable_sources": payload.get("unavailable_sources") or {},
        "expected_rows": payload["expected_rows"],
        "finalization_manifest": payload["finalization_manifest"],
        "kafka": payload.get("kafka_publication"),
        "spark": payload.get("verification"),
        "minio": payload.get("minio"),
        "llm": payload.get("llm"),
    }
    path = run_directory / "current-run-summary.json"
    temporary = path.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)
    from storage.data_lake import publish_artifact_if_enabled

    publish_artifact_if_enabled(path)
    return {**summary, "summary_path": str(path.relative_to(project_root))}
