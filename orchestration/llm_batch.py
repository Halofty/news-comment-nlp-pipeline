from __future__ import annotations

import json
import os
import time
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable

import requests

from llm_analysis import OpenAIBatchClient, build_batch_file
from llm_analysis.batch import validate_batch_results
from llm_analysis.contract import PROMPT_VERSION


def prepare_config(
    *, project_root: Path, params: dict[str, Any], airflow_run_id: str
) -> dict[str, Any]:
    safe_run_id = "".join(
        character if character.isalnum() or character in "-_" else "_"
        for character in airflow_run_id
    )
    output_root = project_root / str(params["output_root"]) / safe_run_id
    input_path = project_root / str(params["input_path"])
    if not input_path.exists():
        raise FileNotFoundError(input_path)
    return {
        "input_path": str(input_path),
        "output_root": str(output_root),
        "request_path": str(output_root / "requests.jsonl"),
        "manifest_path": str(output_root / "manifest.jsonl"),
        "report_path": str(output_root / "preflight.json"),
        "state_path": str(output_root / "batch-state.json"),
        "model": str(params["model"]),
        "limit": int(params["limit"]),
        "daily_budget_usd": str(params["daily_budget_usd"]),
        "submit": bool(params["submit"]),
        "internal_batch_id": safe_run_id,
    }


def prepare_requests(config: dict[str, Any]) -> dict[str, Any]:
    result = build_batch_file(
        input_path=config["input_path"],
        request_path=config["request_path"],
        manifest_path=config["manifest_path"],
        report_path=config["report_path"],
        model=config["model"],
        limit=config["limit"],
        daily_budget_usd=Decimal(config["daily_budget_usd"]),
    )
    return result.as_dict()


def submit_or_dry_run(config: dict[str, Any], preflight: dict[str, Any]) -> dict[str, Any]:
    if preflight["budget_status"] == "blocked":
        raise RuntimeError("LLM Batch submission blocked by preflight budget alert")
    if not config["submit"]:
        return {
            "status": "dry_run",
            "request_rows": preflight["request_rows"],
            "request_path": preflight["request_path"],
        }
    client = OpenAIBatchClient()
    uploaded = client.upload(config["request_path"])
    batch = client.submit(
        uploaded["id"],
        metadata={
            "llm_batch_id": config["internal_batch_id"],
            "model": config["model"],
            "prompt_version": str(config.get("prompt_version", PROMPT_VERSION)),
        },
    )
    state_path = Path(config["state_path"])
    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.write_text(
        json.dumps(batch, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    from storage.data_lake import publish_artifact_if_enabled

    publish_artifact_if_enabled(state_path)
    return {
        "status": str(batch["status"]),
        "batch_id": str(batch["id"]),
        "request_rows": preflight["request_rows"],
        "state_path": str(state_path),
    }


def verify_submission(
    preflight: dict[str, Any], submission: dict[str, Any]
) -> dict[str, Any]:
    if int(preflight["request_rows"]) < 1:
        raise ValueError("LLM Batch contains no requests")
    if submission["status"] == "dry_run" and not Path(
        submission["request_path"]
    ).exists():
        raise FileNotFoundError(submission["request_path"])
    return {
        "prepared_rows": int(preflight["request_rows"]),
        "skipped_rows": int(preflight["skipped_rows"]),
        "budget_status": preflight["budget_status"],
        "submission_status": submission["status"],
    }


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    return [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def submit_wait_and_store(
    *,
    preflight: dict[str, Any],
    model: str,
    internal_batch_id: str,
    migrations_root: Path,
    timeout_seconds: int,
    poll_interval_seconds: int = 60,
    sleeper: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, Any]:
    """Submit one prepared request file, wait, validate it and store it in PostgreSQL.

    batch-state.json next to the request file makes this safe to retry: a batch that is
    running or completed is picked up again instead of being submitted (and paid) twice.
    Only a batch that OpenAI failed, expired or cancelled is submitted again.
    """
    from observability.pricing import batch_pricing
    from observability.openai_batch import load_sample_batch, total_cost
    from storage.data_lake import publish_artifact_if_enabled
    from storage.llm_postgres import (
        apply_llm_analysis_migrations,
        write_llm_batch_to_postgres,
    )

    manifest_path = Path(preflight["manifest_path"])
    output_root = manifest_path.parent
    state_path = output_root / "batch-state.json"
    dsn = os.environ.get("POSTGRES_DSN", "")
    # Fail before spending anything if the result could not be stored.
    apply_llm_analysis_migrations(dsn=dsn, migrations_root=migrations_root)

    dead = {"failed", "expired", "cancelled"}
    state = json.loads(state_path.read_text(encoding="utf-8")) if state_path.is_file() else {}
    if not state.get("id") or state.get("status") in dead:
        submit_or_dry_run(
            {
                "request_path": preflight["request_path"],
                "state_path": str(state_path),
                "internal_batch_id": internal_batch_id,
                "model": model,
                "prompt_version": preflight["prompt_version"],
                "submit": True,
            },
            preflight,
        )
        state = json.loads(state_path.read_text(encoding="utf-8"))

    client = OpenAIBatchClient()
    deadline = clock() + timeout_seconds
    while state["status"] not in {"completed", *dead}:
        if clock() >= deadline:
            raise TimeoutError(f"Batch {state['id']} is still {state['status']}")
        sleeper(poll_interval_seconds)
        try:
            state = client.retrieve(str(state["id"]))
        except requests.RequestException as error:
            # The batch keeps running at OpenAI, so a dropped poll is not a failure.
            print(f"batch_poll_failed error_type={type(error).__name__}")
            continue
        temporary = state_path.with_suffix(".json.tmp")
        temporary.write_text(
            json.dumps(state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        temporary.replace(state_path)
    publish_artifact_if_enabled(state_path)
    if state["status"] != "completed" or not state.get("output_file_id"):
        raise RuntimeError(f"Batch {state['id']} ended as {state['status']} without results")

    raw_path = client.download(str(state["output_file_id"]), output_root / "raw-results.jsonl")
    validated_path = output_root / "validated-results.jsonl"
    validation = validate_batch_results(
        result_path=raw_path, manifest_path=manifest_path, output_path=validated_path
    )
    if validation["validated_rows"] != validation["manifest_rows"]:
        raise RuntimeError(f"Batch result validation failed: {validation}")

    input_tokens = int((state.get("usage") or {}).get("input_tokens", 0))
    cost = total_cost(
        load_sample_batch(
            batch_path=state_path,
            manifest_path=manifest_path,
            results_path=raw_path,
            pricing=batch_pricing(model, input_tokens),
        ).generations
    )
    written = write_llm_batch_to_postgres(
        dsn=dsn,
        batch_state=state,
        manifest_rows=_read_jsonl(manifest_path),
        result_rows=_read_jsonl(validated_path),
        total_cost_usd=cost,
    )
    return {
        "submission_status": "completed",
        "openai_batch_id": str(state["id"]),
        "validated_rows": validation["validated_rows"],
        "postgres_rows": written.analysis_rows,
        "total_cost_usd": str(cost),
    }
