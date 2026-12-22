from __future__ import annotations

import json
from pathlib import Path

import pytest

from orchestration.llm_batch import (
    prepare_config,
    prepare_requests,
    submit_or_dry_run,
    verify_submission,
)


def test_llm_airflow_helpers_complete_dry_run(tmp_path: Path) -> None:
    sample = tmp_path / "sample.jsonl"
    sample.write_text(
        json.dumps(
            {
                "event_id": "event-1",
                "source_name": "reddit",
                "text": "A synthetic comment.",
            }
        )
        + "\n"
    )
    config = prepare_config(
        project_root=tmp_path,
        params={
            "input_path": "sample.jsonl",
            "output_root": "output",
            "model": "gpt-5.6-luna",
            "limit": 10,
            "daily_budget_usd": "1.00",
            "submit": False,
        },
        airflow_run_id="manual__2026-09-02T00:00:00+00:00",
    )
    preflight = prepare_requests(config)
    submission = submit_or_dry_run(config, preflight)
    result = verify_submission(preflight, submission)
    assert result["prepared_rows"] == 1
    assert result["submission_status"] == "dry_run"


def test_llm_airflow_budget_block_prevents_submission(tmp_path: Path) -> None:
    sample = tmp_path / "sample.jsonl"
    sample.write_text(
        json.dumps({"event_id": "event-1", "source_name": "reddit", "text": "x"})
        + "\n"
    )
    config = prepare_config(
        project_root=tmp_path,
        params={
            "input_path": "sample.jsonl",
            "output_root": "output",
            "model": "gpt-5.6-luna",
            "limit": 1,
            "daily_budget_usd": "0.000001",
            "submit": False,
        },
        airflow_run_id="blocked",
    )
    preflight = prepare_requests(config)
    with pytest.raises(RuntimeError, match="budget"):
        submit_or_dry_run(config, preflight)


def _store_setup(tmp_path: Path, monkeypatch, statuses: list[object]):
    """Fake OpenAI and PostgreSQL around submit_wait_and_store."""
    import observability.openai_batch as usage
    import orchestration.llm_batch as module
    import storage.llm_postgres as postgres

    calls = {"submitted": 0, "stored": []}

    class Client:
        def upload(self, path):
            return {"id": "file-1"}

        def submit(self, file_id, *, metadata):
            calls["submitted"] += 1
            return {"id": f"batch-{calls['submitted']}", "status": "validating"}

        def retrieve(self, batch_id):
            status = statuses.pop(0)
            if isinstance(status, Exception):
                raise status
            return {"id": batch_id, "status": status, "output_file_id": "out"}

        def download(self, file_id, output):
            Path(output).write_text("{}\n")
            return Path(output)

    def validate(*, result_path, manifest_path, output_path):
        Path(output_path).write_text('{"custom_id": "c"}\n')
        return {"manifest_rows": 1, "validated_rows": 1}

    def store(**kwargs):
        calls["stored"].append(kwargs["batch_state"]["id"])
        return postgres.LLMPostgresWriteResult("b", 1, 1, 0)

    monkeypatch.setenv("POSTGRES_DSN", "postgresql://test")
    monkeypatch.setattr(module, "OpenAIBatchClient", Client)
    monkeypatch.setattr(module, "validate_batch_results", validate)
    monkeypatch.setattr(postgres, "apply_llm_analysis_migrations", lambda **_: None)
    monkeypatch.setattr(postgres, "write_llm_batch_to_postgres", store)
    monkeypatch.setattr(
        usage, "load_sample_batch", lambda **_: type("S", (), {"generations": []})()
    )
    monkeypatch.setattr(usage, "total_cost", lambda _: "0.006")
    (tmp_path / "manifest.jsonl").write_text('{"custom_id": "c"}\n')

    def run(**overrides):
        return module.submit_wait_and_store(
            preflight={
                "budget_status": "ok",
                "request_rows": 1,
                "request_path": str(tmp_path / "requests.jsonl"),
                "manifest_path": str(tmp_path / "manifest.jsonl"),
                "prompt_version": "p",
                **overrides,
            },
            model="gpt-5.6-luna",
            internal_batch_id="run:day",
            migrations_root=tmp_path,
            timeout_seconds=100,
            sleeper=lambda _: None,
            clock=lambda: 0.0,
        )

    return run, calls


def test_store_survives_dropped_poll_and_never_pays_twice(tmp_path, monkeypatch) -> None:
    import requests

    run, calls = _store_setup(
        tmp_path, monkeypatch, [requests.ConnectionError(), "in_progress", "completed"]
    )
    assert run()["postgres_rows"] == 1
    assert run()["submission_status"] == "completed"  # Airflow retry of a done batch
    assert calls == {"submitted": 1, "stored": ["batch-1", "batch-1"]}


def test_store_resubmits_only_a_dead_batch(tmp_path, monkeypatch) -> None:
    run, calls = _store_setup(tmp_path, monkeypatch, ["expired", "completed"])
    with pytest.raises(RuntimeError, match="expired"):
        run()
    assert calls["stored"] == []
    run()
    assert calls == {"submitted": 2, "stored": ["batch-2"]}


def test_store_blocks_over_budget_before_submission(tmp_path, monkeypatch) -> None:
    run, calls = _store_setup(tmp_path, monkeypatch, [])
    with pytest.raises(RuntimeError, match="budget"):
        run(budget_status="blocked")
    assert calls["submitted"] == 0
