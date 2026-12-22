"""Build Laya fine-tuning data: live-event pool -> Luna teacher labels -> train/gold files.

    python -m jobs.laya_dataset pool
    python -m jobs.laya_dataset teacher-prepare --limit-per-source 1500
    python -m jobs.laya_dataset teacher-submit
    python -m jobs.laya_dataset teacher-collect      # repeat until the batch completes
    streamlit run serving/laya_labeling.py           # human gold labels
    python -m jobs.laya_dataset export
"""
from __future__ import annotations

import argparse
import json
import random
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterable, Iterator

from jsonschema import Draft202012Validator
from jsonschema.exceptions import ValidationError

from classification.laya_tasks import (
    TASK_VERSION,
    TEACHER_SCHEMA,
    is_gold,
    state_text,
    teacher_request,
    training_row,
    validate_labels,
)
from llm_analysis.batch import (
    BATCH_INPUT_PRICE_PER_MILLION,
    BATCH_OUTPUT_PRICE_PER_MILLION,
    DEFAULT_MODEL,
    OpenAIBatchClient,
    _response_output_text,
)

ROOT = Path("data/laya")
POOL = ROOT / "pool.jsonl"
REQUESTS = ROOT / "teacher_requests.jsonl"
BATCH_STATE = ROOT / "teacher_batch.json"
TEACHER_RAW = ROOT / "teacher_results.jsonl"
TEACHER_LABELS = ROOT / "teacher_labels.jsonl"
GOLD_LABELS = ROOT / "gold_labels.jsonl"
TRAIN = ROOT / "train.jsonl"
GOLD_EVAL = ROOT / "gold_eval.jsonl"


def read_jsonl(path: Path) -> Iterator[dict[str, Any]]:
    if not path.exists():
        return
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            if line.strip():
                yield json.loads(line)


def write_jsonl(path: Path, rows: Iterable[dict[str, Any]]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    count = 0
    with temporary.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False) + "\n")
            count += 1
    temporary.replace(path)
    return count


def build_pool(raw_root: Path = Path("data/raw/current")) -> dict[str, int]:
    """Every live (non-fixture) current event once, with its stable gold/train split."""
    pool: dict[str, dict[str, Any]] = {}
    for events_path in sorted(raw_root.glob("**/events.jsonl")):
        for event in read_jsonl(events_path):
            # Korean live data only: skips fixtures and the archived English/Reddit runs.
            if (
                (event.get("metadata") or {}).get("fixture")
                or event.get("language") != "ko"
                or event["event_id"] in pool
            ):
                continue
            state = state_text(event)
            if not state:
                continue
            pool[event["event_id"]] = {
                "event_id": event["event_id"],
                "source_name": event["source_name"],
                "community": event.get("community"),
                "event_time": event["event_time"],
                "state": state,
                "split": "gold" if is_gold(event["event_id"]) else "train",
            }
    write_jsonl(POOL, pool.values())
    counts: dict[str, int] = {}
    for row in pool.values():
        key = f"{row['source_name']}/{row['split']}"
        counts[key] = counts.get(key, 0) + 1
    return counts


def prepare_teacher(*, limit_per_source: int, model: str, seed: int = 0) -> dict[str, Any]:
    """Train items (sampled per source) plus every gold item.

    Gold items are labelled by Luna too, only to measure teacher accuracy against
    the human labels; their Luna labels never enter the training file.
    """
    rows = list(read_jsonl(POOL))
    if not rows:
        raise ValueError(f"{POOL} is empty; run `pool` first")
    rng = random.Random(seed)
    selected = [row for row in rows if row["split"] == "gold"]
    for source in sorted({row["source_name"] for row in rows}):
        train = [row for row in rows if row["split"] == "train" and row["source_name"] == source]
        rng.shuffle(train)
        selected.extend(train[:limit_per_source])
    requests = [
        teacher_request(custom_id=row["event_id"], state=row["state"], model=model)
        for row in selected
    ]
    write_jsonl(REQUESTS, requests)
    input_tokens = sum(len(json.dumps(r["body"], ensure_ascii=False).encode()) // 3 for r in requests)
    output_tokens = len(requests) * requests[0]["body"]["max_output_tokens"] if requests else 0
    cost = (
        Decimal(input_tokens) * BATCH_INPUT_PRICE_PER_MILLION
        + Decimal(output_tokens) * BATCH_OUTPUT_PRICE_PER_MILLION
    ) / Decimal(1_000_000)
    by_split: dict[str, int] = {}
    for row in selected:
        key = f"{row['source_name']}/{row['split']}"
        by_split[key] = by_split.get(key, 0) + 1
    return {
        "requests": len(requests),
        "by_source_split": by_split,
        "estimated_input_tokens": input_tokens,
        "estimated_max_cost_usd": str(cost.quantize(Decimal("0.01"))),
        "request_path": str(REQUESTS),
    }


def submit_teacher(client: OpenAIBatchClient | None = None) -> dict[str, Any]:
    client = client or OpenAIBatchClient()
    uploaded = client.upload(REQUESTS)
    batch = client.submit(uploaded["id"], metadata={"purpose": TASK_VERSION})
    BATCH_STATE.write_text(json.dumps(batch, indent=2) + "\n", encoding="utf-8")
    return {"batch_id": batch["id"], "status": batch.get("status")}


def parse_teacher_results(path: Path) -> tuple[list[dict[str, Any]], int]:
    validator = Draft202012Validator(TEACHER_SCHEMA)
    labels: list[dict[str, Any]] = []
    failed = 0
    for row in read_jsonl(path):
        response = row.get("response") or {}
        try:
            if int(response.get("status_code", 0)) >= 400:
                raise ValueError("request failed")
            value = json.loads(_response_output_text(response["body"]))
            validator.validate(value)
            labels.append({"event_id": row["custom_id"], **validate_labels(value)})
        except (KeyError, ValueError, TypeError, ValidationError):
            failed += 1
    return labels, failed


def collect_teacher(client: OpenAIBatchClient | None = None) -> dict[str, Any]:
    client = client or OpenAIBatchClient()
    state = json.loads(BATCH_STATE.read_text(encoding="utf-8"))
    batch = client.retrieve(state["id"])
    BATCH_STATE.write_text(json.dumps(batch, indent=2) + "\n", encoding="utf-8")
    if batch.get("status") != "completed":
        return {"batch_id": batch["id"], "status": batch.get("status"),
                "request_counts": batch.get("request_counts")}
    client.download(batch["output_file_id"], TEACHER_RAW)
    labels, failed = parse_teacher_results(TEACHER_RAW)
    write_jsonl(TEACHER_LABELS, labels)
    return {"batch_id": batch["id"], "status": "completed", "labels": len(labels), "failed": failed}


def export_training_files() -> dict[str, int]:
    """train.jsonl from teacher labels (train split only), gold_eval.jsonl from human labels."""
    pool = {row["event_id"]: row for row in read_jsonl(POOL)}
    teacher = {row["event_id"]: row for row in read_jsonl(TEACHER_LABELS)}
    train = [
        training_row(pool[event_id]["state"], labels)
        for event_id, labels in teacher.items()
        if event_id in pool and pool[event_id]["split"] == "train"
    ]
    gold = [
        training_row(pool[row["event_id"]]["state"], row)
        for row in read_jsonl(GOLD_LABELS)
        if row["event_id"] in pool and pool[row["event_id"]]["split"] == "gold"
    ]
    return {"train_rows": write_jsonl(TRAIN, train), "gold_rows": write_jsonl(GOLD_EVAL, gold)}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("pool")
    prepare = commands.add_parser("teacher-prepare")
    prepare.add_argument("--limit-per-source", type=int, default=1500)
    prepare.add_argument("--model", default=DEFAULT_MODEL)
    commands.add_parser("teacher-submit")
    commands.add_parser("teacher-collect")
    commands.add_parser("export")
    args = parser.parse_args(argv)
    if args.command == "pool":
        result: Any = build_pool()
    elif args.command == "teacher-prepare":
        result = prepare_teacher(limit_per_source=args.limit_per_source, model=args.model)
    elif args.command == "teacher-submit":
        result = submit_teacher()
    elif args.command == "teacher-collect":
        result = collect_teacher()
    else:
        result = export_training_files()
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
