"""Fine-tune laya-multilingual on data/laya/train.jsonl and score it on human gold labels.

Needs the separate Laya environment (requirements-laya.txt, Python >= 3.10):

    python -m jobs.laya_train train --epochs 4
    python -m jobs.laya_train eval --model data/laya/models/<run>
"""
from __future__ import annotations

import argparse
import json
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping

from classification.laya_tasks import LABELS, QUESTIONS, TASK_VERSION
from jobs.laya_dataset import GOLD_EVAL, POOL, ROOT, TEACHER_LABELS, TRAIN, read_jsonl

BASE_MODEL = "convaiinnovations/laya-multilingual"


def macro_f1(pairs: list[tuple[str, str]], labels: tuple[str, ...]) -> float:
    scores = []
    for label in labels:
        tp = sum(gold == label and pred == label for gold, pred in pairs)
        fp = sum(gold != label and pred == label for gold, pred in pairs)
        fn = sum(gold == label and pred != label for gold, pred in pairs)
        if tp + fp + fn:
            scores.append(2 * tp / (2 * tp + fp + fn))
    return round(sum(scores) / len(scores), 4) if scores else 0.0


def score(predictions: list[Mapping[str, str]], gold: list[Mapping[str, str]]) -> dict[str, Any]:
    report = {}
    for question_id, labels in LABELS.items():
        pairs = [(g[question_id], p[question_id]) for g, p in zip(gold, predictions)]
        report[question_id] = {
            "accuracy": round(sum(a == b for a, b in pairs) / len(pairs), 4) if pairs else 0.0,
            "macro_f1": macro_f1(pairs, labels),
            "predicted": dict(Counter(p for _, p in pairs)),
        }
    return report


def _laya_predictions(model: str, states: list[str]) -> list[dict[str, str]]:
    import laya

    agent = laya.load(model)
    results = []
    for state in states:
        answers = agent.predict(state, QUESTIONS)["answers"]
        results.append({question_id: answers[question_id]["choice"] for question_id in QUESTIONS})
    return results


def evaluate(models: list[str]) -> dict[str, Any]:
    rows = list(read_jsonl(GOLD_EVAL))
    if not rows:
        raise ValueError(f"{GOLD_EVAL} is empty; label gold items and run `laya_dataset export`")
    states = [row["state"] for row in rows]
    gold = [row["expected"] for row in rows]
    report: dict[str, Any] = {"task_version": TASK_VERSION, "gold_rows": len(rows), "models": {}}
    for model in models:
        report["models"][model] = score(_laya_predictions(model, states), gold)
    # Teacher ceiling: Luna labels on the same gold items (never used for training).
    pool_state = {row["event_id"]: row["state"] for row in read_jsonl(POOL)}
    teacher = {pool_state.get(row["event_id"]): row for row in read_jsonl(TEACHER_LABELS)}
    covered = [(teacher[s], g) for s, g in zip(states, gold) if s in teacher]
    if covered:
        report["models"]["luna_teacher"] = score([t for t, _ in covered], [g for _, g in covered])
        report["teacher_covered_rows"] = len(covered)
    target = ROOT / "eval_report.json"
    target.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return report


def train(*, epochs: int, freeze_encoder: bool) -> dict[str, Any]:
    from huggingface_hub import snapshot_download
    from laya.train import TrainConfig, finetune

    base_dir = snapshot_download(BASE_MODEL)
    run = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    output = ROOT / "models" / f"{TASK_VERSION}-{run}"
    config = TrainConfig(
        epochs=epochs,
        freeze_encoder=freeze_encoder,
        # Options are shuffled so the model cannot learn label position.
        shuffle_options=("choice",),
        eval_data=str(GOLD_EVAL) if GOLD_EVAL.exists() else None,
    )
    summary = finetune(str(TRAIN), base_dir, str(output), config, device="cpu")
    (output / "pipeline_summary.json").write_text(
        json.dumps({"task_version": TASK_VERSION, "base_model": BASE_MODEL,
                    "freeze_encoder": freeze_encoder, "epochs": epochs, "finetune": summary},
                   ensure_ascii=False, indent=2, default=str) + "\n",
        encoding="utf-8",
    )
    return {"model_dir": str(output), "summary": summary}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    train_parser = commands.add_parser("train")
    train_parser.add_argument("--epochs", type=int, default=4)
    train_parser.add_argument("--full", action="store_true", help="also train the encoder (GPU)")
    eval_parser = commands.add_parser("eval")
    eval_parser.add_argument("--model", action="append", default=[],
                             help="fine-tuned model dir; the base model is always scored")
    args = parser.parse_args(argv)
    if args.command == "train":
        result = train(epochs=args.epochs, freeze_encoder=not args.full)
    else:
        result = evaluate([BASE_MODEL, *args.model])
    print(json.dumps(result, ensure_ascii=False, indent=2, default=str))


if __name__ == "__main__":
    main()
