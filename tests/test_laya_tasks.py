from __future__ import annotations

import json

import pytest

from classification.laya_tasks import (
    LABELS,
    QUESTIONS,
    TEACHER_SCHEMA,
    is_gold,
    state_text,
    teacher_request,
    training_row,
)
from jobs import laya_dataset
from llm_analysis.contract import NEGATIVE_TONES, POSITIVE_TONES


def test_tone_labels_match_v3_contract() -> None:
    assert set(LABELS["tone"]) == {*POSITIVE_TONES, *NEGATIVE_TONES, "none"}
    # Laya documents choice questions as reliable up to ~20 options.
    assert all(len(labels) <= 20 for labels in LABELS.values())


def test_state_text_does_not_repeat_dc_title() -> None:
    event = {"title": "금리 동결", "text": "금리 동결\n한은이 동결했다"}
    assert state_text(event) == "금리 동결\n한은이 동결했다"
    assert state_text({"title": "뉴스 제목", "text": "뉴스 제목"}) == "뉴스 제목"


def test_gold_split_is_stable_and_roughly_ten_percent() -> None:
    ids = [f"{i:064x}" for i in range(5000)]
    share = sum(map(is_gold, ids)) / len(ids)
    assert 0.07 < share < 0.13
    assert [is_gold(i) for i in ids[:50]] == [is_gold(i) for i in ids[:50]]


def test_training_row_rejects_unknown_label() -> None:
    good = {"topic": "economy", "sentiment": "negative", "tone": "anxiety", "hate": "not_hateful"}
    row = training_row("본문", good)
    assert row["expected"] == good and row["questions"] is QUESTIONS
    with pytest.raises(ValueError, match="tone"):
        training_row("본문", {**good, "tone": "joy"})


def test_teacher_results_parse_and_split_into_train_and_gold(tmp_path, monkeypatch) -> None:
    for name in ("POOL", "TEACHER_LABELS", "GOLD_LABELS", "TRAIN", "GOLD_EVAL"):
        monkeypatch.setattr(laya_dataset, name, tmp_path / f"{name}.jsonl")
    request = teacher_request(custom_id="x", state="본문", model="m")
    assert request["body"]["text"]["format"]["schema"] is TEACHER_SCHEMA

    labels = {"topic": "economy", "sentiment": "neutral", "tone": "none", "hate": "not_hateful"}
    results = tmp_path / "results.jsonl"
    results.write_text(
        "\n".join(
            json.dumps(row)
            for row in [
                {"custom_id": "train-id", "response": {"status_code": 200,
                 "body": {"output_text": json.dumps(labels)}}},
                {"custom_id": "gold-id", "response": {"status_code": 200,
                 "body": {"output_text": json.dumps(labels)}}},
                {"custom_id": "bad", "response": {"status_code": 200,
                 "body": {"output_text": json.dumps({**labels, "hate": "maybe"})}}},
            ]
        ),
        encoding="utf-8",
    )
    parsed, failed = laya_dataset.parse_teacher_results(results)
    assert failed == 1 and len(parsed) == 2

    laya_dataset.write_jsonl(laya_dataset.POOL, [
        {"event_id": "train-id", "state": "학습 글", "split": "train"},
        {"event_id": "gold-id", "state": "검증 글", "split": "gold"},
    ])
    laya_dataset.write_jsonl(laya_dataset.TEACHER_LABELS, parsed)
    laya_dataset.write_jsonl(laya_dataset.GOLD_LABELS, [{"event_id": "gold-id", **labels}])
    assert laya_dataset.export_training_files() == {"train_rows": 1, "gold_rows": 1}
    # Teacher labels of gold items never leak into training.
    train_states = [row["state"] for row in laya_dataset.read_jsonl(laya_dataset.TRAIN)]
    assert train_states == ["학습 글"]
