"""Per-post decisions made by a fine-tuned Laya model.

Single source of truth for the label sets: the Laya questions, the Luna
labelling schema (teacher) and the human gold labels all use these keys.
Tone keys match llm_analysis.contract POSITIVE_TONES / NEGATIVE_TONES.
"""
from __future__ import annotations

import hashlib
from typing import Any, Mapping

TASK_VERSION = "laya-ko-v1"

TOPIC = {
    "economy": "경제: 금리, 물가, 주식, 부동산, 일자리, 기업, 소비, 무역",
    "society": "사회·정치: 정책, 정치, 사회 갈등, 사건, 제도",
    "other": "경제·사회와 무관: 잡담, 연애, 유머, 개인 신변",
}
SENTIMENT = {
    "positive": "긍정: 낙관, 지지, 기대, 만족",
    "neutral": "중립: 사실 전달, 질문, 감정 없음",
    "negative": "부정: 비판, 불안, 분노, 실망, 비꼼",
}
TONE = {
    "optimism": "낙관",
    "hope": "희망",
    "satisfaction": "만족",
    "trust": "신뢰",
    "enthusiasm": "열광·기대감",
    "gratitude": "감사",
    "relief": "안도",
    "anger": "분노",
    "anxiety": "불안·걱정",
    "frustration": "답답함·좌절",
    "distrust": "불신",
    "sadness": "슬픔",
    "cynicism": "냉소·비꼼",
    "disappointment": "실망",
    "none": "뚜렷한 정서 없음",
}
HATE = {
    "hateful": "특정 지역·성별·세대·집단을 비하하거나 혐오하는 표현이 있음",
    "not_hateful": "집단 비하·혐오 표현이 없음",
}

QUESTIONS: dict[str, dict[str, Any]] = {
    "topic": {"type": "choice", "instructions": "이 글의 주제는 무엇인가?", "criteria": TOPIC},
    "sentiment": {"type": "choice", "instructions": "이 글의 전반적인 감정은?", "criteria": SENTIMENT},
    "tone": {"type": "choice", "instructions": "이 글에서 가장 두드러진 정서는?", "criteria": TONE},
    "hate": {"type": "choice", "instructions": "이 글에 집단 비하·혐오 표현이 있는가?", "criteria": HATE},
}
LABELS = {question_id: tuple(question["criteria"]) for question_id, question in QUESTIONS.items()}

MAX_STATE_CHARS = 1500
GOLD_PERCENT = 10  # stable hash split: ~10% of the pool is reserved for human gold labels


def state_text(event: Mapping[str, Any]) -> str:
    """The text Laya (and the Luna teacher) sees for one TextEvent."""
    title = str(event.get("title") or "").strip()
    text = str(event.get("text") or "").strip()
    if text.startswith(title):  # DC events store title + body in text
        text = text[len(title):].strip()
    body = f"{title}\n{text}".strip() if text and text != title else title or text
    return body[:MAX_STATE_CHARS]


def is_gold(event_id: str) -> bool:
    """Deterministic split, stable as the pool grows: gold items never train."""
    return int(hashlib.sha256(event_id.encode("utf-8")).hexdigest()[:8], 16) % 100 < GOLD_PERCENT


def validate_labels(labels: Mapping[str, Any]) -> dict[str, str]:
    missing = set(LABELS) - set(labels)
    if missing:
        raise ValueError(f"missing labels: {sorted(missing)}")
    result = {}
    for question_id, allowed in LABELS.items():
        value = str(labels[question_id])
        if value not in allowed:
            raise ValueError(f"{question_id}={value!r} is not one of {allowed}")
        result[question_id] = value
    return result


def training_row(state: str, labels: Mapping[str, Any]) -> dict[str, Any]:
    """One `{state, questions, expected}` row for laya.train.finetune."""
    return {"state": state, "questions": QUESTIONS, "expected": validate_labels(labels)}


def _describe(options: Mapping[str, str]) -> str:
    return "\n".join(f"  - {key}: {description}" for key, description in options.items())


TEACHER_INSTRUCTIONS = f"""You label one Korean online text (a news headline or a DC Inside community post).
Return one label per field, judged from the text itself, not from the platform's reputation.

topic:
{_describe(TOPIC)}
sentiment (the writer's overall attitude):
{_describe(SENTIMENT)}
tone (the single most prominent emotional tone; use none if no clear tone):
{_describe(TONE)}
hate:
{_describe(HATE)}

Slang, sarcasm and profanity are common; read them for their real meaning.
News headlines are usually neutral unless the wording itself is evaluative."""

TEACHER_SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "required": list(LABELS),
    "properties": {
        question_id: {"type": "string", "enum": list(allowed)}
        for question_id, allowed in LABELS.items()
    },
}


def teacher_request(*, custom_id: str, state: str, model: str) -> dict[str, Any]:
    """One OpenAI Batch /v1/responses request asking Luna for the four labels."""
    return {
        "custom_id": custom_id,
        "method": "POST",
        "url": "/v1/responses",
        "body": {
            "model": model,
            "reasoning": {"effort": "low"},
            "max_output_tokens": 400,
            "instructions": TEACHER_INSTRUCTIONS,
            "input": state,
            "text": {
                "verbosity": "low",
                "format": {
                    "type": "json_schema",
                    "name": "laya_teacher_labels",
                    "strict": True,
                    "schema": TEACHER_SCHEMA,
                },
            },
        },
    }
