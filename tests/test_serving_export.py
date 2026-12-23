from __future__ import annotations

import json

from serving import export


def _row(day: str, model: str, positive: float) -> dict:
    return {
        "analysis_date": day,
        "summary": "요약이다",
        "topics": ["성장률", "물가"],
        "keywords": ["금리"],
        "sentiment_distribution": {"positive": positive, "neutral": 0.5, "negative": 0.2},
        "positive_tones": [{"tone": "hope"}],
        "negative_tones": [],
        "model": model,
        "polarization_score": 0.6,
    }


def test_export_writes_one_line_per_day_with_derived_fields_only(tmp_path, monkeypatch) -> None:
    rows = [
        _row("2026-12-23", "gpt-6-luna", 0.3),
        _row("2026-12-22", "gpt-6-luna", 0.4),
        _row("2026-12-22", "gpt-5.6-luna", 0.1),  # an older analysis of the same day
    ]
    monkeypatch.setattr(export, "load_current_analyses", lambda **_: rows)
    output = tmp_path / "workspace/news_daily.jsonl"

    assert export.export_news_daily(dsn="postgresql://test", output=output) == 2

    lines = [json.loads(line) for line in output.read_text().splitlines()]
    assert [line["date"] for line in lines] == ["2026-12-22", "2026-12-23"]
    assert lines[0] == {
        "date": "2026-12-22",
        "positive": 0.4,
        "neutral": 0.5,
        "negative": 0.2,
        "polarization": 0.6,
        "topics": "성장률; 물가",
        "keywords": "금리",
        "summary": "요약이다",
        "model": "gpt-6-luna",
    }
    assert [path.name for path in output.parent.iterdir()] == ["news_daily.jsonl"]
