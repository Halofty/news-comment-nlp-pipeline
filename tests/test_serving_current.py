from __future__ import annotations

import pytest

AppTest = pytest.importorskip("streamlit.testing.v1").AppTest


def _app() -> None:
    from serving.dashboard import _render_current_analyses

    def row(day: str, positive: float) -> dict:
        return {
            "analysis_date": day,
            "summary": f"{day} 요약이다",
            "topics": ["성장률 전망"],
            "keywords": ["물가"],
            "sentiment_distribution": {
                "positive": positive,
                "neutral": 0.5,
                "negative": 0.5 - positive,
            },
            "positive_tones": [],
            "negative_tones": None,
            "model": "gpt-6-luna",
        }

    _render_current_analyses([row("2026-12-23", 0.3), row("2026-12-22", 0.2)])


def test_current_analysis_shows_the_selected_day() -> None:
    app = AppTest.from_function(_app).run()
    assert not app.exception
    assert [item.value for item in app.metric] == ["30%", "50%", "20%"]
    app.selectbox[0].select("2026-12-22").run()
    assert not app.exception
    assert app.metric[0].value == "20%"
    assert "2026-12-22 요약이다" in app.markdown[0].value
