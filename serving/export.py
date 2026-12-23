from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from serving.repository import load_current_analyses


# WorkSpace mounts this folder read-only, so only derived daily results belong here:
# no article text, links or community posts.
NEWS_DAILY_EXPORT = Path("data/export/workspace/news_daily.jsonl")
MAX_DAYS = 100_000


def export_news_daily(*, dsn: str, output: Path) -> int:
    """Rewrite the one-line-per-day result file, oldest day first."""
    by_date: dict[str, dict[str, Any]] = {}
    for row in load_current_analyses(dsn=dsn, limit=MAX_DAYS):
        shares = row["sentiment_distribution"] or {}
        # Rows arrive newest analysis first, so the first one per day wins.
        by_date.setdefault(
            row["analysis_date"],
            {
                "date": row["analysis_date"],
                "positive": shares.get("positive"),
                "neutral": shares.get("neutral"),
                "negative": shares.get("negative"),
                "polarization": row["polarization_score"],
                "topics": "; ".join(row["topics"]),
                "keywords": "; ".join(row["keywords"]),
                "summary": row["summary"],
                "model": row["model"],
            },
        )
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_suffix(".tmp")
    temporary.write_text(
        "".join(
            json.dumps(by_date[day], ensure_ascii=False) + "\n" for day in sorted(by_date)
        ),
        encoding="utf-8",
    )
    temporary.replace(output)
    return len(by_date)
