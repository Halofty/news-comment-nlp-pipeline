from __future__ import annotations

from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from airflow.sdk import DAG, Param, get_current_context, task

from collectors.current.models import CollectionWindow
from orchestration.current_ingestion import (
    collect_google_news_raw,
    collect_reddit_raw,
    resolve_collection_window,
)
from orchestration.error_notifications import notify_task_failure

PROJECT_ROOT = Path("/opt/airflow/project")
KST = ZoneInfo("Asia/Seoul")


with DAG(
    dag_id="current_raw_ingestion",
    description="Collect current Google News economy and four Reddit communities",
    schedule="5,35 * * * *",
    start_date=datetime(2026, 1, 1, tzinfo=KST),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "news-comment-nlp-pipeline",
        "retries": 2,
        "on_failure_callback": notify_task_failure,
    },
    params={
        "window_start": Param(None, type=["null", "string"]),
        "window_end": Param(None, type=["null", "string"]),
        "source_mode": Param(
            "fixture",
            type="string",
            enum=["fixture", "shadow", "live"],
        ),
    },
    tags=["current", "raw", "google-news", "reddit"],
) as dag:

    @task(task_id="resolve_collection_window")
    def resolve_window() -> dict[str, str]:
        context = get_current_context()
        params = context["params"]
        window = resolve_collection_window(
            window_start=params.get("window_start"),
            window_end=params.get("window_end"),
            data_interval_end=context.get("data_interval_end"),
        )
        return window.to_dict()

    @task(task_id="collect_google_news")
    def collect_google_news(payload: dict[str, str]) -> dict:
        source_mode = str(get_current_context()["params"]["source_mode"])
        return collect_google_news_raw(
            project_root=PROJECT_ROOT,
            requested_window=CollectionWindow(
                datetime.fromisoformat(payload["window_start"]),
                datetime.fromisoformat(payload["window_end"]),
            ),
            source_mode=source_mode,
        )

    @task(task_id="collect_reddit")
    def collect_reddit(payload: dict[str, str]) -> dict:
        source_mode = str(get_current_context()["params"]["source_mode"])
        return collect_reddit_raw(
            project_root=PROJECT_ROOT,
            requested_window=CollectionWindow(
                datetime.fromisoformat(payload["window_start"]),
                datetime.fromisoformat(payload["window_end"]),
            ),
            source_mode=source_mode,
        )

    collection_window = resolve_window()
    collect_google_news(collection_window)
    collect_reddit(collection_window)
