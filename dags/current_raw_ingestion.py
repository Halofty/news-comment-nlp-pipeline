from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from airflow.sdk import DAG, Param, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

from collectors.current.dcinside import DcinsideAccessDenied
from collectors.current.models import CollectionWindow
from orchestration.current_daily import build_provisional_current_day
from orchestration.current_ingestion import (
    DCINSIDE_ENABLED,
    collect_dcinside_raw,
    collect_google_news_raw,
    resolve_collection_window,
    validate_source_mode,
)
from orchestration.error_notifications import notify_task_failure

PROJECT_ROOT = Path("/opt/airflow/project")
KST = ZoneInfo("Asia/Seoul")
# Scheduled runs cannot pass params, so their mode comes from the environment.
DEFAULT_SOURCE_MODE = validate_source_mode(os.getenv("CURRENT_SOURCE_MODE", "live"))


with DAG(
    dag_id="current_raw_ingestion",
    description="Collect current Korean Google News economy and DC Inside galleries",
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
            DEFAULT_SOURCE_MODE,
            type="string",
            enum=["fixture", "shadow", "live"],
        ),
    },
    tags=["current", "raw", "google-news", "dcinside"],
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

    @task(task_id="collect_dcinside")
    def collect_dcinside(payload: dict[str, str]) -> dict:
        source_mode = str(get_current_context()["params"]["source_mode"])
        try:
            return collect_dcinside_raw(
                project_root=PROJECT_ROOT,
                requested_window=CollectionWindow(
                    datetime.fromisoformat(payload["window_start"]),
                    datetime.fromisoformat(payload["window_end"]),
                ),
                source_mode=source_mode,
            )
        except DcinsideAccessDenied as error:
            # The site said no: fail now instead of asking again with task retries.
            raise AirflowFailException(str(error)) from error

    @task(task_id="refresh_provisional_today", trigger_rule="all_done")
    def refresh_provisional(payload: dict[str, str]) -> dict:
        # Runs even if one source failed: provisional shows what was collected.
        end = datetime.fromisoformat(payload["window_end"]).astimezone(KST)
        return build_provisional_current_day(
            project_root=PROJECT_ROOT,
            analysis_date=(end - timedelta(microseconds=1)).date(),
            now=end,
        )

    collection_window = resolve_window()
    collections = [collect_google_news(collection_window)]
    if DCINSIDE_ENABLED:
        collections.append(collect_dcinside(collection_window))
    collections >> refresh_provisional(collection_window)
