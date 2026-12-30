from __future__ import annotations

import os
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

from airflow.sdk import DAG, Param, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException

from orchestration.current_daily import (
    catch_up_current_day,
    finalize_current_day,
    resolve_analysis_dates,
)
from orchestration.error_notifications import notify_task_failure
from orchestration.current_ingestion import validate_source_mode
from orchestration.current_processing import (
    prepare_current_kafka_spark_config,
    prepare_current_processing_payload,
    write_current_run_summary,
)
from orchestration.kafka_batch import (
    capture_topic_offsets,
    ensure_batch_topics,
    publish_jsonl_batch,
    write_kafka_ledger,
)
from orchestration.llm_batch import submit_wait_and_store
from orchestration.object_storage import sync_spark_output
from orchestration.spark_batch import (
    run_kafka_spark_batch,
    verify_kafka_report,
)
from llm_analysis.group_daily import build_group_daily_batch
from serving.export import NEWS_DAILY_EXPORT, export_news_daily

PROJECT_ROOT = Path("/opt/airflow/project")
KST = ZoneInfo("Asia/Seoul")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_RAW_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "raw-text")
KAFKA_DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "raw-text-dlq")
# Scheduled runs cannot pass params, so their mode comes from the environment.
DEFAULT_SOURCE_MODE = validate_source_mode(os.getenv("CURRENT_SOURCE_MODE", "live"))
# Fixed here, not read from OPENAI_MODEL: that variable still names the 2012 model.
LLM_MODEL = "gpt-6-luna"
# A normal day costs about $0.004; anything near this means the input is wrong.
LLM_DAILY_BUDGET_USD = Decimal("0.05")
# Two attempts fit before the next 00:10 run (max_active_runs=1).
LLM_TIMEOUT_SECONDS = 11 * 60 * 60
SPARK_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7"


with DAG(
    dag_id="current_daily_pipeline",
    description="Finalize complete current-data partitions after the KST day boundary",
    schedule="10 0 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=KST),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "news-comment-nlp-pipeline",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": notify_task_failure,
    },
    params={
        "start_date": Param(None, type=["null", "string"], pattern="^\\d{4}-\\d{2}-\\d{2}$"),
        "end_date": Param(None, type=["null", "string"], pattern="^\\d{4}-\\d{2}-\\d{2}$"),
        "source_mode": Param(
            DEFAULT_SOURCE_MODE, type="string", enum=["fixture", "shadow", "live"]
        ),
        "submit": Param(
            False,
            type="boolean",
            description="Manual runs only. Scheduled live runs always submit to OpenAI.",
        ),
    },
    tags=["current", "daily", "finalization"],
) as dag:

    def should_submit() -> bool:
        context = get_current_context()
        scheduled = "scheduled" in str(context["dag_run"].run_type).casefold()
        return context["params"]["source_mode"] == "live" and (
            scheduled or bool(context["params"]["submit"])
        )

    @task(task_id="resolve_analysis_dates")
    def resolve_dates() -> list[str]:
        context = get_current_context()
        run_type = str(context["dag_run"].run_type).casefold()
        return resolve_analysis_dates(
            data_interval_end=context.get("data_interval_end"),
            scheduled="scheduled" in run_type,
            start_date=context["params"].get("start_date"),
            end_date=context["params"].get("end_date"),
        )

    @task(task_id="catch_up_and_finalize_current_day")
    def catch_up_and_finalize_day(value: str) -> dict:
        source_mode = str(get_current_context()["params"]["source_mode"])
        selected_date = date.fromisoformat(value)
        catch_up = catch_up_current_day(
            project_root=PROJECT_ROOT,
            analysis_date=selected_date,
            source_mode=source_mode,
        )
        finalized = finalize_current_day(
            project_root=PROJECT_ROOT,
            analysis_date=selected_date,
            unavailable_sources=catch_up["unavailable_sources"],
        )
        return {"catch_up": catch_up, "finalized": finalized}

    @task(task_id="prepare_current_processing")
    def prepare_processing(finalization: dict) -> dict:
        context = get_current_context()
        if bool(context["params"]["submit"]) and not should_submit():
            raise ValueError("submit=true requires source_mode=live")
        return prepare_current_processing_payload(
            project_root=PROJECT_ROOT,
            finalization=finalization,
            airflow_run_id=str(context["run_id"]),
        )

    @task(task_id="prepare_kafka_topics")
    def prepare_topics() -> dict:
        return ensure_batch_topics(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, partitions=3)

    @task(task_id="capture_kafka_start_offsets")
    def capture_start(payload: dict) -> dict:
        return {
            **payload,
            "kafka_starting_offsets": capture_topic_offsets(
                KAFKA_BOOTSTRAP_SERVERS, KAFKA_RAW_TOPIC
            ),
        }

    @task(task_id="publish_to_kafka")
    def publish_kafka(payload: dict) -> dict:
        context = get_current_context()
        publication = publish_jsonl_batch(
            project_root=PROJECT_ROOT,
            input_file=payload["input_file"],
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            topic=KAFKA_RAW_TOPIC,
            pipeline_run_id=str(context["run_id"]),
            analysis_date=payload["analysis_date"],
        )
        if int(publication["published_rows"]) != int(payload["expected_rows"]):
            raise RuntimeError("Kafka publication count differs from finalized rows")
        return {**payload, "kafka_publication": publication}

    @task(task_id="capture_kafka_end_offsets")
    def capture_end(payload: dict) -> dict:
        ending = capture_topic_offsets(KAFKA_BOOTSTRAP_SERVERS, KAFKA_RAW_TOPIC)
        ledger = write_kafka_ledger(
            project_root=PROJECT_ROOT,
            run_directory=payload["run_directory"],
            publication=payload["kafka_publication"],
            starting_offsets=payload["kafka_starting_offsets"],
            ending_offsets=ending,
        )
        return {**payload, "kafka_ledger": ledger}

    @task(task_id="prepare_kafka_spark")
    def prepare_spark(payload: dict) -> dict:
        return prepare_current_kafka_spark_config(
            project_root=PROJECT_ROOT,
            payload=payload,
            airflow_run_id=str(get_current_context()["run_id"]),
            kafka_ledger=payload["kafka_ledger"],
            kafka_bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            kafka_dlq_topic=KAFKA_DLQ_TOPIC,
            spark_kafka_package=SPARK_KAFKA_PACKAGE,
        )

    @task(task_id="run_kafka_spark_batch")
    def run_spark(payload: dict) -> dict:
        report_path = run_kafka_spark_batch(payload["spark_config"])
        return {**payload, "spark_report_path": report_path}

    @task(task_id="verify_kafka_spark_accounting")
    def verify_spark(payload: dict) -> dict:
        verification = verify_kafka_report(
            project_root=PROJECT_ROOT,
            report_path=payload["spark_report_path"],
        )
        return {**payload, "verification": verification}

    @task(task_id="store_processed_in_minio")
    def store_minio(payload: dict) -> dict:
        result = sync_spark_output(
            project_root=PROJECT_ROOT,
            spark_config=payload["spark_config"],
            spark_verification=payload["verification"],
            enabled=True,
        )
        return {**payload, "minio": result}

    @task(task_id="build_current_llm_request")
    def build_llm_request(payload: dict) -> dict:
        output_root = PROJECT_ROOT / payload["run_directory"] / "llm"
        report = build_group_daily_batch(
            input_path=PROJECT_ROOT / payload["spark_config"]["output_path"] / "events",
            config_path=PROJECT_ROOT / "config/analysis-groups.yaml",
            selected_groups=["economy"],
            analysis_date=date.fromisoformat(payload["analysis_date"]),
            request_path=output_root / "requests.jsonl",
            manifest_path=output_root / "manifest.jsonl",
            report_path=output_root / "preflight.json",
            model=LLM_MODEL,
            # Korean text and low-effort reasoning both count toward the output limit.
            max_output_tokens=2000,
            budget_usd=LLM_DAILY_BUDGET_USD,
            korean_news_only=True,
        )
        status = "pending" if should_submit() else "dry_run"
        return {**payload, "llm": {**report, "submission_status": status}}

    @task(task_id="write_current_run_summary")
    def write_summary(payload: dict) -> dict:
        write_current_run_summary(project_root=PROJECT_ROOT, payload=payload)
        return payload

    # Runs after the summary, so a slow or failed batch never hides a finalized day.
    @task(task_id="submit_validate_store_llm")
    def submit_llm(payload: dict) -> dict:
        if payload["llm"]["submission_status"] == "dry_run":
            raise AirflowSkipException("dry run: nothing is sent to OpenAI")
        result = submit_wait_and_store(
            preflight=payload["llm"],
            model=LLM_MODEL,
            internal_batch_id=(
                f"{get_current_context()['run_id']}:{payload['analysis_date']}"
            ),
            migrations_root=PROJECT_ROOT / "sql/migrations",
            timeout_seconds=LLM_TIMEOUT_SECONDS,
        )
        export_news_daily(
            dsn=os.environ["POSTGRES_DSN"], output=PROJECT_ROOT / NEWS_DAILY_EXPORT
        )
        return write_current_run_summary(
            project_root=PROJECT_ROOT,
            payload={**payload, "llm": {**payload["llm"], **result}},
        )

    dates = resolve_dates()
    finalizations = catch_up_and_finalize_day.expand(value=dates)
    processing = prepare_processing.expand(finalization=finalizations)
    topics = prepare_topics()
    starts = capture_start.expand(payload=processing)
    topics >> starts
    published = publish_kafka.expand(payload=starts)
    bounded = capture_end.expand(payload=published)
    configured = prepare_spark.expand(payload=bounded)
    ran = run_spark.expand(payload=configured)
    verified = verify_spark.expand(payload=ran)
    stored = store_minio.expand(payload=verified)
    llm_ready = build_llm_request.expand(payload=stored)
    summarized = write_summary.expand(payload=llm_ready)
    submit_llm.expand(payload=summarized)
