from __future__ import annotations

import os
from pathlib import Path

import streamlit as st

from serving.presentation import format_analysis_rows, format_tones
from serving.repository import (
    DEFAULT_ANALYSIS_ROW_LIMIT,
    load_current_analyses,
    load_dashboard_data,
)
from serving.snapshot import (
    load_current_run_summaries,
    load_latest_provisional,
    load_serving_snapshots,
)


DEFAULT_DSN = "postgresql://news_pipeline:news_pipeline_dev@postgres:5432/news_pipeline"
SENTIMENT_LABELS = {"positive": "긍정", "neutral": "중립", "negative": "부정"}


@st.cache_data(ttl=30)
def _load_database(dsn: str, analysis_version: str, row_limit: int) -> dict:
    return load_dashboard_data(
        dsn=dsn,
        analysis_version=analysis_version,
        row_limit=row_limit,
        batch_limit=row_limit,
    )


@st.cache_data(ttl=30)
def _load_current_analyses(dsn: str, limit: int) -> list[dict]:
    return load_current_analyses(dsn=dsn, limit=limit)


def _render_current_analyses(rows: list[dict]) -> None:
    by_date = {row["analysis_date"]: row for row in rows}
    selected = st.selectbox("분석 날짜", options=list(by_date))
    row = by_date[selected]
    st.markdown(f"**{row['summary']}**")
    left, right = st.columns(2)
    with left:
        st.markdown("**주요 토픽**")
        st.markdown("\n".join(f"- {topic}" for topic in row["topics"]))
        st.caption("키워드: " + ", ".join(row["keywords"]))
    with right:
        st.markdown("**감정 비율 (모델 추정치)**")
        shares = row["sentiment_distribution"] or {}
        for column, (key, label) in zip(st.columns(3), SENTIMENT_LABELS.items()):
            column.metric(label, f"{float(shares.get(key, 0)) * 100:.0f}%")
        st.caption(
            "제목을 하나씩 센 값이 아니라 모델이 전체를 보고 어림한 값입니다. "
            f"뉴스 제목만 분석하며 DC인사이드 글은 포함하지 않습니다. 모델: {row['model']}"
        )
    with st.expander("감정 근거"):
        st.write("긍정: " + format_tones(row["positive_tones"]))
        st.write("부정: " + format_tones(row["negative_tones"]))
    if len(by_date) > 1:
        st.markdown("**날짜별 감정 비율 (모델 추정치, %)**")
        st.line_chart(
            [
                {
                    "날짜": day,
                    **{
                        label: float((item["sentiment_distribution"] or {}).get(key, 0)) * 100
                        for key, label in SENTIMENT_LABELS.items()
                    },
                }
                for day, item in sorted(by_date.items())
            ],
            x="날짜",
            y=list(SENTIMENT_LABELS.values()),
            color=["#2a78d6", "#8a8a8a", "#d64545"],
        )


@st.cache_data(ttl=15)
def _load_snapshots(root: str) -> list[dict]:
    return load_serving_snapshots(data_root=Path(root))


@st.cache_data(ttl=15)
def _load_current_summaries(root: str, limit: int) -> list[dict]:
    return load_current_run_summaries(data_root=Path(root), limit=limit)


@st.cache_data(ttl=15)
def _load_provisional(root: str) -> dict | None:
    return load_latest_provisional(data_root=Path(root))


def main() -> None:
    st.set_page_config(page_title="News & Comment NLP", page_icon="📊", layout="wide")
    st.title("뉴스·댓글 NLP 파이프라인")
    st.caption("PostgreSQL 최종 분석과 Airflow 실행 snapshot을 읽는 read-only 서빙 화면")

    dsn = os.getenv("POSTGRES_DSN", DEFAULT_DSN)
    snapshot_root = os.getenv("SERVING_SNAPSHOT_ROOT", "data/airflow-output")
    current_summary_root = os.getenv(
        "CURRENT_SUMMARY_ROOT", "data/airflow-output/current"
    )
    data_scope = st.sidebar.selectbox(
        "데이터 범위",
        options=["Current 2026", "Historical 2012"],
        index=0,
        help="Current 결과와 2012 archive 검증 결과를 섞지 않습니다.",
    )
    version_labels = {
        "v3 (현재 감정·tone 분석)": "v3",
        "v2 (양극화 분석)": "v2",
        "v1 (초기 감정 분석)": "v1",
        "전체 버전": "all",
    }
    selected_version_label = st.sidebar.selectbox(
        "분석 버전",
        options=list(version_labels),
        index=0,
        help="기본값은 현재 스키마인 v3이며, 과거 분석 결과는 선택해서 확인합니다.",
    )
    analysis_version = version_labels[selected_version_label]
    analysis_row_limit = int(
        st.sidebar.number_input(
            "최근 분석 결과 건수",
            min_value=1,
            max_value=500,
            value=DEFAULT_ANALYSIS_ROW_LIMIT,
            step=10,
            help="최근 분석 결과 표와 Batch 요약 지표(완료 Batch·기록된 비용)가 함께 참조하는 건수입니다.",
        )
    )
    if st.button("데이터 새로고침"):
        st.cache_data.clear()

    data = None
    if data_scope == "Historical 2012":
        try:
            data = _load_database(dsn, analysis_version, analysis_row_limit)
        except Exception as error:
            st.error(f"PostgreSQL 결과를 읽지 못했습니다: {type(error).__name__}")

    if data is not None:
        st.caption(f"표시 중인 분석 버전: {selected_version_label}")
        summary = data["summary"]
        columns = st.columns(5)
        columns[0].metric("분석 결과", f"{int(summary['analysis_rows']):,}건")
        columns[1].metric(
            f"완료 Batch (최근 {analysis_row_limit}건 기준)", f"{len(data['batches']):,}건"
        )
        columns[2].metric(
            "평균 감정 점수", f"{float(summary['average_sentiment_score']):.3f}"
        )
        columns[3].metric(
            "평균 양극화", f"{float(summary['average_polarization_score']):.3f}"
        )
        total_cost = sum(
            float(row["total_cost_usd"] or 0) for row in data["batches"]
        )
        columns[4].metric(
            f"기록된 비용 (최근 {analysis_row_limit}건 기준)", f"${total_cost:.6f}"
        )

        left, right = st.columns(2)
        with left:
            st.subheader("감정 분포")
            st.bar_chart(data["sentiments"], x="sentiment", y="row_count")
        with right:
            st.subheader("양극화 분포")
            if data["polarizations"]:
                st.bar_chart(data["polarizations"], x="polarization", y="row_count")
            else:
                st.info("기존 v1 결과에는 양극화 정보가 없습니다.")

        st.subheader("상위 토픽")
        st.bar_chart(data["topics"], x="topic", y="row_count")

        st.subheader("최근 분석 결과")
        st.dataframe(
            format_analysis_rows(data["analyses"]),
            width="stretch",
            hide_index=True,
        )
        with st.expander("Batch 실행 내역"):
            st.dataframe(data["batches"], width="stretch", hide_index=True)

    if data_scope == "Current 2026":
        st.subheader("일별 뉴스 분석")
        try:
            current_analyses = _load_current_analyses(dsn, analysis_row_limit)
        except Exception as error:
            st.error(f"PostgreSQL 결과를 읽지 못했습니다: {type(error).__name__}")
        else:
            if current_analyses:
                _render_current_analyses(current_analyses)
            else:
                st.info("아직 저장된 일별 분석이 없습니다. 매일 00:10 이후 자동으로 추가됩니다.")

        st.subheader("오늘 (잠정)")
        provisional = _load_provisional(
            os.getenv("CURRENT_PROVISIONAL_ROOT", "data/provisional/current")
        )
        if provisional is None:
            st.info("아직 오늘의 잠정 데이터가 없습니다. current_raw_ingestion DAG가 30분마다 갱신합니다.")
        else:
            st.warning(
                "잠정 수치입니다. completeness 검사 전 데이터이며 다음 날 00:10 확정본으로 교체됩니다."
            )
            provisional_rows = provisional.get("source_rows") or {}
            columns = st.columns(4)
            columns[0].metric("날짜", str(provisional.get("analysis_date")))
            columns[1].metric("수집 기준 시각", str(provisional.get("built_until", ""))[11:16])
            columns[2].metric("뉴스", f"{int(provisional_rows.get('google_news', 0)):,}건")
            columns[3].metric("DC인사이드", f"{int(provisional_rows.get('dcinside', 0)):,}건")
            with st.expander("source별 수집 현황"):
                st.json(provisional.get("sources") or {}, expanded=True)

        st.subheader("Current 일별 확정 실행")
        current = _load_current_summaries(current_summary_root, analysis_row_limit)
        if not current:
            st.info("아직 current-run-summary.json이 없습니다. fixture DAG를 실행해 주세요.")
        else:
            latest_current = current[0]
            source_rows = latest_current.get("source_rows") or {}
            columns = st.columns(5)
            columns[0].metric("분석 날짜", str(latest_current.get("analysis_date")))
            columns[1].metric("Source mode", str(latest_current.get("source_mode")))
            columns[2].metric("뉴스", f"{int(source_rows.get('google_news', 0)):,}건")
            columns[3].metric("DC인사이드", f"{int(source_rows.get('dcinside', 0)):,}건")
            columns[4].metric(
                "LLM 상태",
                str((latest_current.get("llm") or {}).get("submission_status", "unknown")),
            )
            for source, reason in (latest_current.get("unavailable_sources") or {}).items():
                st.warning(f"{source} 없이 확정한 날짜입니다. 사이트가 접근을 거부했습니다: {reason}")
            st.dataframe(current, width="stretch", hide_index=True)

    st.subheader("Airflow end-to-end 실행 snapshot")
    snapshots = _load_snapshots(snapshot_root)
    if not snapshots:
        st.info("아직 serving-snapshot.json이 없습니다. end-to-end DAG를 실행해 주세요.")
    else:
        latest = snapshots[0]
        columns = st.columns(4)
        columns[0].metric("입력", f"{int(latest['input_rows']):,}건")
        columns[1].metric("Spark 고유 저장", f"{int(latest['unique_valid_rows']):,}건")
        columns[2].metric(
            "MinIO 객체", f"{int(latest['object_storage']['object_count']):,}개"
        )
        columns[3].metric("LLM 요청 준비", f"{int(latest['llm']['prepared_rows']):,}건")
        st.json(latest, expanded=False)


if __name__ == "__main__":
    main()
