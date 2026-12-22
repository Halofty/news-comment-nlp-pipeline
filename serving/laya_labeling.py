"""Human gold labelling for the Laya evaluation set.

    streamlit run serving/laya_labeling.py

Shows gold-split pool items one at a time. Luna's labels are deliberately not
shown so the gold set measures the teacher instead of copying it.
"""
from __future__ import annotations

import json

import streamlit as st

from classification.laya_tasks import QUESTIONS, validate_labels
from jobs.laya_dataset import GOLD_LABELS, POOL, read_jsonl

LABEL_NAMES = {"topic": "주제", "sentiment": "감정", "tone": "정서", "hate": "혐오·비하"}


def main() -> None:
    st.set_page_config(page_title="Laya 라벨링", page_icon="🏷️", layout="centered")
    st.title("Laya 검증셋 라벨링")
    gold_items = [row for row in read_jsonl(POOL) if row["split"] == "gold"]
    done = {row["event_id"] for row in read_jsonl(GOLD_LABELS)}
    todo = [row for row in gold_items if row["event_id"] not in done]
    st.progress(len(done) / max(len(gold_items), 1), text=f"{len(done)} / {len(gold_items)}")
    if not todo:
        st.success("검증셋 라벨링이 끝났습니다. `python -m jobs.laya_dataset export`를 실행하세요.")
        return

    item = todo[0]
    st.caption(f"{item['source_name']} · {item.get('community') or ''} · {item['event_time']}")
    st.text_area("본문", item["state"], height=220, disabled=True)
    with st.form(key=item["event_id"]):
        labels = {
            question_id: st.radio(
                LABEL_NAMES[question_id],
                options=list(question["criteria"]),
                format_func=lambda key, q=question: f"{key} — {q['criteria'][key]}",
                index=None,
                horizontal=question_id != "tone",
            )
            for question_id, question in QUESTIONS.items()
        }
        if st.form_submit_button("저장하고 다음"):
            if any(value is None for value in labels.values()):
                st.error("네 항목을 모두 선택하세요.")
                return
            row = {"event_id": item["event_id"], **validate_labels(labels)}
            GOLD_LABELS.parent.mkdir(parents=True, exist_ok=True)
            with GOLD_LABELS.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(row, ensure_ascii=False) + "\n")
            st.rerun()


if __name__ == "__main__":
    main()
