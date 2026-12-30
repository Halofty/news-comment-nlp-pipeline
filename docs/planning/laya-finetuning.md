# Laya 파인튜닝 계획 (글 단위 분류)

## 1. 목적과 역할 분리

글 하나마다 내리는 제한된 판단은 로컬 Laya가 맡고, Luna(OpenAI)는 집계 결과로 토픽·요약만
생성한다. 기존 [Jev 분리 계획](jev-llm-cost-optimization.md)의 Jev 자리에 오픈 모델
`convaiinnovations/laya-multilingual`(Apache-2.0, 약 3억 파라미터, 한국어 평가 포함)을 쓴다.

| 판단 | 선택지 | 쓰임 |
|---|---|---|
| `topic` | economy / society / other | 부동산 갤러리 잡담 등 무관한 글 제외 |
| `sentiment` | positive / neutral / negative | source별 감정 분포 |
| `tone` | v3의 긍정 7·부정 7 정서 + none | tone share |
| `hate` | hateful / not_hateful | 지역·성별 비하 글 분리 집계 |

라벨 정의는 `classification/laya_tasks.py` 한 곳에만 있다(Laya 질문, Luna 교사 스키마, 사람 라벨 공용).

## 2. zero-shot 기준선 (2026-11-11, 실제 수집 20건 육안 확인)

- CPU에서 글당 0.31초. 하루 약 5,000건이면 약 25분.
- 주제: 대체로 맞지만 "압구정현대 재건축"을 other, "젠슨황 반도체 랠리"를 other로 분류.
- 감정: 거의 모두 neutral. 그대로는 감정 분포에 쓸 수 없다.
- DC 부동산 갤러리 글 다수가 지역 비하·잡담이었다 → `topic`, `hate` 판단이 필요하다.

## 3. 데이터

```text
data/raw/current/**/events.jsonl (한국어 live만, fixture 제외)
  → data/laya/pool.jsonl           event_id 해시로 약 10%를 gold로 고정 분할
  → Luna Batch 교사 라벨            train split(source별 최대 1,500건) + gold 전부
  → data/laya/teacher_labels.jsonl
  → serving/laya_labeling.py       gold를 사람이 라벨링(Luna 답은 보여주지 않음)
  → data/laya/train.jsonl          train split의 Luna 라벨만
  → data/laya/gold_eval.jsonl      사람 라벨만
```

- gold의 Luna 라벨은 학습에 쓰지 않고, Luna 자체의 정확도(교사 상한) 측정에만 쓴다.
- 교사 비용 추정: 3,000건 기준 1달러 미만(Batch, `gpt-5.6-luna`).
- DC 원문이 OpenAI로 전송된다. DC인사이드 이용약관 확인이 선행 조건이다.

## 4. 학습

- 별도 환경(`requirements-laya.txt`, Python 3.12, torch CPU). 프로젝트 venv(Python 3.14)와 분리.
- `python -m jobs.laya_train train`: `freeze_encoder=True`로 head만 학습, 선택지 순서 섞기,
  학습 후 temperature calibration, gold 평가 자동 실행.
- 측정된 속도: CPU에서 학습 item 144개 1 epoch에 99초. 3,000건×4문항×4 epoch이면 약 9시간이므로
  1차는 2,000건×2 epoch(약 3시간)으로 시작한다. 부족하면 Kaggle 2×T4 전체 학습(`--full`).

## 5. 채택 기준

`python -m jobs.laya_train eval --model data/laya/models/<run>`이 base, 파인튜닝, Luna를
같은 gold로 비교한다(`data/laya/eval_report.json`).

- 파인튜닝 모델의 `sentiment`·`topic` macro-F1이 base보다 뚜렷이 높을 것
- Luna 대비 macro-F1 차이가 0.1 이내일 것(교사 상한에 근접)
- `hate`는 recall을 따로 확인(놓치면 집계 오염)

## 6. 단계

| 단계 | 내용 | 상태 |
|---:|---|:---:|
| 1 | zero-shot 측정, 라벨 정의, 데이터·학습·평가 도구 | 완료 |
| 2 | live 데이터 축적 | 완료 (2026-12-23 기준 raw 약 12.5만 건, `pool` 재생성 필요) |
| 3 | DC 약관 확인 → Luna 교사 Batch 제출 | 대기 |
| 4 | gold 300건 사람 라벨링 | 대기 |
| 5 | head 학습·평가, 채택 판단 | 대기 |
| 6 | Airflow 연결: 확정 후 Laya 분류 → source별 분포 집계 → Luna v4 프롬프트는 집계만 입력 | 후속 |

6단계는 Airflow 이미지에 torch(CPU)와 모델(약 1.2GB 메모리)을 추가해야 한다. 이 PC의 RAM은
10GB이고 Kafka·Spark·MinIO·Postgres가 함께 돌기 때문에 메모리를 먼저 측정한다.
