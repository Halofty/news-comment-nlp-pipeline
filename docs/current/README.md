# Current 2026 한국 뉴스·커뮤니티 동향 파이프라인

## 목표

2026년 한국어 Google News 검색 결과와 DC인사이드 갤러리 게시글을 당일 반복 수집하고,
날짜가 바뀐 직후 전날 데이터를 확정해 경제·사회 분야의 감정·양극화·세부 정서·토픽을
분석한다. 당일 데이터는 확정본과 분리된 `provisional`(잠정)로 30분마다 보여준다.

현재 단계는 2012 archive 기반 v1의 처리 구조를 재사용하는 v2 전환 작업이다.

## 버전 기록

| 버전 | Git 위치 | 내용 |
|---|---|---|
| 2012 historical | `archive/historical-2012` 브랜치 | Pushshift Reddit + 영어 뉴스 archive 재생 |
| 2026 current (Reddit) | `archive/current-2026-reddit` 브랜치 | 영어 Google News + Reddit API 4개 subreddit. Reddit 실인증 전 단계에서 보관 |
| 2026 current (한국) | `feature/current-data-2026` 브랜치 | 한국어 Google News + DC인사이드 갤러리 (현재) |

Reddit 버전은 2026-11-11에 보관했다. 보관 시점에 확인된 한계(자동 실행이 fixture로 동작,
Google News 날짜 검색의 시간대 불일치)는 현재 버전에서 고쳤다.

## MVP 수집 범위

### Google News (한국어)

- 검색 대주제: `economy` — keyword 묶음 `경제`, `증시`, `금리`, `물가` (LLM 일별 분석의 입력)
- 책상 묶음 10개 `desk_kr_*` (2026-12-24~): Stock-Lab 한국 업종 책상(바이오 · 의료기기 · 반도체 · IT · 에너지 · 소재 · 산업재 ·
  경기소비재 · 필수소비재 · 금융)의 keyword. Stock-Lab의 종목별 제목 언급 수에만 쓰고 LLM 분석에는 넣지 않는다
- 요청: `hl=ko`, `gl=KR`, `ceid=KR:ko`
- 분석 텍스트: 기사 제목
- 결과 해석: 전체 뉴스 원장이 아니라 Google News RSS 검색 결과 표본(요청당 최대 100건)

### DC인사이드 (2026-12-31부터 수집 중단)

사이트가 403으로 접근을 거부해 수집을 껐다. raw DAG는 DC task를 만들지 않고, 날짜는 뉴스만으로 확정한다
(`unavailable_sources`에 `수집 중단`). 이미 DC까지 모두 모은 날짜를 재확정하면 그 글은 유지된다.
다시 켜려면 `orchestration/current_ingestion.py`의 `DCINSIDE_ENABLED`를 `True`로 바꾼다. 아래는 켰을 때의 규칙이다.

| 갤러리 id | 이름 | MVP 포함 이유 |
|---|---|---|
| `economy` | 경제 갤러리 | 경제 현상·정책 논의 (하루 수십 건 수준) |
| `immovables` | 부동산 갤러리 | 주거·자산 관련 사회 정서 (30분에 수십 건) |

- 갤러리 목록은 `DCINSIDE_GALLERIES` 환경변수로 바꾼다. robots.txt가 막은
  갤러리(예: `stock_new`, `stock_new2`)는 설정해도 수집을 거부한다.
- 게시글 제목+본문만 수집한다. 댓글은 수집하지 않는다.
- 닉네임·사용자 id·IP 일부는 읽지도 저장하지도 않는다.
- 갤러리 게시글은 주제와 무관하거나 거친 표현이 많다. 분석 시 품질 필터와 LLM
  프롬프트에서 이를 전제로 다뤄야 한다.

## 실행 주기

```text
매시 05분·35분 (current_raw_ingestion)
  Google News 한국어 economy + DC인사이드 갤러리 raw 수집
        ↓
  오늘 KST 날짜 provisional 갱신 (data/provisional/current/date=오늘/)
        ↓
다음 날 00:10 KST (current_daily_pipeline)
  00:00 경계까지 catch-up → 전날 partition 확정 → 해당 날짜 provisional 삭제
        ↓
  Kafka → Spark → MinIO → LLM 요청 → 요약 → OpenAI Batch 제출·검증·PostgreSQL 저장 → Streamlit
```

- 자동 실행의 `source_mode`는 `CURRENT_SOURCE_MODE` 환경변수(기본 `live`)를 따른다.
  수동 실행은 Airflow param으로 `fixture`·`shadow`·`live`를 고를 수 있다.
  - `fixture`: 두 source 모두 고정 fixture
  - `shadow`: Google News만 실제 수집, 커뮤니티는 fixture
  - `live`: 두 source 모두 실제 수집
- 수동 확정 실행은 `start_date`~`end_date`를 받아 날짜별 mapped task로 처리한다.
  DC인사이드는 목록 페이지를 거슬러 올라갈 수 있어 지난 날짜 catch-up이 가능하다
  (갤러리당 최대 50페이지, 연속된 누락 구간은 한 window로 합쳐 한 번만 내려감).
- catch-up은 정기 window(05분·35분)를 이어 붙인 뒤 실제로 빈 구간만 다시 받는다. 2026-12-23
  이전에는 매일 하루 전체를 다시 받았다(12-21 기준 DC 1,797건 재요청, 새 글 4건).
- 목록에서 본 글이 본문 요청 전에 삭제되면(404) 건너뛰고 manifest `deleted_posts`에 센다.
  429·5xx·연결 오류·빈 페이지는 3회까지 시도한 뒤 실패한다.
- raw 수집이 불완전하면 downstream을 열지 않고 실패 알림을 보낸다. 예외는 DC인사이드가 목록이나 robots.txt에
  403을 준 날 하나다. 이때는 뉴스만으로 확정하고 확정 manifest·실행 요약의 `unavailable_sources`와 대시보드에
  적는다. 403은 재시도하거나 우회하지 않는다(raw 수집 실행마다 1회 확인).

## 한국어 일일 분석 프롬프트

- `build_group_daily_batch(korean_news_only=True)`가 확정된 하루의 뉴스 제목으로 요청 1건을 만든다.
- DC인사이드 글은 요청에 넣지 않는다. 뺀 건수는 `preflight.json`의 `excluded_community_rows`에
  남는다. 이용약관을 확인하기 전에는 커뮤니티 원문을 외부 LLM에 보내지 않는다.
- 같은 제목(보도자료 전재)은 한 번만 보낸다(`duplicate_headlines`).
- 결과 schema는 v3 그대로이고 토픽·키워드·요약은 한국어, tone 이름은 영어다.
- 2026-12-21 실측: 제목 1,903건, 약 5만 token, `gpt-6-luna` Batch로 하루 약 $0.004.

## WorkSpace로 결과 내보내기

DB 저장이 끝날 때마다 `serving/export.py`가 날짜별 결과를 `data/export/workspace/news_daily.jsonl`에
다시 쓴다(날짜마다 한 줄: 감정 비율 추정치·토픽·키워드·요약·모델). WorkSpace는 이 폴더만 읽기 전용으로
연결한다. 기사 원문·링크·DC인사이드 글은 넣지 않는다.

## 오늘·어제 데이터 구분

| 구분 | 경로 | 갱신 | 완료 검사 | 분석 |
|---|---|---|---|---|
| 오늘 (잠정) | `data/provisional/current/date=YYYY-MM-DD/` | 30분마다 덮어씀 | 없음 | 건수·수집 시각만 표시 |
| 어제 이전 (확정) | `data/finalized/current/date=YYYY-MM-DD/` | 00:10 1회, 수동 재실행 | fail-closed | Kafka 이후 전체 경로 |

provisional은 complete window만 읽고, 빌드 시각 이후 이벤트는 제외한다. 확정되는 순간
같은 날짜의 provisional 디렉터리를 지우므로 두 데이터가 동시에 남지 않는다. 대시보드
"Current 2026" 화면은 맨 위에 "오늘 (잠정)" 수치를 경고 문구와 함께 보여준다.

## 구현 단계

| 단계 | 구현 내용 | 상태 |
|---:|---|:---:|
| 0 | historical/current 브랜치·문서 경계 | 완료 |
| 1 | KST·30분 수집·00:10 D-1 확정 정책 | 완료 |
| 2 | collection window·manifest·cursor 계약 | 완료 |
| 3 | Google News 한국어 collector (Pacific 날짜 보정, 최근 window는 `when:Nh`) | 완료(2026-11-11 실제 수집 확인) |
| 4 | DC인사이드 갤러리 collector (robots.txt 강제, 작성자 제외) | 완료(2026-11-11 실제 30분 window 수집 확인) |
| 5 | MinIO raw 저장과 completeness gate | 완료 |
| 6 | `current_raw_ingestion` DAG + provisional 갱신 | 완료(2026-12-23 기준 Airflow 4,040회 중 1회 실패) |
| 7 | 자동 D-1·수동 날짜 범위 finalization DAG | live 자동 실행 중. 88회 중 8회 실패, 원인 수정 후 해당 8일 재확정(2026-12-23) |
| 8 | 한국어 LLM 프롬프트 | 뉴스 제목용 `group-daily-ko-v1-news-headlines` 완료. scheduled live 실행은 자동으로 제출·검증·저장하고, 수동 실행은 `submit=true`일 때만 제출한다. 모델은 `gpt-6-luna`(Batch, 하루 약 $0.004)이고 `OPENAI_MODEL` 환경변수와 무관하게 DAG에 고정돼 있다. 예상 비용이 하루 $0.05를 넘으면 제출하지 않는다. 감정 비율은 모델 추정치다. 결과는 Streamlit `Current 2026` 화면의 '일별 뉴스 분석'에 나온다 |
| 9 | Laya 글 단위 분류 파인튜닝 | 도구·데이터 축적 완료, 교사 라벨 대기 ([계획](../planning/laya-finetuning.md)) |

### 현재 구현 파일

```text
collectors/current/models.py         window·manifest 계약
collectors/current/google_news.py    한국어 Google News economy snapshot
collectors/current/dcinside.py       DC인사이드 갤러리 목록·본문 수집, robots.txt longest-match
collectors/current/fixtures.py       fixture/shadow 모드용 결정적 fixture
storage/collection_cursor.py         원자적 source cursor
storage/current_retention.py         raw window 보존기간 정리·event tombstone(아직 DAG 미연결)
orchestration/current_ingestion.py   raw·event·manifest·MinIO 게시
orchestration/current_daily.py       completeness gate·KST 일별 확정·provisional
orchestration/current_processing.py  확정 partition → Kafka bounded batch config 변환
dags/current_raw_ingestion.py        매시 05분·35분 수집 + provisional 갱신
dags/current_daily_pipeline.py       매일 00:10 D-1·수동 범위 확정 + Kafka 이후 경로
sql/migrations/007_dcinside_source.sql  source_name 제약에 dcinside 추가
```

`.env` 설정:

```dotenv
CURRENT_SOURCE_MODE=live
DCINSIDE_GALLERIES=economy,immovables
```

DC인사이드에는 API 키가 필요 없다. 수집기는 식별 가능한 User-Agent를 쓰고, 요청마다
1초 간격을 두며, 매 window마다 robots.txt를 다시 읽어 longest-match로 판정한다
(`urllib.robotparser`는 first-match라 DC의 `Allow: /`가 모든 차단을 덮어쓰므로 쓰지 않는다).

## 남은 위험

- **DC인사이드 접근 거부**: 2026-12-27 17:05 이후 갤러리 목록이 403을 돌려준다. 2026-12-31에 수집을 껐다.
  커뮤니티 데이터가 없으므로 결과는 뉴스 제목만 반영한다.
- **실패 알림 미전달**: 2026-12-29 확인 시 Error-Alert 서버(`ALERT_SERVER_URL`)에 연결되지 않아 위 실패가 Slack으로
  오지 않았다. 서버를 복구해야 다음 실패를 알 수 있다.
- **사이트 정책**: DC인사이드 robots.txt는 일반 봇을 허용하지만 AI 학습 크롤러는 차단한다.
  이 파이프라인은 학습이 아니라 분석 입력용이지만, 외부 LLM에 원문을 보내기 전에 이용약관을
  확인해야 한다.
- **Google News 100건 상한**: `when:1h` 검색도 매 window 100건 상한에 닿는다. 표본임을
  유지하되 `requests_hitting_100_result_cap`을 계속 기록한다.
- **재확정·보존**: 확정본은 재실행 시 덮어쓰며 revision 필드가 아직 없다. raw 보존(48시간)을
  DAG에 연결하기 전에 재확정 정책을 먼저 정해야 한다.

## 관련 문서

- [2026 current 전환 계획](../planning/current-data-2026-migration.md)
- [Raw ingestion 설계](raw-ingestion-design.md)
- [TextEvent v1](../architecture/data-contract.md)
- [Historical 2012 기준선](../historical/README.md)
- [Jev 분류 분리와 Luna 비용 절감 계획](../planning/jev-llm-cost-optimization.md)
