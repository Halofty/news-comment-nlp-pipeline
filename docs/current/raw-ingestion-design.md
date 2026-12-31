# Current raw ingestion 설계

## 1. 결정 사항

2026 current 파이프라인의 MVP는 한국어 Google News `economy` 검색과 DC인사이드
`economy`·`immovables` 갤러리를 당일 여러 번 함께 수집한다(2026-11-11 Reddit에서 전환,
이전 설계는 `archive/current-2026-reddit` 브랜치).
날짜가 바뀐 직후 마지막 catch-up 수집을 수행하고, 전날 `event_time` partition을 확정한
다음 기존 Kafka → Spark → MinIO → LLM → PostgreSQL 경로를 실행한다.

초기 기준 timezone은 `Asia/Seoul`이다. 원본의 시각은 timezone을 보존해 UTC로
정규화하고, 일별 분석 partition만 KST 달력 날짜로 계산한다.

## 2. Airflow 실행 구성

### Raw ingestion DAG

| 항목 | 값 |
|---|---|
| DAG ID | `current_raw_ingestion` |
| schedule | `5,35 * * * *` |
| timezone | `Asia/Seoul` |
| 대상 | 한국어 Google News economy와 DC인사이드 갤러리 |
| 처리 범위 | source별 마지막 성공 cursor 이후부터 현재 실행 경계 전까지 |
| 결과 | immutable raw snapshot, TextEvent staging, collection manifest, cursor |
| 후처리 | 오늘 KST 날짜의 provisional 갱신(`trigger_rule=all_done`) |
| LLM 실행 | 하지 않음 |
| source_mode | 자동 실행은 `CURRENT_SOURCE_MODE`(기본 `live`) |

30분마다 실행하되 실패한 interval은 cursor를 전진시키지 않는다. 다음 성공 실행이 같은
구간부터 다시 수집하므로 중간 실패가 데이터 공백으로 바뀌지 않게 한다.

### Daily finalization DAG

| 항목 | 값 |
|---|---|
| DAG ID | `current_daily_pipeline` |
| schedule | `10 0 * * *` |
| timezone | `Asia/Seoul` |
| 자동 실행 대상 | `data_interval_end` 기준 전날 KST 날짜 |
| 수동 실행 대상 | 사용자가 입력한 `start_date`~`end_date` |
| 처리 방식 | 범위를 날짜별 mapped task로 확장 |

00:10 실행은 다음 순서를 따른다.

1. 전날 00:00부터 당일 00:00 KST까지 source별 cursor가 도달했는지 확인한다.
2. 도달하지 않았다면 00:00 경계까지만 마지막 catch-up 수집을 실행한다.
3. 전날 partition의 manifest를 `finalized`로 기록한다.
4. finalized partition을 기존 Kafka bounded batch 이후 경로로 처리한다.

00:10은 “날짜 변경 직후” 처리하면서 00:00에 raw ingestion과 finalization이 동시에
경쟁하지 않게 하기 위한 초기값이다. 실제 수집 지연 지표를 확인한 뒤 조정한다.

## 3. 자동·수동 날짜 결정

날짜 결정은 다음 우선순위를 사용한다.

| Run 종류 | start/end가 입력됨 | 대상 |
|---|:---:|---|
| Scheduled | 무관 | Airflow interval 기준 전날 1일 |
| Manual | 예 | 입력한 inclusive 범위 |
| Manual | 아니오 | 실행 시각 기준 전날 1일 |

Scheduled Run에서 wall clock의 `date.today()`를 직접 사용하지 않는다. Airflow의
`data_interval_end`를 KST로 변환해 재실행과 backfill에서도 같은 날짜가 계산되게 한다.

## 4. raw 저장 구조

로컬 경로와 MinIO object key는 같은 partition 의미를 사용한다.

```text
raw/current/
├── google-news/
│   └── collected_date=2026-09-23/
│       └── window_start=2026-09-23T143500+0900/
│           ├── response.xml
│           ├── events.jsonl
│           └── manifest.json
└── community/
    └── provider=dcinside/
        └── collected_date=2026-09-23/
            └── window_start=2026-09-23T143500+0900/
                ├── response.jsonl
                ├── events.jsonl
                └── manifest.json
```

`collected_date`는 수집 작업의 날짜이고 분석 partition은 `event_time`을 KST로 변환해
별도로 만든다. 자정 경계를 지난 API 응답 한 건에 전날과 당일 이벤트가 함께 있어도
올바른 분석 날짜로 나뉘어야 한다.

## 5. manifest와 cursor

각 수집 window는 최소한 다음 정보를 남긴다.

```json
{
  "source": "google_news",
  "window_start": "2026-09-23T14:35:00+09:00",
  "window_end": "2026-09-23T15:05:00+09:00",
  "requested": 4,
  "received": 187,
  "normalized": 181,
  "duplicate_in_window": 6,
  "rejected": 0,
  "cursor_before": "...",
  "cursor_after": "...",
  "status": "complete"
}
```

- cursor는 source별로 분리한다.
- raw와 manifest 업로드가 모두 성공한 뒤에만 cursor를 갱신한다.
- 같은 window 재실행은 안정적인 event ID와 object key로 멱등 처리한다.
- API가 cursor를 제공하지 않으면 시간 overlap을 두고 재조회한 뒤 event ID로 dedup한다.

## 6. Google News 수집 규칙

- 같은 30분 ingestion Run에서 `economy` 대주제와 Stock-Lab 한국 업종 책상 묶음 10개(`desk_kr_*`, 2026-12-24~)를 수집한다.
- 한국어 검색(`hl=ko`, `gl=KR`)을 쓴다. `economy`는 keyword `경제`·`증시`·`금리`·`물가`다. 책상 묶음의 keyword는
  `collectors/current/google_news.py`의 `TOPIC_GROUPS`에 있다(예: `desk_kr_semis` = 반도체 · HBM · 파운드리 · D램 · 낸드).
- 여러 묶음이 같은 기사를 돌려주면 event는 하나다. `google_news_topic_group`에 묶음을 쉼표로 모두 적는다(`economy,desk_kr_semis`).
  서로 다른 window에서 찾은 묶음도 일별 확정에서 합친다.
- **LLM 일별 분석은 `economy` 묶음만 읽는다**(`group_daily`가 태그로 고른다). 책상 묶음은 Stock-Lab의 종목별 제목 언급 수
  (`stock_lab.altdata`의 `news_count`)에만 쓰여서 LLM 비용이 늘지 않는다. 요청은 30분마다 1개에서 11개로 는다(요청 사이 1초).
- 책상 묶음의 요청이 막히거나 깨지면(429 등) 그 묶음만 건너뛰고 manifest `failed_groups`에 적는다. `economy`가 실패하면
  지금처럼 window 전체가 실패한다. 그래서 책상 묶음 때문에 기존 수집이 멈추지 않는다.
- `after:`/`before:` 날짜는 `hl=ko`에서도 US Pacific 날짜로 해석된다(2026-11-11 확인:
  `after:2026-11-09`가 KST 11-09 17:00~11-10 17:00을 반환). 따라서 window와 겹치는
  Pacific 날짜를 모두 조회하고, KST 날짜 필터는 확정 단계에서 적용한다.
- window 시작이 현재로부터 48시간 이내면 `when:Nh` 최근 검색을 쓴다. 날짜 검색은 하루
  100건 상한이라 표본이 매우 작지만(2026-09-27 실데이터 고유 20건), `when:1h`는 한 시간에
  100건을 돌려준다. manifest `query_mode`에 어느 방식인지 기록한다.
- URL을 기본 식별자로 사용하고 제목·publisher·게시 시각도 함께 보존한다.
- 요청별 반환 건수와 100건 상한 도달 여부를 manifest에 기록한다.
- RSS pubDate가 없거나 파싱되지 않는 항목은 원본에 남기고 정규화 실패로 집계한다.
- RSS 검색은 완전한 뉴스 원장이 아니므로 `complete`는 검색 결과 전체 확보가 아니라
  정의한 수집 window가 오류 없이 실행되었다는 뜻이다.

## 7. DC인사이드 수집 규칙

- 목록 `/board/lists/?id={gallery}&page={n}`을 1페이지부터 읽어 window 시작보다 오래된
  글이 나올 때까지 내려간다(갤러리당 최대 50페이지, 연속된 누락 구간은 한 window로 합쳐 한 번만 내려감). 끝까지 못 내려가면 `partial`이고
  cursor를 전진시키지 않는다.
- 목록의 `gall_date` title(KST, offset 없음)을 게시 시각으로 쓰고, window 안의 글만
  본문 `/board/view/?id={gallery}&no={no}`을 읽는다. 공지(`us-post`가 아닌 행)는 제외한다.
- 매 window마다 robots.txt를 읽어 `User-agent: *` 그룹을 longest-match로 판정한다.
  막힌 갤러리를 설정하면 수집을 실패시키고, 막힌 개별 게시글은 건너뛰며
  `robots_skipped_posts`로 기록한다.
- 닉네임·사용자 id·IP 열은 파싱하지 않는다. raw에는 갤러리·번호·제목·본문·시각·조회수·
  추천수·댓글수만 남긴다.
- event는 `source_name=dcinside`, `source_type=comment`, `community=갤러리 id`,
  `engagement=추천수`, `language=ko`다.
- 요청마다 1초 간격, 식별 가능한 User-Agent(`news-comment-nlp-pipeline/0.3`)를 쓴다.
- 지난 날짜도 목록 페이지를 거슬러 올라가 catch-up할 수 있다. 다만 활동이 많은 갤러리는
  50페이지 안에 window에 닿지 못하면 `partial`로 남아 확정이 막힌다(fail-closed).

## 7-1. 당일 provisional

- `current_raw_ingestion`의 각 실행 끝에서 window 종료 시각의 KST 날짜를 다시 빌드한다.
- complete manifest만 읽고 completeness gate는 적용하지 않는다. 빌드 시각 이후 이벤트는
  제외한다.
- `data/provisional/current/date=YYYY-MM-DD/{events.jsonl,manifest.json}`에 덮어쓰며
  MinIO에는 게시하지 않는다. source별 `collected_until`을 manifest에 남긴다.
- 같은 날짜가 확정되면 provisional 디렉터리를 삭제한다.

## 8. 일별 확정 조건

다음 조건을 모두 만족해야 전날 partition을 `finalized`로 기록한다.

- Google News와 DC인사이드의 cursor가 날짜 종료 경계 이상에 도달
- 예정된 ingestion window의 성공 또는 catch-up 대체 기록 존재
- raw snapshot과 manifest가 MinIO에 존재하고 checksum 검증 통과
- TextEvent staging의 입력·정규화·거부 건수 회계 일치
- source별 건수가 0이면 정상적인 0건인지 수집 실패인지 구분됨

조건을 만족하지 못하면 downstream task를 실행하지 않고 실패 알림을 보낸다. 일부
source만 조용히 제외한 채 일별 분석을 성공 처리하지 않는다.

예외(2026-12-29 결정): DC인사이드가 robots.txt나 갤러리 목록에 403을 주면 접근 거부로 보고 그날은 뉴스만으로
확정한다. LLM 분석은 뉴스만 쓰기 때문이다. 그날 일부만 모은 DC 글도 넣지 않고, 확정 manifest의
`unavailable_sources`에 이유를 남긴다. 개별 글의 403, 5xx, 부분 수집은 지금처럼 확정을 막는다.

2026-12-31부터는 DC 수집을 꺼서(`DCINSIDE_ENABLED = False`) 요청 없이 같은 방식으로 확정한다.

- 판정 시점은 확정 실행이 빈 구간을 다시 받을 때다. 그때 403이면, 그 날짜에 이미 모은 글이나 `partial` window가
  있어도 뉴스만으로 확정한다. 모은 글은 raw에 남는다.
- 뉴스만으로 확정할 때마다 DC cursor를 그날 끝으로 옮긴다. 접근이 풀린 뒤 첫 window가 차단 기간 전체가 되는 것을
  줄이기 위해서다.
- 남은 한계: 확정 없이 약 2일 이상 밀린 상태에서 접근이 풀리면 첫 window가 50페이지를 넘어 `partial`로 남고 확정이
  막힌다. 저절로 풀리지 않고 이후 날짜도 막히므로, DC cursor를 옮기고 그 `partial` manifest를 직접 정리해야 한다.
  뉴스만으로 확정한 날을 며칠 뒤 DC까지 넣어 재확정할 때도 같다(기존 확정본은 유지된다).

## 9. 색인 지연과 수정 데이터

00:10 결과는 초기 확정본이다. Google News 색인 지연이나 커뮤니티 수정·삭제를 반영할
필요가 있으면 후속 단계에서 같은 날짜를 재수집하고 `revised` revision으로 저장한다.
초기 구현에서는 자동 재분석까지 포함하지 않지만 manifest에 revision과 finalization
시각을 두어 확장 가능하게 한다.

## 10. 구현 순서

1. 공통 `CollectionWindow`, `CollectionManifest`, cursor store 계약 — 완료
2. Google News window collector와 fixture 테스트 — 완료
3. ~~Reddit API 인증 adapter~~ → DC인사이드 갤러리 collector와 fixture — 완료(2026-11-11)
4. DC인사이드 목록 pagination·robots.txt·부분 수집 테스트 — 완료
5. MinIO raw publisher와 cursor 원자적 갱신 — 완료, 실제 MinIO에 upload 확인(2026-09-27 shadow run)
6. `current_raw_ingestion` DAG — 완료, Airflow import 오류 없음
7. daily finalization의 raw completeness gate — 완료
8. 기존 end-to-end DAG의 Kafka 이후 경로 연결 — 완료(아래 2026-09-27 실행 기록 참고)
9. scheduled·manual 날짜 결정 테스트 — 완료
10. 실제 하루 live 수집 후 전날 1일 finalization 검증 — 필요. 2026-11-11에 두 source의
    실제 30분 window 수집만 확인했고, live 자동 실행 하루는 아직 돌리지 않았다.
11. 당일 provisional 빌드와 확정 시 교체 — 코드·테스트 완료

현재 `current_daily_pipeline`은 매일 00:10 KST 또는 수동 날짜 범위로 실행되어 두
source cursor, complete manifest, events 파일과 checksum을 검사한 뒤
`data/finalized/current/date=YYYY-MM-DD/`에 고유 `TextEvent v1`과 확정 manifest를
원자적으로 기록하고, 그 결과를 기존 Kafka bounded batch → Spark → MinIO → LLM 경로로
그대로 흘려보낸다(`orchestration/current_processing.py`가 historical과 동일한
`orchestration.spark_batch.prepare_kafka_run_config`를 재사용). 확정 요약을
기록한 뒤 `submit_validate_store_llm`이 OpenAI Batch 제출·검증·PostgreSQL 저장을 수행한다.
scheduled live 실행은 자동 제출하고 수동 실행은 `submit=true`일 때만 제출한다. 재시도는
`batch-state.json`의 Batch를 이어받아 중복 제출하지 않는다. 결과 검증에 실패한 날은 같은
Batch를 다시 읽을 뿐이므로, 새로 분석하려면 그 날짜를 `submit=true`로 새로 실행한다.

### 2026-09-27 실제 검증 기록

> 아래는 Reddit 버전 시점의 기록이다. 이후 점검에서 이 날짜의 실제 뉴스 20건이 모두
> KST 16시 이후였음을 확인했다(Pacific 날짜 해석 문제, 6절에서 수정).

실제 docker compose 스택(Kafka, Spark, MinIO, Postgres, Airflow)을 띄우고
`current_daily_pipeline`을 `source_mode=shadow`(Google News 실 RSS + Reddit
fixture), `submit=false`로 2026-09-27 하루에 대해 수동 트리거해 검증했다.

- Google News: 48개 30분 window 전부 실제 `https://news.google.com/rss/search`
  호출, 960행 수집(일부 window는 100건 상한 도달을 manifest에 기록)
- 최종 확정: 입력 1,152행(뉴스 960 + Reddit fixture 192) → 고유 212행, 중복 제거 정상 동작
- Kafka 발행 212행 → Spark 처리 → MinIO에 실제 object 10개 upload(총 70,325 bytes) →
  LLM dry-run preflight 생성(`submission_status: "dry_run"`, 실제 OpenAI 호출 없음)
- 모든 task `success`로 종료(재시도 없이)
- 같은 날짜를 이미 `fixture` 모드로 한 번 채운 뒤 `shadow`로 재실행하면, window별
  cursor/manifest가 이미 `complete`라 재수집하지 않고 기존 fixture 결과를 그대로
  씀 — source_mode는 날짜의 각 30분 window에 최초 1회만 적용된다는 뜻이라, 진짜
  shadow 검증을 하려면 아직 손대지 않은 날짜를 골라야 한다.
- 이 검증 과정에서 실제 버그 하나를 발견해 수정: 수동 트리거(날짜 지정)가
  `KeyError: 'data_interval_end'`로 매번 실패하고 있었다. Airflow 3의 manual
  DagRun은 `data_interval_end`를 context에 아예 넣지 않는데, DAG의
  `resolve_dates()`가 `context["data_interval_end"]`로 무조건 접근해서 죽는
  구조였다. `orchestration/current_daily.py`의 `resolve_analysis_dates()`를
  "manual + 명시적 start/end"일 때는 `data_interval_end`를 아예 보지 않도록
  재구성하고, DAG 쪽은 `context.get("data_interval_end")`로 바꿔 고쳤다. 회귀
  테스트 2건을 `tests/test_current_daily_finalization.py`에 추가.
- 대시보드 "Current 2026" 뷰도 이 실행 결과를 정상적으로 읽어 표시함을 브라우저로
  직접 확인(`serving/dashboard.py`, `serving/snapshot.load_current_run_summaries`).

Reddit 실 API 인증과 실 하루 수집은 여전히 남아 있다(fixture로 shadow/fixture 모드
모두 대체). Airflow 스케줄(00:10 KST cron)도 실제로 자동 발화해 같은 체인이 성공하는
것을 확인했지만, Slack 실패 알림 경로는 이 DAG에서 직접 재현하지 않았다 —
`orchestration/error_notifications.notify_task_failure`를 historical DAG와 동일하게
`on_failure_callback`으로만 연결해두었고, 그 함수 자체의 실제 Slack 전달은 historical
파이프라인에서 이미 라이브로 검증된 것과 같은 코드다.

### `current_raw_ingestion` DAG의 두 가지 실제 버그와 수정

같은 docker compose 스택으로 `current_raw_ingestion`(매시 05분·35분 cron)도 scheduled·
manual(명시 window)·manual(window 없음) 세 경로 전부 실제로 트리거해 검증하다가, 이
DAG에만 있는 버그를 두 개 더 발견해 고쳤다. 둘 다 `dags/current_raw_ingestion.py`
안에서만 인라인으로 존재하던(단위 테스트가 없던) 로직이었다.

1. **Airflow 3의 zero-width data_interval.** 이 DAG의 `schedule="5,35 * * * *"`처럼
   순수 cron 문자열은 Airflow 3의 기본 `CronTriggerTimetable`로 해석되어,
   `data_interval_start == data_interval_end == trigger 시각`이 된다(예전
   `CronDataIntervalTimetable`의 "이전 실행~이번 실행" 구간 개념이 아니다). 기존 코드는
   `CollectionWindow(data_interval_start, data_interval_end)`로 window를 만들었는데
   둘이 같은 값이라 `end must be after start`로 매번 실패했다.
2. **pendulum + `zoneinfo.ZoneInfo` 뺄셈 버그.** 1번을 고치며
   `data_interval_end.astimezone(KST) - timedelta(minutes=30)`로 30분 window를
   직접 계산하도록 바꿨는데, Airflow가 넘겨주는 `pendulum.DateTime`을
   (`zoneinfo.ZoneInfo`인) `KST`로 `astimezone`한 뒤 표준 `datetime.timedelta`를
   빼면 결과의 tzinfo가 조용히 `None`이 되는 pendulum 쪽 상호운용성 버그를 만났다
   (`start must include a timezone`). `datetime.fromisoformat(value.isoformat())`로
   순수 표준 `datetime`으로 한 번 왕복시킨 뒤 빼는 방식으로 피해갔다.

두 수정 모두 `orchestration/current_ingestion.py`의 새 `resolve_collection_window()`
함수로 추출해 `tests/test_current_ingestion_orchestration.py`에 회귀 테스트를
추가했고(manual 명시 window 우선, zero-width interval에서 고정폭 window 도출, window
없는 manual 트리거는 명확한 에러), 3가지 실행 경로(scheduled, manual+explicit window,
manual without window) 전부 실제 컨테이너에서 `success`로 재검증했다.
