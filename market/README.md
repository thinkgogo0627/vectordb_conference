# market/: 업비트 + 미국 주식 실시간 파이프라인

설계는 [docs/design/market-reco.md](../docs/design/market-reco.md)에 있다. 기능 1은 지금 비슷한 종목을 찾고, 기능 2는 과거 움직임과 비교한다. 기능 3은 관심 종목과 최근 조회 이력으로 추천한다.

## 기능 2 · 희귀도와 과거 사례

화면에서 **과거 사례**를 선택하거나 종목 상세에서 **얼마나 드문가 보기**를 누른다.
미국 주식과 코인을 나눠 각각 최근 30일 이내의 60분 창을 10분 간격으로 비교한다. 비교에 사용한 실제 기간과 구간 수를 같이 표시한다.
과거 벡터는 같은 Qdrant 서버의 `market_history_crypto`, `market_history_us`에 보관한다.
희귀도는 열 번째 이웃의 거리와 하루 한 번 뽑는 최대 2,000개 표본의 거리 분포로 추정한다.
기준에 들어온 사례 수와 거리순으로 표시하는 최대 10개 구간은 다를 수 있다.

```bash
docker compose -f docker-compose.exp.yml --profile shadow up -d qdrant
python -m market.rarity build    # 최초 구축. 이전 버전의 rarity.npz가 있으면 대신 python -m market.rarity migrate
python -m market.dev             # 별도 희귀도 프로세스 포함
curl http://127.0.0.1:8781/status
curl 'http://127.0.0.1:8781/rarity?symbol=KRW-BTC&at=auto'
```

단독 실행은 `python -m market.rarity`다. `data/market/rarity-state.json`에는 종목 목록, 시각별 개수, 표본 거리와 갱신 시각만 둔다.
상태 파일이 없으면 PostgreSQL에서 자동 구축한다. 기존 파일 이관은 첫 기동 전에 한다. `build`와 `migrate`는 전용 컬렉션을 다시 채우므로 서비스와 동시에 실행하지 않는다.
10분마다 최근 2시간과 중단 중 밀린 구간을 재계산한다. 더 오래된 정정이나 평소 값 변경은 전체 재계산 후 프로세스를 다시 시작해야 반영된다.
시각 필터로 겹치는 창을 제외한 뒤 Qdrant에서 먼저 256개를 조회한다. HNSW를 사용할 수 있으며 근사 검색에서는 일부 이웃이 빠질 수 있다.
같은 종목의 시간 중복을 제외하고 201개가 확인되면 ‘200번 넘게’로 표시한다. 그보다 적으면 Qdrant 정확 검색으로 바꾸고 필요할 때만 후보 수를 늘린다.
차트에 쓸 벡터는 표시할 사례와 그 다음 구간만 별도로 읽는다. Qdrant가 중단되면 과거 사례 조회도 중단된다.
서버 반영은 [배포 안내 10절](../deploy/README.md)을 따른다.

## 수집기

| 모듈 | 원천 | Kafka 토픽 (키 = 종목) |
|---|---|---|
| `upbit_collector` | 업비트 WebSocket, 원화 마켓 전 종목 체결 (키 불필요) | `raw.upbit.trade` |
| `alpaca_collector` | Alpaca IEX WebSocket. 1분봉·1분봉 정정·거래 상태는 전 종목(`*`), 체결은 `--trades`로 최대 30종목 | `raw.alpaca.bar`, `raw.alpaca.bar_update`, `raw.alpaca.status`, `raw.alpaca.trade`, `raw.alpaca.trade_fix` |
| (공통) | 연결, 끊김, 구독 응답, 오류 | `raw.collector.events` |

- 메시지 값은 `{"src", "recv_ts"(호스트 epoch ms), "data"(원천 메시지 그대로)}`이다. 가공은 다음 단계(② 1분봉 정규화)에서 한다.
- 끊기면 1초부터 두 배씩, 최대 60초까지 기다렸다 다시 연결한다. 데이터를 받은 연결이 끊기면 1초부터 다시 센다.
- 인증 실패(401·402·404·409)는 재시도하지 않고 멈춘다.
- Alpaca 키는 `.env`에서 이름에 `ALPACA`(또는 `APCA`)와 `KEY`/`ID`·`SECRET`이 들어간 항목을 찾는다. 키 하나당 연결은 1개라, 수집기도 한 번에 하나만 띄운다.

```bash
# Kafka (저장소 .env의 키 이름에 공백이 있어 compose가 읽지 못하므로 빈 env 파일을 준다)
docker compose --env-file <빈 파일> -f docker-compose.exp.yml up -d --wait kafka

python -m market.upbit_collector
python -m market.alpaca_collector --trades AAPL,NVDA,TSLA,COIN,MSTR,SPY,QQQ
python -m market.peek                    # 토픽별 건수, 종목 수, 수신 지연, 예시

# Kafka 없이 확인: data/market/raw/*.jsonl
python -m market.upbit_collector --sink jsonl --seconds 60
python -m market.alpaca_collector --test --sink jsonl --seconds 90     # 테스트 스트림 (FAKEPACA, 24시간)
```

`peek`의 수신 지연(수신 − 원천 시각)에는 호스트 시계 오차가 그대로 섞인다. 1분봉은 봉 확정 시각(시작 + 60초)을 기준으로 잰다.

## 1분봉 정규화 (`bar_builder`)

Kafka `raw.*`에서 읽어 Postgres `bars_1m`·`symbol_status`([schema.sql](schema.sql))에 쓴다.

| 원천 | 처리 |
|---|---|
| 업비트 체결 | 체결 시각 기준 1분봉으로 묶는다(`bars.UpbitMinuteBars`).<br>· 워터마크가 봉 끝 + 5초를 지나면 확정한다.<br>· 늦게 온 체결은 확정한 봉을 다시 계산한다(10분까지).<br>· 같은 체결(`sequential_id`)은 한 번만 센다. |
| Alpaca 1분봉·정정 | 형식만 바꿔 그대로 쓴다. 정정이 오면 같은 행의 값과 `revision`이 바뀐다. |
| Alpaca 거래 상태 | 종목마다 최신 상태 한 행 |

**재처리 안전성**
- 오프셋을 커밋하지 않는다. 시작할 때 소스마다 "DB의 마지막 봉 − 3분" 지점으로 되감아 읽는다. DB가 비어 있으면 처음부터 읽는다.
- 쓰기는 값이 실제로 바뀔 때만, 그리고 수신 시각이 저장된 값 이후일 때만 반영한다.
- 그래서 같은 데이터를 몇 번 다시 읽어도 결과가 같다.

**일부만 본 봉은 쓰지 않는다**
- 업비트 수집기는 (재)연결할 때마다 `raw.upbit.trade`에 세션 시작 표지를 넣는다. 토픽이 1파티션이라 체결과 순서가 섞이지 않는다.
- bar_builder는 이 표지를 보면 끊기기 전에 열려 있던 봉을 버리고, 다시 연결된 뒤 첫 분도 버린다.
- 가장 최근 메시지가 10초보다 오래됐으면 워터마크를 멈춘다. 수집기가 멈출 때 열려 있던 분을 확정하지 않기 위해서다.

```bash
docker compose --env-file <빈 파일> -f docker-compose.exp.yml up -d --wait postgres kafka
python -m market.bar_builder
python -m market.verify_upbit --since 2026-11-24T16:35:00Z --until 2026-11-24T16:38:00Z   # 업비트 공식 1분봉과 대조
```

접속 주소는 `MARKET_PG_DSN`, `MARKET_KAFKA` 환경변수로 바꾼다 (기본: 로컬 docker-compose.exp.yml).

## 상태 벡터와 기능 1 "지금 비슷한 종목" (`features`, `backfill`, `cdc`, `vector_worker`)

| 모듈 | 하는 일 |
|---|---|
| `features.py` | 1분봉 → 60분 창의 5분 묶음 12개 → 30차원 벡터 (가격 12, 거래량 12, 요약 6). 거래 부족·정규장 밖·종목 목록 밖이면 벡터를 만들지 않는다 (설계 4절) |
| `backfill.py` | 과거 1분봉으로 종목별 평소 값(`symbol_ref`: 평소 5분 변동폭, 시간대별 평소 거래량, 5분 묶음 채움 비율)과 오늘의 종목 목록(채움 80% 이상)을 만들고, 목록 종목의 1분봉을 `bars_1m`에 넣는다 (이미 있는 행은 그대로 둔다) |
| `pairs.py` | 같은 기초자산 쌍(`symbol_pair`). 기본은 상품군 목록 `same_underlying_manual.json`, 목록 밖은 미국 정규장 5분 수익률 \|corr\| ≥ 0.98만 자동. 0.85 이상인데 목록에 없는 쌍은 검토 후보로 출력. 기능 1이 결과에서 접는다 (BTC ↔ IBIT, NVDA ↔ NVDL) |
| `cdc.py` | Debezium 커넥터 `market-bars` (`bars_1m` → `market.public.bars_1m`, poll 50ms) |
| `vector_worker.py` | CDC를 받아 종목별 최근 80분 1분봉을 유지하고, 소스별로 분이 넘어가면 전 종목 벡터를 다시 계산해 현재 상태 인덱스(Flat)를 바꾼다. 지난 분의 정정이 오면 그 종목만 다시 계산한다. HTTP `/similar`, `/status` |
| `similar.py` | 조회 명령 |

```bash
python -m market.backfill upbit --days 7 --top 150     # 업비트: 24시간 거래대금 상위 150종목, 7일
python -m market.backfill alpaca --days 20             # 미국: 상장 전 종목, 직전 20거래일 IEX (약 1시간)
python -m market.backfill upbit-gap --hours 2          # 실시간 수집 시작 전 빈 구간 메우기 (평소 값은 그대로)
python -m market.pairs build                           # 같은 기초자산 쌍과 평소 짝 (벡터 워커 시작 전, 과거 데이터를 넣은 뒤)
python -m market.pairs show KRW-BTC                    # 한 종목의 짝과 상관
python -m market.cdc register                          # 과거 데이터를 다 넣은 뒤에 등록 (넣는 중에 등록하면 수백만 행이 CDC로 흐른다)
python -m market.vector_worker
python -m market.similar KRW-BTC                       # 지금 BTC와 비슷하게 움직이는 종목 top-10 (같은 기초자산은 접음)
python -m market.similar KRW-BTC --no-fold             # 접지 않고 그대로
python -m market.similar NVDA --scope crypto
python -m market.similar                               # 상태: 인덱스 종목 수, 제외 이유별 수, 지연
```

미국 주식 벡터는 창이 정규장 안에 있어야 해서 장 시작 60분 뒤(한국 시간 겨울 00:30)부터 나온다.

## 기능 3 "관심 종목 추천"과 화면 (`names`, `session_worker`, `api`, `web/`)

```
화면(web/) ─ 조회·관심 추가/해제 → api ─→ Kafka user.events → session_worker → Postgres user_event, user_watch
화면 ← 추천 ← api (관심 종목을 DB에서 읽음) ← vector_worker /recommend
```

| 모듈 | 하는 일 |
|---|---|
| `names.py` | 종목 이름(`symbol_name`). 업비트 한글 이름, Alpaca 회사 이름 |
| `session_worker.py` | `user.events`를 읽어 기록(`user_event`)과 지금 관심 종목(`user_watch`)을 한 트랜잭션으로 쓴다. 같은 이벤트를 다시 읽어도 결과가 같다. 한 번에 하나만 띄운다 |
| `vector_worker.py` `/recommend` | 관심 종목 중 하나와 가장 가까운 종목을 이유(`because`)와 함께 준다. 관심 종목, 그와 같은 기초자산, 24시간 안에 본 종목은 뺀다. 한 관심 종목이 결과를 다 차지하지 못하게 개수를 제한한다 |
| `api.py` | 화면과 JSON API (8790). 접근 제한은 파일 맨 위 설명을 본다 |
| `web/` | 화면. 빌드 없이 그대로 배포한다. `index.html`(뼈대와 메뉴), `style.css`, `js/`(기능별 파일. `common.js`는 모두 같이 쓴다) |
| `dev.py` | 내 PC에서 코인만으로 전체를 켠다 (`CONTRIBUTING.md`) |

```bash
python -m market.names                # 한 번 (종목 목록을 바꿨으면 다시)
python -m market.session_worker
python -m market.api                  # http://localhost:8790  (수집기, bar_builder, vector_worker가 켜져 있어야 한다)
```

- 시점(`at`): 미국 장이 닫혀 있고 미국 주식이 끼어 있으면 마지막 정규장의 끝 60분(`close`)으로, 아니면 지금(`now`)으로 비교한다.
  명령으로는 `python -m market.similar NVDA --close`.
- 첫 화면의 대표 종목·분야와 미국 주식 한글 이름: `market/featured.json`(사람이 고르고 고친다). 고친 뒤 `market.api`를 재시작한다.
  '크게 움직인 미국 주식'은 이 목록의 종목에서만 고른다.
- 평소 짝 표시: `pairs build`가 최근 20거래일 상관 상위 50개를 `symbol_usual`에 저장한다. 검색·추천 결과의 `usual_rank`가 순위면
  "평소에도 유사", null이면 "이번 1시간만 유사"이다. 다시 만든 뒤에는 벡터 워커를 재시작한다.
- 테마 ETF와의 차이 평가: `python -m market.eval_theme` (약 15분). 결과는 `docs/results/market_theme/result.json`, 해석은 worklog 2026-12-12.
- 이벤트 종류: `view`(종목을 열었다), `watch_add`, `watch_remove`, `rec_reflected`(관심 종목을 바꾼 뒤 추천에 반영되기까지 화면이 잰 시간, `meta.ms`).
- `surface`는 어디서 눌렀는지(검색, 비슷한 종목, 추천 …), `origin`은 사람(`human`)인지 가상 사용자(`sim`)인지다.
- 로컬에서는 `alpaca_collector`를 켜지 않는다. 키 하나에 연결이 1개라 서버 수집이 끊긴다.

## Qdrant 검색과 동기화

유사 종목과 관심·최근 조회 추천은 Qdrant의 Euclid 정확 검색을 사용한다. 같은 기초자산 접기와
관심 종목별 추천 상한을 유지하기 위해 전체 후보의 거리를 가져와 기존 워커에서 정렬·필터링한다.
종목 목록, 기준 시각 또는 벡터 지문이 워커와 다르면 해당 요청은 NumPy로 처리한다.
연결 장애 시 3초 동안 NumPy를 사용하고 다음 요청에서 다시 시도한다.
워커의 `/status`에서 `stats.search_qdrant`, `search_numpy`, `search_fallback_*` 누계를 확인할 수 있다.

`market.dev`는 동기화 프로세스까지 실행한다. Compose가 로컬 .env를 읽지 못하면
PowerShell에서 먼저 `$env:COMPOSE_DISABLE_ENV_FILE = '1'`을 설정한다.

```bash
docker compose -f docker-compose.exp.yml up -d qdrant
python -m market.dev
```

- 단독 실행 시 `python -m market.vector_worker`와 별도 터미널의 `python -m market.qdrant_sync`를 함께 사용한다.
  동기화 명령에 `--once`를 붙이면 한 번만 실행한다. `MARKET_SEARCH=numpy`로 dev를 시작하면 복제기와 Qdrant 검색을 끈다.
- **전용 컬렉션만 사용한다.** `market_now`, `market_close`에서 각 워커 스냅샷에 없는 포인트는 삭제한다.
  기본 주소는 `http://127.0.0.1:6333`이고 `MARKET_QDRANT_URL`로 바꾼다. 복제기는 한 개만 실행한다.
- 1초마다 변경 번호를 확인한다. 같은 분의 정정도 포함한다. 초기화 전이나 마감 자료가 없을 때는 해당 컬렉션을 건드리지 않는다.
  준비된 스냅샷의 유효 종목이 0개가 되면 그 컬렉션을 비운다.
- 변경된 포인트를 256개씩 쓰고 빠진 ID를 삭제한다. 여러 배치는 하나의 트랜잭션이 아니며 중간 변경 이력은 보존하지 않는다.
  실패 시 1~30초 간격으로 재시도한다. 시작, 워커 재시작, 쓰기 실패 후 또는 10분마다 저장된 값과 다시 대조한다.
- 중단은 복제기를 종료한 뒤 `docker compose -f docker-compose.exp.yml stop qdrant`로 한다. 데이터는 이름 있는 볼륨에 남는다.
- 실제 Qdrant 테스트는 로컬 테스트 인스턴스의 포트를 `MARKET_TEST_QDRANT_PORT`에 지정하고
  `python -m pytest -q tests/test_market_qdrant.py`를 실행한다. 임의 이름의 테스트 컬렉션만 생성하고 정리한다.
