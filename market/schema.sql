-- ② 1분봉 정규화의 출력 = 원본 DB (설계 3절 ③). market.bar_builder가 시작할 때 만든다.

-- 두 소스의 1분봉을 같은 형식으로. 체결이 없는 분은 행이 없다 (Alpaca와 같은 규칙).
CREATE TABLE IF NOT EXISTS bars_1m (
    source       TEXT        NOT NULL,             -- 'upbit' | 'alpaca'
    symbol       TEXT        NOT NULL,             -- 'KRW-BTC' | 'AAPL'
    minute_ts    TIMESTAMPTZ NOT NULL,             -- 봉 시작 시각 (UTC). 봉 확정 = minute_ts + 1분
    asset_class  TEXT        NOT NULL,             -- 'crypto' | 'us_equity'
    o DOUBLE PRECISION NOT NULL, h DOUBLE PRECISION NOT NULL,
    l DOUBLE PRECISION NOT NULL, c DOUBLE PRECISION NOT NULL,
    v DOUBLE PRECISION NOT NULL,                   -- 거래량 (업비트: 코인 수량, Alpaca: IEX 주식 수)
    n INTEGER NOT NULL,                            -- 체결 수
    vw DOUBLE PRECISION,                           -- 거래량 가중 평균가
    revision     INTEGER     NOT NULL DEFAULT 0,   -- 값이 실제로 바뀐 횟수 (늦은 체결, 1분봉 정정)
    recv_ts      BIGINT      NOT NULL,             -- 이 값을 만든 마지막 원천 메시지의 수신 시각 (호스트 ms)
    built_ts     BIGINT      NOT NULL,             -- bar_builder가 쓴 시각 (호스트 ms, recv_ts와 같은 시계)
    PRIMARY KEY (source, symbol, minute_ts)
);
CREATE INDEX IF NOT EXISTS bars_1m_minute ON bars_1m (minute_ts);

-- 종목별 평소 값과 오늘의 종목 목록 (market.backfill이 만든다. 설계 4절)
CREATE TABLE IF NOT EXISTS symbol_ref (
    source       TEXT NOT NULL,
    symbol       TEXT NOT NULL,
    asset_class  TEXT NOT NULL,
    asof         TIMESTAMPTZ NOT NULL,           -- 이 시각 이전 데이터로 계산
    n_days       INTEGER NOT NULL,
    sigma5       DOUBLE PRECISION NOT NULL,      -- 평소 5분 로그수익률 크기 (1.4826 × MAD)
    vref         DOUBLE PRECISION[] NOT NULL,    -- 슬롯별 평소 5분 거래량 (미국 30분 슬롯 13개, 코인 UTC 시간 24개)
    fill5        DOUBLE PRECISION NOT NULL,      -- 5분 묶음 중 체결이 있던 비율
    in_universe  BOOLEAN NOT NULL,               -- fill5 >= 0.8
    PRIMARY KEY (source, symbol)
);

-- 같은 기초자산 쌍 (market.pairs가 만든다. 설계 4절). 양방향 저장.
-- 행 = 상품군 목록의 쌍 + 미국 정규장 5분 수익률 |corr| >= 0.8인 쌍. 기능 1은 same인 쌍을 접는다 (BTC ↔ IBIT, NVDA ↔ NVDL).
CREATE TABLE IF NOT EXISTS symbol_pair (
    source_a TEXT NOT NULL, symbol_a TEXT NOT NULL,
    source_b TEXT NOT NULL, symbol_b TEXT NOT NULL,
    corr     DOUBLE PRECISION,                 -- 인버스는 음수. 상관을 못 쟀으면 NULL
    n        INTEGER NOT NULL,                 -- 겹친 5분 수익률 수
    asof     TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (source_a, symbol_a, source_b, symbol_b)
);
ALTER TABLE symbol_pair ALTER COLUMN corr DROP NOT NULL;
ALTER TABLE symbol_pair ADD COLUMN IF NOT EXISTS manual BOOLEAN NOT NULL DEFAULT false;   -- 상품군 목록에 있음
ALTER TABLE symbol_pair ADD COLUMN IF NOT EXISTS same   BOOLEAN NOT NULL DEFAULT false;   -- 같은 기초자산 (목록 또는 |corr| >= 0.98)

-- 평소 짝 (market.pairs가 만든다): 최근 거래일들에 가장 비슷하게 움직인 종목 순위. 같은 기초자산은 뺀다. 한 방향 저장.
CREATE TABLE IF NOT EXISTS symbol_usual (
    source_a TEXT NOT NULL, symbol_a TEXT NOT NULL,
    source_b TEXT NOT NULL, symbol_b TEXT NOT NULL,
    rank     SMALLINT NOT NULL,                -- 1 = 상관이 가장 높음
    corr     DOUBLE PRECISION NOT NULL,
    until    DATE NOT NULL,                    -- 계산에 쓴 마지막 미국 거래일
    PRIMARY KEY (source_a, symbol_a, source_b, symbol_b)
);

-- 거래 정지·재개 (Alpaca statuses). 종목마다 최신 상태 한 행. 이력은 CDC로 남는다.
CREATE TABLE IF NOT EXISTS symbol_status (
    source       TEXT   NOT NULL,
    symbol       TEXT   NOT NULL,
    status_code  TEXT   NOT NULL,                  -- 예: 'H' 정지, 'T' 거래 중
    status_msg   TEXT,
    reason_code  TEXT,
    reason_msg   TEXT,
    status_ts    TIMESTAMPTZ NOT NULL,             -- 원천 시각
    recv_ts      BIGINT NOT NULL,
    built_ts     BIGINT NOT NULL,
    PRIMARY KEY (source, symbol)
);

-- 종목 이름 (market.names가 만든다). 화면 표시와 검색용
CREATE TABLE IF NOT EXISTS symbol_name (
    source TEXT NOT NULL,
    symbol TEXT NOT NULL,
    name   TEXT NOT NULL,                          -- '비트코인' | 'NVIDIA Corporation'
    PRIMARY KEY (source, symbol)
);

-- ⑦ 사용자 이벤트 기록 (기능 3). market.session_worker가 Kafka user.events를 읽어 쓴다.
-- 같은 event_id는 한 번만 들어간다 (Kafka를 다시 읽어도 결과가 같다).
CREATE TABLE IF NOT EXISTS user_event (
    event_id   TEXT   PRIMARY KEY,
    user_id    TEXT   NOT NULL,
    type       TEXT   NOT NULL,                    -- watch_add | watch_remove | view | rec_reflected
    symbol     TEXT   NOT NULL,
    surface    TEXT   NOT NULL,                    -- 어디서 눌렀나: home | search | similar | recommend | watchlist | detail
    origin     TEXT   NOT NULL,                    -- human | sim (가상 사용자)
    meta       JSONB  NOT NULL DEFAULT '{}',
    recv_ts    BIGINT NOT NULL,                    -- API가 받은 시각 (ms)
    applied_ts BIGINT NOT NULL                     -- DB에 반영한 시각 (ms)
);
CREATE INDEX IF NOT EXISTS user_event_user ON user_event (user_id, recv_ts DESC);

-- 지금 관심 종목. user_event의 watch_add/watch_remove를 순서대로 적용한 결과
CREATE TABLE IF NOT EXISTS user_watch (
    user_id  TEXT   NOT NULL,
    symbol   TEXT   NOT NULL,
    added_ts BIGINT NOT NULL,
    PRIMARY KEY (user_id, symbol)
);

-- 앱 사용자. 첫 화면에서 이름을 적으면 market.api가 만든다. user_event·user_watch의 user_id와 같다 (주인의 me는 여기 없다)
CREATE TABLE IF NOT EXISTS app_user (
    user_id    TEXT   PRIMARY KEY,               -- u_<무작위 12자>
    name       TEXT   NOT NULL,                  -- 본인이 적은 이름. 겹칠 수 있다
    created_ts BIGINT NOT NULL
);
