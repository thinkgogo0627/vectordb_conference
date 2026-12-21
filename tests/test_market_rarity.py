"""기능 2. DB 검증은 세션 전용 임시 테이블을 사용한다."""
import os
import threading
import uuid
from urllib.error import HTTPError
from http.server import ThreadingHTTPServer

import numpy as np
import psycopg
import pytest

from market import api, rarity as R
from market.features import DIM, MIN, Ref, state_vector
from market import rarity_store as store
from market.vector_worker import serve
from tests.test_market_vector_worker import make_worker, feed, T0

REF = Ref(.002, np.ones(24), .9, True)
T = (T0 // R.STEP) * R.STEP


def test_windows_use_state_vector_and_stop_at_last_complete_grid():
    bars = {T + i * MIN: (100, 103, 99, 100 + i * .01, 5) for i in range(69)}
    out = list(R.windows(bars, REF, "crypto", T + R.HOUR, T + 69 * MIN))
    assert len(out) == 1 and out[0][0] == T + R.HOUR
    np.testing.assert_array_equal(out[0][1], state_vector(bars, T + R.HOUR, REF, "crypto")[0])


@pytest.fixture
def qdrant(monkeypatch):
    port = os.getenv("MARKET_TEST_QDRANT_PORT")
    if not port:
        pytest.skip("로컬 Qdrant 테스트 포트 미지정")
    monkeypatch.setattr(store, "QDRANT_URL", f"http://127.0.0.1:{int(port)}")
    for asset in R.SOURCES:
        monkeypatch.setitem(store.COLLECTIONS, asset, "test_" + uuid.uuid4().hex)
    db = R.WindowStore("crypto")
    db.prepare()
    try:
        yield db
    finally:
        for asset in R.SOURCES:
            try:
                R.WindowStore(asset).call(method="DELETE")
            except HTTPError as exc:
                if exc.code != 404:
                    raise


def hits(times, symbols):
    return [{"payload": {"symbol": str(s), "end_ms": t}, "score": (i+1)/1000}
            for i, (t, s) in enumerate(zip(times, symbols))]


def test_group_same_symbol_within_hour():
    times = [T - i * R.STEP for i in range(6, 76)]
    rows = hits(times, [0]*70)
    count, cases = store.distinct(rows, 1)
    assert count == 10 and cases == rows[::7]
    count, cases = store.distinct(rows, 0)
    assert count == 0 and len(cases) == 10


def test_count_cap_and_short_history(qdrant):
    q = np.zeros(DIM, np.float32)
    for size in [201, 200, 9]:
        symbols = list(map(str, range(size)))
        records = ((s, T-R.HOUR, q, 0) for s in symbols)
        h = R.upload(qdrant, "crypto", symbols, T, records)
        h.base = [1.]
        r = h.compare({"vector": q.tolist(), "as_of": R.utc(T).isoformat()})
        if size < 10:
            assert r["reason"] == "short_history"
        else:
            assert r["more"] == (size > 200) and r["count"] == 200
            assert len(r["cases"]) == 10 and r["exact"] == (size == 200)
    assert qdrant.count() == 9


def test_migrate_and_exclude_overlaps_and_future(qdrant, tmp_path):
    times = np.array([T-MIN, T, T+MIN] + [T-i*R.HOUR for i in range(1, 30)])
    X = np.zeros((len(times), DIM), np.float32)
    X[:, 0] = np.arange(len(times)) / 100
    archive = tmp_path / "legacy.npz"
    np.savez(archive, crypto_symbols=list(map(str, range(len(X)))), crypto_end=T+MIN,
             crypto_X=X, crypto_T=times, crypto_S=np.arange(len(X)), crypto_returns=np.zeros(len(X)))
    h = R.migrate(archive)["crypto"]
    assert len(h.base) == len(X)
    assert qdrant.count() == len(X)
    assert all(d > 0 for d in h.base)
    result = h.compare({"as_of": R.utc(T).isoformat(), "vector": X[0].tolist()})
    assert result["history"]["windows"] == 29
    assert [c["symbol"] for c in result["cases"]] == list(map(str, range(3, 13)))
    assert result["d10"] == pytest.approx(.12)


def test_expand_candidates_after_time_dedup(qdrant):
    q = np.zeros(DIM, np.float32)
    symbols = [str(i) for i in range(60)]
    records = ((s, T-i*R.STEP, q, 0) for s in symbols for i in range(6, 13))
    h = R.upload(qdrant, "crypto", symbols, T, records)
    h.base = [1.]
    result = h.compare({"vector": q.tolist(), "as_of": R.utc(T).isoformat()})
    assert result["count"] == 60 and not result["more"]


def test_us_windows_start_after_first_session_hour():
    from market.features import us_session_ms
    opening, _ = us_session_ms(int(R.datetime(2026, 12, 17, 17, tzinfo=R.timezone.utc).timestamp()*1000))
    bars = {opening + i * MIN: (100, 101, 99, 100, 5) for i in range(-30, 70)}
    result = list(R.windows(bars, REF, "us_equity", opening, opening + 70 * MIN))
    assert [t for t, _, _ in result] == [opening + R.HOUR, opening + 70 * MIN]


def test_refresh_corrections_expiry_cache_and_http(tmp_path, monkeypatch, qdrant):
    try:
        conn = psycopg.connect(R.DSN, connect_timeout=3)
    except psycopg.OperationalError:
        pytest.skip("로컬 PostgreSQL 없음")
    with conn:
        conn.execute("""CREATE TEMP TABLE symbol_ref AS SELECT 'upbit' AS source, 'KRW-A' AS symbol,
                        .002::float8 AS sigma5, array_fill(1::float8, ARRAY[24]) AS vref,
                        .9::float8 AS fill5, true AS in_universe""")
        conn.execute("""CREATE TEMP TABLE bars_1m AS SELECT 'upbit' AS source, 'KRW-A' AS symbol,
                        %s::timestamptz - n * interval '1 minute' AS minute_ts,
                        100::float8 AS o, 110::float8 AS h, 90::float8 AS l,
                        100+sin(n) AS c, 5::float8 AS v FROM generate_series(1,1440) n""", (R.utc(T),))
        h = R.refresh(conn, "crypto")
        assert max(h.counts) == T and len(h.base) > 0
        def latest():
            return qdrant.call("/points", "POST", {"ids": [store.window_id("KRW-A", T)],
                                                    "with_vector": True})[0]["vector"]
        before = latest()
        conn.execute("UPDATE bars_1m SET c=110 WHERE minute_ts=%s", (R.utc(T-MIN),))
        updated = R.refresh(conn, "crypto", h)
        assert updated.counts == h.counts and qdrant.count() == sum(h.counts.values())
        assert before != latest()
        cache = tmp_path / "test.json"
        R.save(cache, {"crypto": updated})
        service = R.Service()
        service.histories = R.load(cache)
        assert service.histories["crypto"] == updated
        assert "vector" not in cache.read_text()
        # 휴장과 같은 공백 뒤에도 기존 과거 구간을 다시 쓰지 않는다.
        conn.execute("""INSERT INTO bars_1m SELECT source, symbol, minute_ts + interval '3 days',
                        o,h,l,c,v FROM bars_1m WHERE minute_ts >= %s""", (R.utc(T-R.HOUR),))
        with monkeypatch.context() as patch:
            read = R.records_from_db
            def check_interval(conn, source, asset, refs, first, end):
                assert first == T - 2*R.HOUR and end == T + 3*R.DAY
                return read(conn, source, asset, refs, first, end)
            patch.setattr(R, "records_from_db", check_interval)
            resumed = R.refresh(conn, "crypto", updated)
        assert min(resumed.counts) == min(updated.counts) and max(resumed.counts) == T + 3*R.DAY
        service.histories["crypto"] = resumed

    worker = make_worker()
    feed(worker, "KRW-A", .004)
    feed(worker, "KRW-B", .003)
    worker.last_msg_wall["upbit"] = 0
    worker.tick()
    worker.set_close(T0 + R.HOUR, worker.bars)
    ws = serve(worker, 0)
    rs = ThreadingHTTPServer(("127.0.0.1", 0), R.handler(service))
    threading.Thread(target=rs.serve_forever, daemon=True).start()
    monkeypatch.setattr(R, "WORKER", f"http://127.0.0.1:{ws.server_port}")
    monkeypatch.setattr(api, "WORKER", R.WORKER)
    monkeypatch.setattr(api, "RARITY", f"http://127.0.0.1:{rs.server_port}")
    client = api.Api.__new__(api.Api)
    client.names = {"KRW-A": "A"}
    try:
        for at in ("now", "close"):
            r = client.rarity("KRW-A", at)
            assert r["at"] == at and r["name"] == "A" and "vector" not in r
            assert len(r["cases"]) == 10 and len(r["path"]) == 12
            assert all(c["name"] == "A" and len(c["path"]) == 12 for c in r["cases"])
        old_id = store.window_id("KRW-A", T)
        end = T + 31 * R.DAY
        record = ("KRW-A", end, np.ones(DIM, np.float32), .01)
        refreshed = R.upload(qdrant, "crypto", ["KRW-A"], end, [record], resumed, end - R.DAY)
        assert min(refreshed.counts) > T
        assert not qdrant.call("/points", "POST", {"ids": [old_id]})
        assert client.rarity("BAD", "auto")["reason"] == "unknown_symbol"
        rs.shutdown()
        rs.server_close()
        with pytest.raises(api.Bad) as exc:
            client.rarity("KRW-A", "now")
        assert exc.value.code == 502
        assert client.similar("KRW-A", 1, "now")["results"]
        assert client.worker("/recommend", symbols="KRW-A")["results"]
    finally:
        for server in (rs, ws):
            server.shutdown()
            server.server_close()


def test_asset_isolation_and_base_excludes_hour(qdrant):
    us = R.WindowStore("us_equity")
    us.prepare()
    vector = np.ones(DIM, np.float32)
    h = R.upload(us, "us_equity", ["A"], T,
                 (("A", T-i*R.STEP, vector, 0) for i in range(7)))
    assert not h.base and qdrant.count() == 0 and us.count() == 7
    # 11개 종목이라도 모두 같은 시간대면 기준 표본이 되지 않는다.
    symbols = [str(i) for i in range(11)]
    h = R.upload(qdrant, "crypto", symbols, T,
                 ((s, T-(i % 7)*R.STEP, vector, 0) for i, s in enumerate(symbols)))
    assert not h.base and us.count() == 7


def test_refresh_removes_invalidated_windows_and_recovers_partial_write(qdrant):
    vector = np.ones(DIM, np.float32)
    def row(t):
        return ("BTC", t, vector, .01)
    h = R.upload(qdrant, "crypto", ["BTC"], T, [row(T-R.DAY), row(T)])
    end = T + R.STEP
    # 저장 후 상태 파일을 갱신하기 전 중단된 상황
    for _ in range(2):
        current = R.upload(qdrant, "crypto", ["BTC"], end, [row(end)], h, T-2*R.HOUR)
        assert current.counts == {T-R.DAY: 1, end: 1}
        assert set(qdrant.recent(T)) == {store.window_id("BTC", end)}
