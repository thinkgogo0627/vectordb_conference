"""기능 2. DB 검증은 세션 전용 임시 테이블을 사용한다."""
import threading
from http.server import ThreadingHTTPServer

import numpy as np
import psycopg
import pytest

from market import api, rarity as R
from market.features import DIM, MIN, Ref, state_vector
from market.vector_worker import serve
from tests.test_market_vector_worker import make_worker, feed, T0

REF = Ref(.002, np.ones(24), .9, True)
T = (T0 // R.STEP) * R.STEP


def test_windows_use_state_vector_and_stop_at_last_complete_grid():
    bars = {T + i * MIN: (100, 103, 99, 100 + i * .01, 5) for i in range(69)}
    out = list(R.windows(bars, REF, "crypto", T + R.HOUR, T + 69 * MIN))
    assert len(out) == 1 and out[0][0] == T + R.HOUR
    np.testing.assert_array_equal(out[0][1], state_vector(bars, T + R.HOUR, REF, "crypto")[0])


def rank(times, symbols, base=1.0):
    X = np.zeros((len(times), DIM), np.float32)
    X[:, 0] = np.arange(1, len(times)+1) / 1000
    return R.rarity(X, (X*X).sum(1), np.array(times), np.array(symbols),
                    np.zeros(DIM, np.float32), T, np.array([base]))


def test_excludes_all_overlapping_and_future_windows():
    times = [T - MIN, T, T + MIN] + [T - i * R.HOUR for i in range(1, 14)]
    r = rank(times, range(len(times)))
    assert r["count"] == 13 and r["history"]["windows"] == 13
    assert [i for i, _ in r["cases"]] == list(range(3, 13))


def test_group_same_symbol_within_hour_and_expand_for_ten_cases():
    times = [T - i * R.STEP for i in range(6, 76)]
    r = rank(times, [0] * 70)
    assert r["count"] == 10
    assert [i for i, _ in r["cases"]] == list(range(0, 70, 7))
    rare = rank(times, [0] * 70, 0)
    assert rare["top"] == 0 and rare["count"] == 0 and len(rare["cases"]) == 10


def test_count_cap_and_short_history():
    assert not rank([T-R.HOUR]*200, range(200))["more"]
    r = rank([T-R.HOUR]*300, range(300))
    assert r["count"] == 200 and r["more"]
    assert rank([T]*12, range(12))["reason"] == "short_history"


def test_base_excludes_nearby_windows_and_uses_tenth_neighbour():
    X = np.random.default_rng(11).normal(size=(80, DIM)).astype(np.float32)
    times = T + np.arange(80) * R.STEP
    base = R.build_base(X, (X*X).sum(1), times)
    expected = []
    for i, vec in enumerate(X):
        far = np.abs(times - times[i]) > R.HOUR
        expected.append(sorted(np.linalg.norm(X[far] - vec, axis=1))[9])
    np.testing.assert_allclose(base, sorted(expected), rtol=1e-5)


def test_us_windows_start_after_first_session_hour():
    from market.features import us_session_ms
    opening, _ = us_session_ms(int(R.datetime(2026, 12, 17, 17, tzinfo=R.timezone.utc).timestamp()*1000))
    bars = {opening + i * MIN: (100, 101, 99, 100, 5) for i in range(-30, 70)}
    result = list(R.windows(bars, REF, "us_equity", opening, opening + 70 * MIN))
    assert [t for t, _, _ in result] == [opening + R.HOUR, opening + 70 * MIN]


def test_refresh_corrections_expiry_cache_and_http(tmp_path, monkeypatch):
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
        assert h.T.max() == T and h.base.size > 0
        conn.execute("UPDATE bars_1m SET c=110 WHERE minute_ts=%s", (R.utc(T-MIN),))
        updated = R.refresh(conn, "crypto", h)
        np.testing.assert_array_equal(updated.T, h.T)
        assert not np.array_equal(h.X[-1], updated.X[-1])
        cache = tmp_path / "test.npz"
        R.save(cache, {"crypto": updated})
        service = R.Service()
        service.histories = R.load(cache)
        np.testing.assert_array_equal(service.histories["crypto"].X, updated.X)
        conn.execute("UPDATE bars_1m SET minute_ts=minute_ts+interval '31 days'")
        assert R.refresh(conn, "crypto", updated).T.min() > T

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
