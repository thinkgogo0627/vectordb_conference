"""기능 3: 추천 계산(DB 없이), 이벤트 검사, 접근 제한, 세션 처리기 재처리 안전성(로컬 Postgres가 있을 때만)."""
import json

import numpy as np
import psycopg
import pytest

from market.api import Bad, allowed, check_event
from market.features import MIN, Ref
from market.session_worker import apply, parse
from market.store import Store
from market.vector_worker import OLD_MS, Worker
from tests.test_market_vector_worker import T0, after


def U(s):
    return "upbit", s


def worker(slopes):
    w = Worker(store=object())
    for s, sl in slopes.items():
        w.refs[U(s)] = Ref(0.001, np.full(24, 100.0), 0.95, True)
        w.cls[U(s)] = "crypto"
        for i in range(60):
            w.on_change(after(s, T0 + i * MIN, 100 * np.exp(sl * (i + 1) / 60), i + 1))
    w.last_msg_wall["upbit"] = 0
    w.tick()
    return w


UP_DOWN = {"UP": 0.004, "UP2": 0.0038, "UP3": 0.0036, "DN": -0.004, "DN2": -0.0038, "DN3": -0.0035}


def test_recommend_gives_nearest_with_reason_and_skips_watched():
    r = worker(UP_DOWN).recommend(["UP", "DN"], set(), 4)
    assert r["used"] == ["UP", "DN"] and r["candidates"] == 4
    assert {x["symbol"]: x["because"] for x in r["results"]} == {"UP2": "UP", "UP3": "UP", "DN2": "DN", "DN3": "DN"}
    d = [x["distance"] for x in r["results"]]
    assert d == sorted(d)


def test_recommend_excludes_seen_and_same_underlying_of_watched():
    w = worker(UP_DOWN)
    w.pairs = {U("UP"): {U("UP2"): None}, U("UP2"): {U("UP"): None},
               U("DN2"): {U("DN3"): 0.99}, U("DN3"): {U("DN2"): 0.99}}
    r = w.recommend(["UP"], {"DN"}, 10)
    assert [x["symbol"] for x in r["results"]] == ["UP3", "DN3"]          # UP2 = 관심 종목과 같은 기초자산, DN = 이미 봄
    assert r["results"][1]["same_underlying"] == ["DN2"]


def test_one_watched_symbol_cannot_take_all_results():
    s = {"UP": 0.004, "DN": -0.004, "DN2": -0.001} | {f"U{i}": 0.004 - i * 1e-5 for i in range(1, 9)}
    r = worker(s).recommend(["UP", "DN"], set(), 4)
    assert sum(x["because"] == "UP" for x in r["results"]) == 3            # ceil(4/2)+1


def test_watched_symbol_without_current_vector_is_reported_not_used():
    w = worker(UP_DOWN)
    w.refs[U("THIN")] = Ref(0.001, np.full(24, 1.0), 0.1, False)
    us = ("alpaca", "US")
    w.refs[us] = Ref(0.001, np.full(13, 1.0), 0.95, True)
    w.cls[us] = "us_equity"
    vec, _, built, info = w.index[U("UP2")]
    old_t = w.computed_t["upbit"] - OLD_MS - MIN                          # 장이 끝나 멈춘 미국 벡터
    w.index[us] = (vec, old_t, built, info)
    w.computed_t["alpaca"] = old_t
    w.keys.append(us)
    w.mat = np.vstack([w.mat, vec])
    r = w.recommend(["UP", "THIN", "US", "NOPE"], set(), 10)
    assert r["used"] == ["UP"]
    assert {x["symbol"]: x["reason"] for x in r["unavailable"]} == {
        "THIN": "not_in_universe", "US": "old", "NOPE": "unknown_symbol"}
    assert "US" not in [x["symbol"] for x in w.recommend(["UP"], set(), 10)["results"]]       # 후보로도 안 쓴다
    assert w.recommend(["THIN"], set(), 10)["results"] == []


def test_symbol_info_has_last_60_minutes():
    w = worker({"UP": 0.004})
    s = w.symbol("UP")
    assert len(s["points"]) == 60 and s["reason"] == "ok" and s["ret60"] > 0
    assert w.symbol("X")["reason"] == "unknown_symbol"


def test_check_event_rejects_bad_input():
    ok = {"user": "me", "type": "view", "symbol": "NVDA", "surface": "search"}
    e = check_event(ok, {"NVDA"})
    assert e["user_id"] == "me" and e["origin"] == "human" and parse(json.dumps(e).encode()) == e
    for bad in ({"user": "a b"}, {"type": "buy"}, {"symbol": "ZZZ"}, {"symbol": ["NVDA"]}, {"surface": "x"},
                {"origin": "bot"}, {"meta": [1]}, {"type": ["view"]}):
        with pytest.raises(Bad):
            check_event(ok | bad, {"NVDA"})
    assert parse(b"not json") is None and parse(b'{"event_id": "1"}') is None


def test_access_without_token_is_local_only_and_never_through_proxy():
    assert allowed(None, {}, "127.0.0.1")
    assert not allowed(None, {}, "192.168.0.5")
    assert not allowed(None, {"Cf-Connecting-Ip": "1.2.3.4"}, "127.0.0.1")        # 터널은 127.0.0.1에서 온다
    assert allowed("t", {"Authorization": "Bearer t"}, "1.2.3.4")
    assert not allowed("t", {}, "127.0.0.1") and not allowed("t", {"Authorization": "Bearer x"}, "127.0.0.1")


def test_session_worker_replay_does_not_bring_back_removed_symbol():
    try:
        s = Store()
    except psycopg.OperationalError:
        pytest.skip("로컬 Postgres 없음")

    def ev(i, t):
        return {"event_id": f"test-{i}", "user_id": "__test__", "type": t, "symbol": "NVDA", "surface": "detail",
                "origin": "sim", "meta": {}, "recv_ts": i}

    def clean():
        for t in ("user_event", "user_watch"):
            s.conn.execute(f"DELETE FROM {t} WHERE user_id = '__test__'")
        s.conn.commit()

    clean()
    try:
        evs = [ev(1, "watch_add"), ev(2, "watch_remove")]
        assert apply(s.conn, evs) == 2
        assert apply(s.conn, evs) == 0                                         # Kafka를 다시 읽어도
        assert s.conn.execute("SELECT count(*) FROM user_watch WHERE user_id = '__test__'").fetchone()[0] == 0
    finally:
        clean()
        s.close()
