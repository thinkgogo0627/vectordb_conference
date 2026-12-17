"""로컬 워커 HTTP 경로와 동기화 검증. 실제 Qdrant는 테스트 포트 지정 시에만 쓴다."""
import os
import time
import uuid
from urllib.error import HTTPError

import pytest

from market.features import MIN
from market.qdrant_store import QdrantStore, request
from market.qdrant_sync import Sync, points_for, same_point
from market.vector_worker import serve
from tests.test_market_vector_worker import T0, after, feed, make_worker


@pytest.fixture
def local():
    worker = make_worker()
    server = serve(worker, 0)
    try:
        yield worker, f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()


class Memory:
    def __init__(self):
        self.data = {"now": {}, "close": {}}
        self.calls = []

    def load(self, at):
        return self.data[at].copy()

    def write(self, at, changed, removed):
        self.calls.append((at, len(changed), len(removed)))
        for point in changed:
            self.data[at][point["id"]] = point
        for key in removed:
            del self.data[at][key]


def populate(w):
    for s, slope in [("KRW-A", .004), ("KRW-B", .0035), ("KRW-C", -.004)]:
        feed(w, s, slope)
    w.last_msg_wall["upbit"] = 0
    w.tick()


def test_correction_close_removal_and_restart(local):
    w, url = local
    store = Memory()
    sync = Sync(store, url)
    sync.poll()
    assert not store.calls
    populate(w)
    sync.poll()
    sync.poll()
    assert store.calls == [("now", 3, 0)]
    assert w.snapshot("close") == {"ready": False}
    w.set_close(T0 + 60 * MIN, w.bars)
    sync.poll()
    assert store.calls[-1] == ("close", 3, 0)
    w.on_change(after("KRW-C", T0 + 59 * MIN, 50, 10000))
    w.tick()
    sync.poll()
    assert store.calls[-1] == ("now", 1, 0)
    assert store.data["now"] == points_for(w.snapshot("now"))
    w.bars["upbit", "KRW-C"].clear()
    w.dirty.add(("upbit", "KRW-C"))
    w.tick()
    sync.poll()
    assert store.calls[-1] == ("now", 0, 1)
    assert len(store.data["close"]) == 3
    store.data["now"].clear()
    w.worker_id = str(uuid.uuid4())
    sync.poll()
    assert store.data["now"] == points_for(w.snapshot("now"))


def test_partial_write_then_latest_empty_state(local, monkeypatch):
    w, url = local
    store = Memory()
    sync = Sync(store, url)
    populate(w)
    sync.poll()
    original = store.write

    def interrupted(at, changed, removed):
        original(at, changed[:1], [])
        raise TimeoutError()

    monkeypatch.setattr(store, "write", interrupted)
    w.on_change(after("KRW-C", T0 + 59 * MIN, 50, 10000))
    w.tick()
    with pytest.raises(TimeoutError):
        sync.poll()
    assert "now" not in sync.cache
    assert request(url + "/similar?symbol=KRW-A")["results"]
    assert request(url + "/recommend?symbols=KRW-A")["results"]
    w.bars.clear()
    w.recompute("upbit", T0 + 61 * MIN, True)
    monkeypatch.setattr(store, "write", original)
    sync.poll()
    assert store.data["now"] == {}


def test_invalid_snapshot_never_deletes(local, monkeypatch):
    w, url = local
    populate(w)
    store = Memory()
    bad = w.snapshot("now")
    bad["rows"].pop()
    monkeypatch.setattr(w, "snapshot", lambda at: bad)
    with pytest.raises(ValueError):
        Sync(store, url).poll()
    assert not store.calls


def test_periodic_repair_and_unavailable_close(local):
    w, url = local
    populate(w)
    store = Memory()
    store.data["close"]["previous"] = {}
    sync = Sync(store, url)
    sync.poll()
    store.data["now"].popitem()
    sync.cache["now"].refresh_at = 0
    sync.poll()
    assert store.calls[-1] == ("now", 1, 0)
    assert store.data["close"] == {"previous": {}}


def test_search_timeout_does_not_hold_lock_or_retry_every_request(local):
    w, _ = local
    populate(w)

    class Offline:
        def distances(self, *args):
            assert not w.lock.locked()
            raise TimeoutError()

    w.search = Offline()
    assert w.similar("KRW-A", 1, "all", False)["results"][0]["symbol"] == "KRW-B"
    assert w.recommend(["KRW-A"], set(), 1)["results"][0]["symbol"] == "KRW-B"
    assert w.stats["search_fallback_TimeoutError"] == 1 and w.stats["search_numpy"] == 2


@pytest.fixture
def qdrant(monkeypatch):
    port = os.getenv("MARKET_TEST_QDRANT_PORT")
    if not port:
        pytest.skip("로컬 Qdrant 테스트 포트 미지정")
    store = QdrantStore(f"http://127.0.0.1:{int(port)}")
    prefix = "test_" + uuid.uuid4().hex + "_"
    call = store.call
    monkeypatch.setattr(store, "call", lambda at, *a, **kw: call(prefix + at, *a, **kw))
    try:
        yield store
    finally:
        for at in ("now", "close"):
            try:
                call(prefix + at, method="DELETE")
            except HTTPError as e:
                if e.code != 404:
                    raise


def test_real_qdrant(local, qdrant, monkeypatch):
    w, url = local
    store = qdrant
    monkeypatch.setattr("market.qdrant_store.BATCH", 2)
    populate(w)
    w.set_close(T0 + 60 * MIN, w.bars)
    sync = Sync(store, url)
    sync.poll()
    for at in ("now", "close"):
        actual = store.load(at)
        assert len(actual) == 3
        assert all(same_point(actual[k], p) for k, p in points_for(w.snapshot(at)).items())
    w.search = store
    w.on_change(after("KRW-C", T0 + 59 * MIN, 50, 10000))
    w.tick()
    assert w.similar("KRW-A", 2, "all", False)["results"]
    assert w.stats["search_fallback_ValueError"] == 1
    w.bars["upbit", "KRW-B"].clear()
    w.recompute("upbit", T0 + 60 * MIN, True)
    sync.poll()
    actual = store.load("now")
    assert len(actual) == 2
    assert all(same_point(actual[k], p) for k, p in points_for(w.snapshot("now")).items())
    assert len(store.load("close")) == 3
    assert w.similar("KRW-A", 2, "all", False)["results"][0]["symbol"] == "KRW-C"
    assert w.stats["search_qdrant"] == 1


def test_service_search_and_recommendations(qdrant, monkeypatch):
    from market import api
    from market.session_worker import apply
    from market.store import Store
    from tests.test_market_reco import UP_DOWN, U, worker

    w = worker(UP_DOWN)
    w.pairs = {U("UP"): {U("UP2"): None}, U("UP2"): {U("UP"): None}}
    w.set_close(T0 + 60 * MIN, w.bars)
    db = Store()
    user = uuid.uuid4().hex
    server = serve(w, 0)
    url = f"http://127.0.0.1:{server.server_port}"
    monkeypatch.setattr(api, "WORKER", url)

    class Service(api.Api):
        def __init__(self):
            self.names = {}

    service = Service()

    def read():
        return [result for at in ("now", "close") for result in (
            service.similar("UP", 10, at),
            service.recommend(user, 10, False, "", at),
            service.recommend(user, 10, False, "", at, basis="recent"))]

    try:
        actions = [("watch_add", "UP"), ("watch_add", "DN"), ("view", "DN2"), ("view", "UP2"), ("view", "DN3")]
        apply(db.conn, [{"event_id": uuid.uuid4().hex, "user_id": user, "symbol": s, "type": action,
                         "surface": "detail", "origin": "sim", "recv_ts": int(time.time()*1000) - i}
                        for i, (action, s) in enumerate(actions)])
        expected = read()
        Sync(qdrant, url).poll()
        w.search = qdrant
        actual = read()
        assert w.stats["search_qdrant"] == 6
        assert actual[0]["same_underlying"][0]["symbol"] == "UP2"
        for left, right in zip(expected, actual):
            assert left["results"] and right["results"]
            for response in (left, right):
                response.pop("indexed_s_ago", None)
                for item in response["results"] + response.get("same_underlying", []):
                    item.pop("indexed_s_ago")
            assert left == right
    finally:
        server.shutdown()
        server.server_close()
        db.conn.execute("DELETE FROM user_event WHERE user_id = %s", (user,))
        db.conn.execute("DELETE FROM user_watch WHERE user_id = %s", (user,))
        db.conn.commit()
        db.close()
