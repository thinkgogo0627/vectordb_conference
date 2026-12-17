"""python -m market.qdrant_sync [--once] — NumPy 최신 상태만 복제하는 단일 작성자."""
import argparse
import logging
import math
import time
from dataclasses import dataclass

import numpy as np

from .config import QDRANT_URL
from .features import DIM
from .qdrant_store import QdrantStore, point_id, request, revision


def points_for(snapshot):
    points = {}
    for row in snapshot["rows"]:
        payload = row.copy()
        vector = payload.pop("vector")
        if len(vector) != DIM or not all(map(math.isfinite, vector)):
            raise ValueError("잘못된 벡터")
        pid = point_id(row["source"], row["symbol"])
        payload["revision"] = revision(vector, row["as_of_ms"])
        payload["snapshot_type"] = snapshot["at"]
        points[pid] = {"id": pid, "vector": vector, "payload": payload}
    if len(points) != snapshot["count"] or len(points) != len(snapshot["rows"]):
        raise ValueError("스냅샷 누락 또는 중복")
    return points


def same_point(old, new):
    # Qdrant의 JSON 표현은 float32를 짧은 소수 문자열로 돌려줄 수 있다.
    return (old is not None and old["payload"] == new["payload"]
            and (old["vector"] == new["vector"] or np.array_equal(
                np.asarray(old["vector"], dtype=np.float32), np.asarray(new["vector"], dtype=np.float32))))


@dataclass
class Synced:
    worker_id: str
    version: int
    points: dict
    refresh_at: float


class Sync:
    def __init__(self, store, worker="http://127.0.0.1:8780"):
        self.store = store
        self.base = worker.rstrip("/") + "/internal/vector-"
        self.cache = {}

    def poll(self):
        state = request(self.base + "version")
        for at in ("now", "close"):
            version = state["versions"][at]
            if not version:  # 초기화 전 또는 마지막 장이 없는 경우. 기존 데이터는 보존한다.
                continue
            worker_id = state["worker_id"]
            cached = self.cache.get(at)
            refresh = (not cached or cached.worker_id != worker_id or time.monotonic() >= cached.refresh_at)
            if not refresh and cached.version == version:
                continue
            snapshot = request(self.base + "snapshot?at=" + at)
            if (not snapshot["ready"] or snapshot["worker_id"] != worker_id
                    or snapshot["at"] != at or snapshot["version"] < version):
                raise ValueError("워커 재시작 또는 잘못된 스냅샷")
            desired = points_for(snapshot)
            # 부분 성공이나 응답 유실 후에는 캐시를 신뢰하지 않고 다음 주기에 다시 읽는다.
            self.cache.pop(at, None)
            current = self.store.load(at) if refresh else cached.points
            changed = [p for k, p in desired.items() if not same_point(current.get(k), p)]
            removed = list(current.keys() - desired.keys())
            self.store.write(at, changed, removed)
            deadline = time.monotonic() + 600 if refresh else cached.refresh_at
            self.cache[at] = Synced(worker_id, snapshot["version"], desired, deadline)
            logging.info("%s worker=%s version=%s total=%d upsert=%d delete=%d",
                         at, worker_id, snapshot["version"], len(desired), len(changed), len(removed))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--worker", default="http://127.0.0.1:8780")
    parser.add_argument("--qdrant", default=QDRANT_URL)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    sync = Sync(QdrantStore(args.qdrant), args.worker)
    if args.once:
        sync.poll()
        if not sync.cache:
            raise SystemExit("아직 준비된 인덱스 없음")
        return
    delay = 1
    while True:
        try:
            sync.poll()
        except Exception as exc:
            logging.warning("동기화 실패 (%s). %d초 뒤 재시도", exc, delay)
            time.sleep(delay)
            delay = min(30, delay * 2)
        else:
            delay = 1
            time.sleep(1)


if __name__ == "__main__":
    main()
