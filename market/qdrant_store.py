"""시장 벡터 복제 전용 Qdrant REST 클라이언트. 컬렉션 전체를 이 프로세스가 관리한다."""
import json
import hashlib
import time
import uuid
from functools import lru_cache
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import numpy as np

from .features import DIM

BATCH = 256


@lru_cache(maxsize=16384)
def point_id(source, symbol):
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"market:{source}:{symbol}"))


def revision(vector, t):
    # 같은 분의 정정도 구분한다. JSON 왕복 후에도 같은 float32 바이트를 사용한다.
    digest = hashlib.blake2b(np.asarray(vector, dtype="<f4").tobytes(), digest_size=12)
    return f"{t}:{digest.hexdigest()}"


def request(url, method="GET", body=None, timeout=5):
    data = None if body is None else json.dumps(body, allow_nan=False).encode()
    req = Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    with urlopen(req, timeout=timeout) as res:
        return json.load(res)


class QdrantStore:
    def __init__(self, url="http://127.0.0.1:6333"):
        self.url = url.rstrip("/")

    def call(self, at, path="", method="GET", body=None, timeout=5):
        response = request(f"{self.url}/collections/market_{at}{path}", method, body, timeout)
        if response["status"] != "ok":
            raise RuntimeError("Qdrant 요청 실패")
        return response["result"]

    def distances(self, view, candidates, queries):
        """Qdrant 정확 검색. 전체 후보의 거리가 있어야 그룹 접기와 기준별 추천 상한을 보존한다."""
        expected = {}
        for i, key in enumerate(view.keys):
            vec, t, _, _ = view.index[key]
            expected[point_id(*key)] = (i, revision(vec, t))
        scores = np.empty((len(expected), len(queries)), dtype=np.float32)
        deadline = time.monotonic() + 2
        for start in range(0, len(queries), 8):
            batch = queries[start:start + 8]
            searches = [{"query": view.index[q][0].tolist(), "limit": len(expected) + 1,
                         "params": {"exact": True}, "with_payload": ["revision"]} for q in batch]
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Qdrant 검색 시간 초과")
            results = self.call(view.at, "/points/query/batch", "POST", {"searches": searches},
                                timeout=min(remaining, 0.75))
            if len(results) != len(batch):
                raise ValueError("검색 응답 누락")
            for col, result in enumerate(results, start):
                points = result["points"]
                if len(points) != len(expected) or {p["id"] for p in points} != expected.keys():
                    raise ValueError("종목 목록 동기화 중")
                for p in points:
                    row, token = expected[p["id"]]
                    if p["payload"]["revision"] != token:
                        raise ValueError("벡터 동기화 중")
                    scores[row, col] = p["score"]
        if not np.isfinite(scores).all():
            raise ValueError("유효하지 않은 거리")
        return scores[candidates]

    def load(self, at):
        """시작·복구·주기 점검 시 실제 저장된 모든 포인트를 읽는다."""
        config = {"size": DIM, "distance": "Euclid"}
        try:
            info = self.call(at)
        except HTTPError as error:
            if error.code != 404:
                raise
            self.call(at, method="PUT", body={"vectors": config})
        else:
            vectors = info["config"]["params"]["vectors"]
            if any(vectors.get(k) != v for k, v in config.items()):
                raise ValueError(f"market_{at}: 컬렉션 설정 불일치")
        points = {}
        body = {"limit": BATCH, "with_payload": True, "with_vector": True}
        while True:
            page = self.call(at, "/points/scroll", "POST", body)
            for p in page["points"]:
                points[p["id"]] = p
            offset = page["next_page_offset"]
            if offset is None:
                return points
            body["offset"] = offset

    def write(self, at, changed, removed):
        for method, path, items in [("PUT", "/points", changed), ("POST", "/points/delete", removed)]:
            for i in range(0, len(items), BATCH):
                result = self.call(at, path + "?wait=true", method, {"points": items[i:i + BATCH]})
                if result["status"] != "completed":
                    raise RuntimeError(f"market_{at}: {method} 미완료")
