"""Qdrant collections dedicated to historical 60-minute windows."""
from __future__ import annotations

import uuid
from urllib.error import HTTPError

from .config import QDRANT_URL
from .features import DIM, MIN
from .qdrant_store import QdrantStore

STEP, HOUR = 10 * MIN, 60 * MIN
K_BASE, CASES, COUNT_MAX = 10, 10, 200
COLLECTIONS = {"crypto": "history_crypto", "us_equity": "history_us"}
# A selected window suppresses at most six grid points on either side.
MAX_HITS = (COUNT_MAX + 1) * (1 + 2 * (HOUR // STEP))
ANN = {"hnsw_ef": 128}


def window_id(symbol, t):
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"market-history:{symbol}:{t}"))


def time_range(**bounds):
    return {"key": "end_ms", "range": bounds}


def distinct(hits, threshold):
    """Count up to 201 non-overlapping hits; keep the closest ten even outside the threshold."""
    groups, cases, count = {}, [], 0
    for hit in hits:
        payload = hit["payload"]
        t = payload["end_ms"]
        within = hit["score"] <= threshold
        if not within and len(cases) >= CASES:
            break
        seen = groups.setdefault(payload["symbol"], [])
        if any(abs(t - other) <= HOUR for other in seen):
            continue
        seen.append(t)
        if len(cases) < CASES:
            cases.append(hit)
        count += int(within)
        if count > COUNT_MAX:
            break
    return count, cases


class WindowStore:
    def __init__(self, asset, client=None):
        self.client = client or QdrantStore(QDRANT_URL)
        self.name = COLLECTIONS[asset]

    def call(self, path="", method="GET", body=None, timeout=30):
        return self.client.call(self.name, path, method, body, timeout=timeout)

    def prepare(self):
        config = {"size": DIM, "distance": "Euclid"}
        try:
            info = self.call()
        except HTTPError as e:
            if e.code != 404:
                raise
            self.call(method="PUT", body={"vectors": config, "on_disk_payload": True,
                      "hnsw_config": {"m": 16, "ef_construct": 100, "on_disk": True,
                                      "max_indexing_threads": 1},
                      "optimizers_config": {"max_optimization_threads": 1}})
            info = self.call()
        vectors = info["config"]["params"]["vectors"]
        if any(vectors.get(k) != value for k, value in config.items()):
            raise ValueError(f"market_{self.name}: incompatible vector configuration")
        if "end_ms" not in info["payload_schema"]:
            self.call("/index?wait=true", "PUT", {"field_name": "end_ms", "field_schema": "integer"})

    def count(self):
        return self.call("/points/count", "POST", {"exact": True})["count"]

    def delete_filter(self, condition):
        result = self.call("/points/delete?wait=true", "POST", {"filter": condition}, timeout=180)
        if result["status"] != "completed":
            raise RuntimeError("과거 구간 삭제 미완료")

    def recent(self, first):
        """Only load fingerprints for the correction interval, never the vector corpus."""
        body = {"limit": 1024, "with_payload": ["revision"], "with_vector": False,
                "filter": {"must": [time_range(gte=first)]}}
        rows = {}
        while True:
            page = self.call("/points/scroll", "POST", body)
            for p in page["points"]:
                rows[p["id"]] = p["payload"]["revision"]
            if page["next_page_offset"] is None:
                return rows
            body["offset"] = page["next_page_offset"]

    def write(self, points, removed=()):
        self.client.write(self.name, points, removed)

    def baseline(self, n=2000):
        # UUIDv5 IDs are distributed independently of time and symbol. Take a repeatable sample.
        sample = self.call("/points/scroll", "POST", {"limit": n, "with_vector": False,
                                                      "with_payload": ["end_ms"]})["points"]
        base = []
        for i in range(0, len(sample), 16):
            searches = []
            for p in sample[i:i+16]:
                t = p["payload"]["end_ms"]
                searches.append({"query": p["id"], "limit": K_BASE, "params": ANN,
                                 "filter": {"must_not": [time_range(gte=t-HOUR, lte=t+HOUR)]}})
            results = self.call("/points/query/batch", "POST", {"searches": searches}, timeout=90)
            for result in results:
                if len(result["points"]) >= K_BASE:
                    base.append(result["points"][K_BASE - 1]["score"])
        return sorted(base)

    def nearest(self, q, start, stop, threshold):
        body = {"query": q, "filter": {"must": [time_range(gte=start, lte=stop)]},
                "with_payload": ["symbol", "end_ms", "revision"], "with_vector": False}
        # 201 distinct ANN matches already prove 'more than 200'. Otherwise verify the
        # count in Qdrant with exact search, increasing the limit only if necessary.
        limit, exact = 256, False
        while True:
            params = {"exact": True} if exact else ANN
            hits = self.call("/points/query", "POST", body | {"params": params, "limit": limit},
                             timeout=4)["points"]
            count, cases = distinct(hits, threshold)
            if count > COUNT_MAX:
                break
            if exact and (len(hits) < limit or limit == MAX_HITS or
                          (len(cases) >= CASES and hits[-1]["score"] > threshold)):
                break
            if len(hits) == limit and hits[-1]["score"] <= threshold:
                limit = min(limit * 2, MAX_HITS)
            exact = True
        if len(hits) < K_BASE:
            return None
        return hits[K_BASE - 1]["score"], count, cases, exact

    def details(self, cases):
        ids = [h["id"] for h in cases]
        ids += [window_id(h["payload"]["symbol"], h["payload"]["end_ms"] + HOUR) for h in cases]
        rows = self.call("/points", "POST", {"ids": ids, "with_payload": True, "with_vector": True},
                         timeout=3)
        return {r["id"]: r for r in rows}
