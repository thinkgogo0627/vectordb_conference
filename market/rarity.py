"""기능 2. python -m market.rarity build 또는 python -m market.rarity (127.0.0.1:8781)."""
from __future__ import annotations

import argparse
import json
import logging
import os
import threading
import time
import uuid
from bisect import bisect_left
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlencode, urlparse
from urllib.request import urlopen

import numpy as np
import psycopg

from .config import ROOT
from .features import MIN, NB, P_CLIP, Ref, state_vector
from .qdrant_store import revision
from .rarity_store import COUNT_MAX, HOUR, STEP, WindowStore, time_range, window_id
from .store import DSN

DAYS = 30
DAY = 24 * HOUR
STATE = ROOT / "data/market/rarity-state.json"
LEGACY = ROOT / "data/market/rarity.npz"
WORKER = os.environ.get("MARKET_WORKER_URL", "http://127.0.0.1:8780")
SOURCES = {"crypto": "upbit", "us_equity": "alpaca"}


def utc(ms):
    return datetime.fromtimestamp(int(ms) / 1000, timezone.utc)


def windows(bars, ref, asset, first, end):
    """first 이상 end 이하의 완결된 10분 눈금만 생성한다."""
    if not bars:
        return
    minutes = sorted(bars)
    first = max(first, minutes[0] + MIN)
    end = min(end, minutes[-1] + HOUR)
    for t in range((first + STEP - 1) // STEP * STEP, end + 1, STEP):
        left, right = bisect_left(minutes, t - HOUR), bisect_left(minutes, t)
        if left == right:
            continue
        window = {m: bars[m] for m in minutes[left:right]}
        vec, info = state_vector(window, t, ref, asset)
        if vec is not None:
            yield t, vec, info["close"] / info["c0"] - 1


@dataclass
class History:
    asset: str
    symbols: list[str]
    counts: dict[int, int]
    end: int
    base: list[float]
    base_day: int

    def describe(self):
        return {"collection": "market_" + WindowStore(self.asset).name,
                "windows": sum(self.counts.values()), "samples": len(self.base), "end": utc(self.end).isoformat(),
                "from": utc(min(self.counts) - HOUR).isoformat() if self.counts else None,
                "to": utc(max(self.counts)).isoformat() if self.counts else None}

    def compare(self, current):
        tq = int(datetime.fromisoformat(current["as_of"]).timestamp() * 1000)
        start, stop = max(tq, self.end) - DAYS * DAY, min(tq - HOUR, self.end)
        times = [t for t in self.counts if start <= t <= stop]
        short = {"error": "비교할 과거 구간이 부족합니다", "reason": "short_history"}
        if not self.base or not times:
            return short
        db = WindowStore(self.asset)
        limit = float(np.quantile(self.base, .95))
        for _ in range(2):
            result = db.nearest(current["vector"], start, stop, limit)
            if result is None:
                return short
            d10, count, hits, exact = result
            rows = db.details(hits)
            # 정정이 두 조회 사이에 들어오면 거리와 차트가 같은 버전이 되도록 다시 읽는다.
            if all(h["id"] in rows and rows[h["id"]]["payload"]["revision"] == h["payload"]["revision"]
                   for h in hits):
                break
        else:
            raise RuntimeError("과거 사례 갱신 중")
        top = (len(self.base) - bisect_left(self.base, d10)) / len(self.base)
        cases = []
        for hit in hits:
            p = hit["payload"]
            t, symbol = p["end_ms"], p["symbol"]
            row = rows[hit["id"]]
            after = rows.get(window_id(symbol, t + HOUR))
            following = after["payload"]["ret60"] if after and t + HOUR <= tq else None
            cases.append({"symbol": symbol, "asset_class": self.asset, "as_of": utc(t).isoformat(),
                          "distance": round(hit["score"], 4), "within": hit["score"] <= limit,
                          "ret60": row["payload"]["ret60"], "path": path(row["vector"]), "next_ret60": following})
        return {"top": top, "d10": d10, "limit": limit, "count": min(count, COUNT_MAX), "exact": exact,
                "more": count > COUNT_MAX, "cases": cases, "path": path(current["vector"]),
                "history": {"from": utc(min(times) - HOUR).isoformat(), "to": utc(max(times)).isoformat(),
                            "windows": sum(self.counts[t] for t in times)}}


def path(vector):
    return [v * P_CLIP for v in vector[:NB]]


class HistoryMismatch(RuntimeError):
    pass


def upload(db, asset, symbols, end, records, old=None, first=None):
    """전체 구축은 새로 쓴 포인트를 표시한 후 이전 잔여분을 정리한다."""
    cutoff = end - DAYS * DAY
    counts = Counter()
    existing = {}
    run = uuid.uuid4().hex
    if old:
        existing = db.recent(first)
        counts.update({t: n for t, n in old.counts.items() if cutoff <= t < first})
    batch = []
    written = 0
    for symbol, t, vec, ret in records:
        counts[t] += 1
        pid = window_id(symbol, t)
        token = revision(vec, t) + ":" + str(float(np.float32(ret)))
        if existing.pop(pid, None) == token:
            continue
        batch.append({"id": pid, "vector": vec.tolist(),
                      "payload": {"symbol": symbol, "end_ms": t, "ret60": float(ret),
                                  "revision": token, "run": run}})
        if len(batch) >= 512:
            db.write(batch)
            written += len(batch)
            batch.clear()
            if written % 51200 == 0:
                logging.info("%s %d개 적재", asset, written)
    db.write(batch, list(existing))
    if old:
        db.delete_filter({"must": [time_range(lt=cutoff)]})
    elif db.count() > sum(counts.values()):
        db.delete_filter({"must_not": [{"key": "run", "match": {"value": run}}]})
    if db.count() != sum(counts.values()):
        raise HistoryMismatch(f"{asset} 과거 구간 수 불일치")
    day = end // DAY
    base = old.base if old and old.base_day == day and old.base else db.baseline()
    return History(asset, symbols, dict(counts), end, base, day)


def records_from_db(conn, source, asset, refs, first, end):
    for symbol, sigma, volumes, fill in refs:
        rows = conn.execute("""SELECT minute_ts,o,h,l,c,v FROM bars_1m
                               WHERE source=%s AND symbol=%s AND minute_ts >= %s AND minute_ts < %s""",
                            (source, symbol, utc(first - HOUR), utc(end)))
        bars = {int(m.timestamp()) * 1000: values for m, *values in rows}
        ref = Ref(sigma, np.asarray(volumes), fill, True)
        for t, vec, ret in windows(bars, ref, asset, first, end):
            yield symbol, t, vec, ret


def refresh(conn, asset, old=None):
    source = SOURCES[asset]
    last = conn.execute("SELECT max(minute_ts) FROM bars_1m WHERE source=%s", (source,)).fetchone()[0]
    if last is None:
        return None
    end = (int(last.timestamp()) * 1000 + MIN) // STEP * STEP
    refs = conn.execute("""SELECT symbol, sigma5, vref, fill5 FROM symbol_ref
                           WHERE source=%s AND in_universe ORDER BY symbol""", (source,)).fetchall()
    symbols = [r[0] for r in refs]
    if not symbols:
        raise ValueError(f"{asset} 대상 종목 없음")
    db = WindowStore(asset)
    db.prepare()
    # 휴장·중단 뒤에는 이전 끝 시각부터 따라잡는다. 30일치가 모두 만료된 경우만 새로 시작한다.
    if old and (old.symbols != symbols or not old.end <= end < old.end + DAYS * DAY):
        old = None
    first = max(end - DAYS * DAY, old.end - 2 * HOUR) if old else end - DAYS * DAY
    records = records_from_db(conn, source, asset, refs, first, end)
    try:
        return upload(db, asset, symbols, end, records, old, first)
    except HistoryMismatch:
        # 부분 쓰기 후에는 먼저 같은 구간을 재시도한다. 과거 데이터 자체가 유실된 경우만 재구축한다.
        if not old:
            raise
        logging.warning("%s 구간 수 불일치, DB에서 전체 재구축", asset)
        records = records_from_db(conn, source, asset, refs, end - DAYS * DAY, end)
        return upload(db, asset, symbols, end, records)


def migrate(source):
    """이전 버전의 npz를 자산군별로 한 번 읽는다. 기존 거리 표본은 사용하지 않는다."""
    histories = {}
    with np.load(source, allow_pickle=False) as data:
        for asset in SOURCES:
            prefix = asset + "_"
            if prefix + "symbols" not in data:
                continue
            symbols = data[prefix + "symbols"].tolist()
            end = int(data[prefix + "end"])
            rows = zip(*(data[prefix + k] for k in ("S", "T", "X", "returns")), strict=True)
            db = WindowStore(asset)
            db.prepare()
            records = ((symbols[int(i)], int(t), vec, float(ret)) for i, t, vec, ret in rows)
            histories[asset] = upload(db, asset, symbols, end, records)
            logging.info("%s %s", asset, histories[asset].describe())
    if not histories:
        raise ValueError("이관할 과거 데이터가 없습니다")
    return histories


def save(target, histories):
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(f".{os.getpid()}.tmp")
    tmp.write_text(json.dumps({k: asdict(h) for k, h in histories.items()}, allow_nan=False), encoding="utf-8")
    tmp.replace(target)


def load(target):
    out = {}
    for asset, fields in json.loads(target.read_text(encoding="utf-8")).items():
        fields["counts"] = {int(k): n for k, n in fields["counts"].items()}
        out[asset] = History(**fields)
    return out


def build(previous):
    histories = {}
    with psycopg.connect(DSN, autocommit=True, connect_timeout=5) as conn:
        for asset in SOURCES:
            h = refresh(conn, asset, previous.get(asset))
            if h is not None:
                histories[asset] = h
                logging.info("%s %s", asset, h.describe())
    if not histories:
        raise ValueError("과거 구간을 만들 1분봉이 없습니다")
    return histories


class Service:
    def __init__(self):
        self.histories = {}
        self.updated = None
        self.failed = False
        self.slots = threading.BoundedSemaphore(3)

    def update_loop(self):
        if STATE.exists():
            try:
                self.histories = load(STATE)
                self.updated = utc(STATE.stat().st_mtime * 1000).isoformat()
            except Exception:
                logging.exception("과거 파일을 읽지 못해 다시 만듭니다")
        while True:
            try:
                fresh = build(self.histories)
                save(STATE, fresh)
                self.histories = fresh
                self.updated = datetime.now(timezone.utc).isoformat()
                self.failed = False
            except Exception:
                logging.exception("과거 구간 갱신 실패")
                self.failed = True
            # 분봉 마감과 수집 지연을 기다린 뒤 같은 눈금을 갱신한다.
            time.sleep(30 if self.failed or not self.histories else 600 - (time.time() - 15) % 600)

    def query(self, symbol, at):
        url = WORKER + "/vector?" + urlencode({"symbol": symbol, "at": at})
        with urlopen(url, timeout=3) as response:
            current = json.load(response)
        if "error" in current:
            return current
        asset = current["asset_class"]
        h = self.histories.get(asset)
        meta = {k: v for k, v in current.items() if k != "vector"}
        if h is None:
            if not self.updated:
                return meta | {"error": "과거 구간을 준비하고 있습니다", "reason": "building"}
            return meta | {"error": "비교할 과거 구간이 부족합니다", "reason": "short_history"}
        return meta | h.compare(current)

    def status(self):
        return {"backend": "qdrant", "updated": self.updated, "refresh_failed": self.failed,
                "history": {k: h.describe() for k, h in self.histories.items()}}


def handler(service):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            url = urlparse(self.path)
            params = parse_qs(url.query)
            status = 200
            if url.path == "/status":
                body = service.status()
            elif url.path != "/rarity":
                self.send_error(404)
                return
            elif not service.slots.acquire(blocking=False):
                status, body = 503, {"error": "조회가 많습니다"}
            else:
                try:
                    body = service.query(params.get("symbol", [""])[0], params.get("at", ["auto"])[0])
                except Exception:
                    logging.exception("희귀도 조회 실패")
                    status, body = 502, {"error": "과거 사례를 조회할 수 없습니다"}
                finally:
                    service.slots.release()
            data = json.dumps(body, allow_nan=False).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["build", "migrate", "serve"], default="serve", nargs="?")
    parser.add_argument("--port", type=int, default=8781)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    if args.action == "migrate":
        save(STATE, migrate(LEGACY))
        return
    if args.action == "build":
        save(STATE, build({}))
        return
    service = Service()
    with ThreadingHTTPServer(("127.0.0.1", args.port), handler(service)) as server:
        threading.Thread(target=service.update_loop, daemon=True).start()
        server.serve_forever()


if __name__ == "__main__":
    main()
