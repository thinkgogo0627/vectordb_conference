"""기능 2. python -m market.rarity build 또는 python -m market.rarity (127.0.0.1:8781)."""
from __future__ import annotations

import argparse
import json
import logging
import os
import threading
import time
from bisect import bisect_left
from dataclasses import dataclass, field
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlencode, urlparse
from urllib.request import urlopen

import numpy as np
import psycopg

from .config import ROOT
from .features import DIM, MIN, NB, P_CLIP, Ref, state_vector
from .store import DSN

DAYS, STEP, HOUR = 30, 10 * MIN, 60 * MIN
DAY = 24 * HOUR
CASES, K_BASE, COUNT_MAX = 10, 10, 200
CACHE = ROOT / "data/market/rarity.npz"
WORKER = os.environ.get("MARKET_WORKER_URL", "http://127.0.0.1:8780")
SOURCES = {"crypto": "upbit", "us_equity": "alpaca"}


def utc(ms):
    return datetime.fromtimestamp(int(ms) / 1000, timezone.utc)


def distances(X, n2, q):
    # 짧은 벡터의 전수조사에 BLAS가 여러 코어를 점유하지 않게 한다.
    d = np.einsum("ij,j->i", X, q)
    d *= -2
    d += n2
    d += q @ q
    return np.sqrt(np.maximum(d, 0, out=d), out=d)


def build_base(X, n2, T, n=2000, seed=0):
    if len(T) <= K_BASE:
        return np.empty(0, np.float32)
    sample = np.random.default_rng(seed).choice(len(T), min(n, len(T)), replace=False)
    out = []
    for i in sample:
        d = distances(X, n2, X[i])
        d[np.abs(T - T[i]) <= HOUR] = np.inf
        d.partition(K_BASE - 1)
        if np.isfinite(d[K_BASE - 1]):
            out.append(d[K_BASE - 1])
    return np.sort(np.asarray(out, np.float32))


def rarity(X, n2, T, S, q, tq, base):
    # 모든 종목에서 현재 창과 겹치는 시간 및 미래를 제외한다.
    eligible = (T <= tq - HOUR) & (T >= tq - DAYS * DAY)
    n = int(eligible.sum())
    if n < K_BASE or not len(base):
        return {"error": "비교할 과거 구간이 부족합니다", "reason": "short_history"}
    d = distances(X, n2, q)
    d[~eligible] = np.inf
    d10 = float(np.partition(d, K_BASE - 1)[K_BASE - 1])
    limit = float(np.quantile(base, .95))
    top = float(np.mean(base >= d10))
    # 기준 안의 사례가 0개여도 가장 가까운 10개는 따로 보여 준다.
    # 겹친 창 때문에 10개를 못 채우면 탐색 범위를 늘린다.
    size = min(n, 256)
    while True:
        near = np.argpartition(d, size - 1)[:size]
        groups, cases, count = {}, [], 0
        for i in near[np.lexsort((T[near], S[near], d[near]))]:
            within = float(d[i]) <= limit
            if not within and len(cases) == CASES:
                break
            times = groups.setdefault(int(S[i]), [])
            if any(abs(int(T[i]) - t) <= HOUR for t in times):
                continue
            times.append(int(T[i]))
            count += int(within)
            if len(cases) < CASES:
                cases.append((int(i), float(d[i])))
            if count > COUNT_MAX:
                break
        if size == n or count > COUNT_MAX or (len(cases) == CASES and float(d[near].max()) > limit):
            break
        size = min(n, size * 2)
    times = T[eligible]
    return {"top": top, "d10": d10, "limit": limit, "count": min(count, COUNT_MAX),
            "more": count > COUNT_MAX, "cases": cases,
            "history": {"from": utc(times.min() - HOUR).isoformat(),
                        "to": utc(times.max()).isoformat(), "windows": n}}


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
    symbols: list[str]
    X: np.ndarray
    T: np.ndarray
    S: np.ndarray
    returns: np.ndarray
    end: int
    base: np.ndarray
    base_day: int
    n2: np.ndarray = field(init=False)

    def __post_init__(self):
        self.n2 = np.einsum("ij,ij->i", self.X, self.X)

    def describe(self):
        return {"windows": len(self.T), "samples": len(self.base), "end": utc(self.end).isoformat(),
                "from": utc(self.T.min() - HOUR).isoformat() if len(self.T) else None,
                "to": utc(self.T.max()).isoformat() if len(self.T) else None}

    def compare(self, current):
        q = np.asarray(current["vector"], np.float32)
        tq = int(datetime.fromisoformat(current["as_of"]).timestamp() * 1000)
        result = rarity(self.X, self.n2, self.T, self.S, q, tq, self.base)
        if "error" in result:
            return result
        cases = []
        for i, distance in result["cases"]:
            t, s = int(self.T[i]), int(self.S[i])
            after = np.flatnonzero((self.T == t + HOUR) & (self.S == s))
            following = float(self.returns[after[0]]) if len(after) and t + HOUR <= tq else None
            cases.append({"symbol": self.symbols[s], "asset_class": current["asset_class"],
                          "as_of": utc(t).isoformat(), "distance": round(distance, 4),
                          "within": distance <= result["limit"], "ret60": float(self.returns[i]),
                          "path": (self.X[i, :NB] * P_CLIP).tolist(), "next_ret60": following})
        return result | {"cases": cases, "path": (q[:NB] * P_CLIP).tolist()}


def refresh(conn, asset, old=None):
    source = SOURCES[asset]
    last = conn.execute("SELECT max(minute_ts) FROM bars_1m WHERE source=%s", (source,)).fetchone()[0]
    if last is None:
        return None
    end = (int(last.timestamp()) * 1000 + MIN) // STEP * STEP
    refs = conn.execute("""SELECT symbol, sigma5, vref, fill5 FROM symbol_ref
                           WHERE source=%s AND in_universe ORDER BY symbol""", (source,)).fetchall()
    symbols = [r[0] for r in refs]
    if old and (old.symbols != symbols or end < old.end):
        old = None
    cutoff = end - DAYS * DAY
    first = max(cutoff, old.end - 2 * HOUR) if old else cutoff
    parts = []
    for sid, (symbol, sigma, volumes, fill) in enumerate(refs):
        rows = conn.execute("""SELECT minute_ts,o,h,l,c,v FROM bars_1m
                               WHERE source=%s AND symbol=%s AND minute_ts >= %s AND minute_ts < %s""",
                            (source, symbol, utc(first - HOUR), utc(end)))
        bars = {int(m.timestamp()) * 1000: values for m, *values in rows}
        ref = Ref(sigma, np.asarray(volumes), fill, True)
        data = list(windows(bars, ref, asset, first, end))
        if data:
            times, vectors, returns = zip(*data)
            parts.append((np.stack(vectors), np.asarray(times, np.int64),
                          np.full(len(data), sid, np.int32), np.asarray(returns, np.float32)))
    keep = np.flatnonzero((old.T >= cutoff) & (old.T < first)) if old else []
    if not parts and not len(keep):
        return None
    if len(keep):
        # 이전 배열에서 새 배열로 직접 옮겨 30일치 임시 복사본을 만들지 않는다.
        size = len(keep) + sum(len(p[1]) for p in parts)
        def merge(index, src):
            out = np.empty((size, *src.shape[1:]), dtype=src.dtype)
            np.take(src, keep, axis=0, out=out[:len(keep)], mode="clip")
            if parts:
                np.concatenate([p[index] for p in parts], out=out[len(keep):])
            return out
        X, T, S, returns = (merge(i, a) for i, a in enumerate((old.X, old.T, old.S, old.returns)))
    else:
        X, T, S, returns = (np.concatenate(columns) for columns in zip(*parts))
    del parts
    day = end // DAY
    recalc = old is None or old.base_day != day or not len(old.base)
    history = History(symbols, X, T, S, returns, end, np.empty(0) if recalc else old.base, day)
    if recalc:
        history.base = build_base(X, history.n2, T)
    return history


def save(path, histories):
    path.parent.mkdir(parents=True, exist_ok=True)
    arrays = {}
    for asset, h in histories.items():
        for key in ("symbols", "X", "T", "S", "returns", "end", "base", "base_day"):
            arrays[asset + "_" + key] = getattr(h, key)
    tmp = path.with_suffix(f".{os.getpid()}.tmp")
    with tmp.open("wb") as f:
        np.savez(f, **arrays)
    tmp.replace(path)


def load(path):
    out = {}
    with np.load(path, allow_pickle=False) as data:
        for asset in SOURCES:
            prefix = asset + "_"
            if prefix + "symbols" in data:
                fields = {k[len(prefix):]: data[k] for k in data.files if k.startswith(prefix)}
                fields["symbols"] = fields["symbols"].tolist()
                for name in ("end", "base_day"):
                    fields[name] = int(fields[name])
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
    return histories


class Service:
    def __init__(self):
        self.histories = {}
        self.updated = None
        self.failed = False
        self.slots = threading.BoundedSemaphore(3)

    def update_loop(self):
        if CACHE.exists():
            try:
                self.histories = load(CACHE)
                self.updated = utc(CACHE.stat().st_mtime * 1000).isoformat()
            except Exception:
                logging.exception("과거 파일을 읽지 못해 다시 만듭니다")
        while True:
            try:
                fresh = build(self.histories)
                save(CACHE, fresh)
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
        return {"updated": self.updated, "refresh_failed": self.failed,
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
    parser.add_argument("action", choices=["build", "serve"], default="serve", nargs="?")
    parser.add_argument("--port", type=int, default=8781)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    if args.action == "build":
        save(CACHE, build({}))
        return
    service = Service()
    with ThreadingHTTPServer(("127.0.0.1", args.port), handler(service)) as server:
        threading.Thread(target=service.update_loop, daemon=True).start()
        server.serve_forever()


if __name__ == "__main__":
    main()
