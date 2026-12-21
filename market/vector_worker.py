"""⑤·⑥ 벡터 워커: CDC(market.public.bars_1m) → 종목별 최근 1분봉 → 30차원 상태 벡터 → 현재 상태 인덱스(Flat).
기능 1 "지금 비슷하게 움직이는 종목"과 기능 3(a) "관심 종목과 비슷한 종목"을 HTTP로 제공한다.

    python -m market.vector_worker                     # http://localhost:8780
    curl "localhost:8780/similar?symbol=KRW-BTC&k=10&scope=all"
    curl "localhost:8780/recommend?symbols=NVDA,KRW-BTC&exclude=AMD&k=10"
    curl "localhost:8780/symbol?symbol=KRW-BTC"
    curl "localhost:8780/moves"
    curl "localhost:8780/status"

- 시작: Kafka 끝 오프셋을 먼저 잡고 → DB에서 최근 80분 1분봉을 읽은 뒤 → 잡아 둔 오프셋부터 CDC를 소비한다.
  그 사이에 바뀐 행은 CDC로 다시 오며, 수신 시각(recv_ts)이 더 늦은 값만 반영하므로 결과가 같다.
- 소스(업비트·Alpaca)마다 지금 시각 t = 들어온 가장 늦은 1분봉 + 1분. t가 바뀌고 그 소스의 메시지가 1초 동안
  멈추면(한 분의 봉이 다 들어옴) 그 소스 종목 전부를 다시 계산한다. 지난 분의 정정이 오면 그 종목만 다시 계산한다.
- 현재 상태 인덱스는 종목당 벡터 1개, 약 2,300개라 Flat(전수조사)으로 둔다. 매분 통째로 바뀌므로 꺼두기를 쓰지 않는다.
- 미국 장이 닫혀 있을 때를 위해 "마지막 미국 장" 시점(at=close)을 따로 둔다: 마지막 정규장의 끝 60분으로 미국 주식과
  코인을 둘 다 계산한다. 같은 60분끼리만 비교하고, 지금 코인과 어제 주식을 섞지 않는다.
- 같은 기초자산(market.pairs: BTC ↔ IBIT, NVDA ↔ NVDL)은 결과에서 접는다. 시작할 때 symbol_pair를 읽는다.
- 결과마다 평소 짝 순위(usual_rank)를 붙인다: 최근 20거래일 상관 상위 50위 안이면 순위, 아니면 null(이번 1시간만 유사).
- 지연: 1분봉마다 (인덱스에 반영된 시각 − 수집기 수신 시각), (반영 − bar_builder 쓰기)를 호스트 시계로 잰다.
"""
from __future__ import annotations

import argparse
import json
import os
import threading
import time
import uuid
from collections import defaultdict, deque
from datetime import datetime, timezone
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from urllib.parse import parse_qs, urlparse

import numpy as np
from confluent_kafka import Consumer, TopicPartition

from . import config as C
from . import pairs
from .cdc import TOPIC
from .features import DIM, MIN, WIN_MIN, Ref, state_vector, us_session_ms
from .store import Store
from .qdrant_store import QdrantStore

KEEP_MIN = 80
SETTLE_S = 1.0
OLD_MS = 15 * MIN                  # 추천: 가장 최신 소스보다 이만큼 뒤처진 벡터는 '지금'이 아니다 (장 마감한 미국 주식)


def _ms(ts) -> int:
    if isinstance(ts, str):
        return int(datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp() * 1000)
    return int(ts.timestamp() * 1000)


class Worker:
    def __init__(self, store: Store | None = None, search: QdrantStore | None = None):
        self.search = search
        self.retry_search_at = 0.0
        self.lock = threading.Lock()
        self.worker_id = str(uuid.uuid4())
        self.versions = {"now": 0, "close": 0}
        self.store = store if store is not None else Store()
        self.refs: dict[tuple[str, str], Ref] = {}
        self.cls: dict[tuple[str, str], str] = {}
        self.bars: dict[tuple[str, str], dict[int, tuple]] = defaultdict(dict)
        self.recv: dict[tuple[str, str, int], int] = {}
        self.t_src: dict[str, int] = {}
        self.computed_t: dict[str, int] = {}
        self.last_msg_wall: dict[str, float] = {}
        self.dirty: set[tuple[str, str]] = set()
        self.pending_lat: list[tuple[str, int, int]] = []        # (source, recv_ts, built_ts) 아직 반영 전
        self.lat = {"upbit": deque(maxlen=5000), "alpaca": deque(maxlen=5000)}
        self.lat_built = {"upbit": deque(maxlen=5000), "alpaca": deque(maxlen=5000)}
        self.lat_cdc = {"upbit": deque(maxlen=5000), "alpaca": deque(maxlen=5000)}   # DB 쓰기 → CDC 도착
        self.index: dict[tuple[str, str], tuple[np.ndarray, int, int, dict]] = {}   # 벡터, t, 반영 시각, 정보
        self.reasons: dict[tuple[str, str], str] = {}
        self.mat = np.zeros((0, DIM), np.float32)
        self.keys: list[tuple[str, str]] = []
        self.stats = defaultdict(int)
        self.pairs: dict[tuple[str, str], dict[tuple[str, str], float]] = {}     # 같은 기초자산 후보 (market.pairs)
        self.usual: dict[tuple[str, str], dict[tuple[str, str], int]] = {}       # 평소 짝 순위 (market.pairs)
        self.usual_until: str | None = None

        self.close: SimpleNamespace | None = None       # 마지막 미국 장 시점. _view와 같은 모양
        self.was_live: bool | None = None

    # ---------- 시점 (지금 / 마지막 미국 장) ----------
    def _view(self, at: str) -> SimpleNamespace:
        """검색할 시점의 인덱스. self.lock을 잡고 부른다."""
        if at == "close" and self.close is not None:
            return self.close
        return SimpleNamespace(at="now", index=self.index, keys=self.keys, mat=self.mat, bars=self.bars,
                               computed_t=self.computed_t, reasons=self.reasons)

    def us_live(self) -> bool:
        """지금 시각의 미국 주식 벡터가 있나 (정규장, 개장 60분 뒤부터)."""
        t = self.computed_t.get("alpaca", 0)
        return t >= max(self.computed_t.values(), default=0) - OLD_MS and any(k[0] == "alpaca" for k in self.keys)

    def _pick(self, at: str, syms: list[str]) -> str:
        """auto: 미국 장이 닫혀 있고 미국 주식이 끼어 있으면 마지막 장, 아니면 지금."""
        if at != "auto":
            return at
        return "close" if not self.us_live() and any(("alpaca", s) in self.refs for s in syms) else "now"

    def _when(self, v: SimpleNamespace) -> dict:
        t = self.close.t if self.close else None
        return {"at": v.at, "us_live": self.us_live(),
                "close_at": datetime.fromtimestamp(t / 1000, timezone.utc).isoformat() if t else None,
                "usual_k": pairs.USUAL_K, "usual_until": self.usual_until}

    @staticmethod
    def last_us_t(cur) -> int | None:
        """마지막 미국 정규장의 끝 (ms). 개장 60분이 안 된 날은 건너뛴다.
        조기 폐장일은 폐장 뒤 봉이 드물게만 있으므로, 봉 수가 그날 중앙값의 절반 이상인 마지막 분으로 정한다."""
        before = datetime.now(timezone.utc)
        for _ in range(10):
            cur.execute("SELECT max(minute_ts) FROM bars_1m WHERE source = 'alpaca' AND symbol = 'SPY' AND minute_ts < %s", (before,))
            last = cur.fetchone()[0]
            if last is None:
                return None
            o, c = us_session_ms(_ms(last))
            before = datetime.fromtimestamp(o / 1000, timezone.utc)
            cur.execute("""SELECT minute_ts, count(*) FROM bars_1m WHERE source = 'alpaca' AND minute_ts >= %s AND minute_ts < %s
                           GROUP BY 1""", (before, datetime.fromtimestamp(c / 1000, timezone.utc)))
            n = {_ms(m): k for m, k in cur.fetchall()}
            if n:
                t = max(m for m, k in n.items() if k >= np.median(list(n.values())) / 2) + MIN
                if t - o >= WIN_MIN * MIN:
                    return t
        return None

    def build_close(self) -> None:
        with self.store.conn.cursor() as cur:
            t = self.last_us_t(cur)
            bars = defaultdict(dict)
            if t is not None:
                cur.execute("""SELECT source, symbol, minute_ts, o, h, l, c, v FROM bars_1m
                               WHERE minute_ts >= %s AND minute_ts < %s""",
                            (datetime.fromtimestamp(t / 1000 - WIN_MIN * 60, timezone.utc), datetime.fromtimestamp(t / 1000, timezone.utc)))
                for s, sym, m, *v in cur.fetchall():
                    bars[(s, sym)][_ms(m)] = tuple(v)
        self.store.conn.commit()
        if t is None:
            print("[vec] 마지막 미국 장: DB에 미국 데이터가 없다", flush=True)
            return
        self.set_close(t, bars)
        print(f"[vec] 마지막 미국 장 {datetime.fromtimestamp(t / 1000, timezone.utc):%m-%d %H:%M} UTC 기준 인덱스 {len(self.close.keys)}", flush=True)

    def set_close(self, t: int, bars: dict) -> None:
        index, reasons, now = {}, {}, int(time.time() * 1000)
        for k, ref in self.refs.items():
            if not ref.in_universe:
                continue
            vec, info = state_vector(bars.get(k, {}), t, ref, self.cls[k])
            reasons[k] = info["reason"]
            if vec is not None:
                index[k] = (vec, t, now, info)
        mat = np.stack([x[0] for x in index.values()]) if index else np.zeros((0, DIM), np.float32)
        v = SimpleNamespace(at="close", t=t, index=index, keys=list(index), mat=mat, bars=bars,
                            computed_t={"upbit": t, "alpaca": t}, reasons=reasons)
        with self.lock:
            self.close = v
            self.versions["close"] += 1

    def watch_close(self) -> None:
        """시작할 때 장이 닫혀 있거나, 열려 있다가 닫히면 마지막 장 시점을 다시 만든다."""
        live = self.us_live()
        if not live and self.was_live is not False:
            self.build_close()
        self.was_live = live

    # ---------- 준비 ----------
    def load_pairs(self) -> None:
        self.pairs = pairs.load(self.store)
        n = sum(len(d) for d in self.pairs.values()) // 2
        print(f"[vec] 같은 기초자산 쌍 {n}개 (상품군 목록 + |상관| >= {pairs.AUTO_CORR})", flush=True)

    def load_usual(self) -> None:
        self.usual, self.usual_until = pairs.load_usual(self.store)
        print(f"[vec] 평소 짝 {len(self.usual)}종목 (~{self.usual_until}). 0이면 python -m market.pairs build", flush=True)

    def _usual(self, a: tuple[str, str], b: tuple[str, str]) -> dict:
        """a가 보기에 b는 평소 몇 위 짝인가. 순위 밖이면 null, 평소 짝을 계산하지 못한 종목이면 항목 자체가 없다."""
        return {"usual_rank": self.usual[a].get(b)} if a in self.usual else {}

    def same(self, a: tuple[str, str], b: tuple[str, str]) -> bool:
        return b in self.pairs.get(a, {})

    def load_refs(self) -> None:
        with self.store.conn.cursor() as cur:
            cur.execute("SELECT source, symbol, asset_class, sigma5, vref, fill5, in_universe FROM symbol_ref")
            for s, sym, ac, sg, vref, f, inu in cur.fetchall():
                self.refs[(s, sym)] = Ref(sg, np.array(vref, float), f, inu)
                self.cls[(s, sym)] = ac
        self.store.conn.commit()
        print(f"[vec] 평소 값 {len(self.refs)}종목, 오늘 목록 {sum(r.in_universe for r in self.refs.values())}종목", flush=True)

    def bootstrap(self) -> None:
        with self.store.conn.cursor() as cur:
            for s in ("upbit", "alpaca"):
                # 소스별 가장 늦은 분: 최근 하루 안에서 찾는다 (minute_ts 인덱스를 타게)
                cur.execute("SELECT max(minute_ts) FROM bars_1m WHERE minute_ts > now() - interval '4 days' AND source = %s", (s,))
                last = cur.fetchone()[0]
                if last is None:
                    continue
                cur.execute("""SELECT b.symbol, b.minute_ts, b.o, b.h, b.l, b.c, b.v, b.recv_ts FROM bars_1m b
                               JOIN symbol_ref r ON r.source = b.source AND r.symbol = b.symbol AND r.in_universe
                               WHERE b.source = %s AND b.minute_ts > %s - make_interval(mins => %s)""", (s, last, KEEP_MIN))
                for sym, m, o, h, l, c, v, rv in cur.fetchall():
                    ms = _ms(m)
                    self.bars[(s, sym)][ms] = (o, h, l, c, v)
                    self.recv[(s, sym, ms)] = rv
                    self.t_src[s] = max(self.t_src.get(s, 0), ms + MIN)
        self.store.conn.commit()
        for s, t in self.t_src.items():
            self.recompute(s, t, all_symbols=True)
        print(f"[vec] 시작 상태: {{{', '.join(f'{s}: t={datetime.fromtimestamp(t / 1000, timezone.utc):%H:%M}' for s, t in self.t_src.items())}}} "
              f"인덱스 {len(self.index)}", flush=True)

    # ---------- CDC ----------
    def on_change(self, after: dict) -> None:
        s, sym = after["source"], after["symbol"]
        key = (s, sym)
        if key not in self.refs or not self.refs[key].in_universe:
            self.stats["skipped_not_universe"] += 1
            return
        m = _ms(after["minute_ts"])
        rv = int(after["recv_ts"])
        if self.recv.get((s, sym, m), -1) > rv:
            self.stats["older_ignored"] += 1
            return
        self.recv[(s, sym, m)] = rv
        self.bars[key][m] = (after["o"], after["h"], after["l"], after["c"], after["v"])
        self.last_msg_wall[s] = time.time()
        if rv > 0:
            self.pending_lat.append((s, rv, int(after["built_ts"])))
            self.lat_cdc[s].append(int(self.last_msg_wall[s] * 1000) - int(after["built_ts"]))
        if m + MIN > self.t_src.get(s, 0):
            self.t_src[s] = m + MIN
        elif m + MIN <= self.computed_t.get(s, 0):
            self.dirty.add(key)                          # 이미 계산한 분의 정정
            self.stats["corrections"] += 1

    def tick(self) -> None:
        now = time.time()
        for s, t in list(self.t_src.items()):
            if t != self.computed_t.get(s) and now - self.last_msg_wall.get(s, 0) >= SETTLE_S:
                self.recompute(s, t, all_symbols=True)
        if self.dirty:
            for s in {k[0] for k in self.dirty}:
                self.recompute(s, self.computed_t.get(s, self.t_src[s]), all_symbols=False)

    def recompute(self, s: str, t: int, all_symbols: bool) -> None:
        keys = [k for k in self.refs if k[0] == s and self.refs[k].in_universe] if all_symbols else \
            [k for k in self.dirty if k[0] == s]
        built_at = int(time.time() * 1000)
        n_ok = 0
        with self.lock:
            for k in keys:
                b = self.bars.get(k, {})
                for m in [m for m in b if m < t - KEEP_MIN * MIN]:
                    del b[m]
                    self.recv.pop((k[0], k[1], m), None)
                vec, info = state_vector(b, t, self.refs[k], self.cls[k])
                self.reasons[k] = info["reason"]
                if vec is None:
                    self.index.pop(k, None)
                else:
                    self.index[k] = (vec, t, built_at, info)
                    n_ok += 1
            self.dirty -= set(keys)
            self.keys = list(self.index)
            self.mat = np.stack([self.index[k][0] for k in self.keys]) if self.keys else np.zeros((0, DIM), np.float32)
            self.versions["now"] += 1
            done = [p for p in self.pending_lat if p[0] == s]
            self.pending_lat = [p for p in self.pending_lat if p[0] != s]
            for _, rv, bt in done:
                self.lat[s].append(built_at - rv)
                self.lat_built[s].append(built_at - bt)
        self.computed_t[s] = max(self.computed_t.get(s, 0), t)
        self.stats[f"recompute_{s}"] += 1
        if all_symbols:
            l = np.array(self.lat[s]) if self.lat[s] else None
            print(f"[vec] {s} t={datetime.fromtimestamp(t / 1000, timezone.utc):%H:%M} 유효 {n_ok}/{len(keys)} "
                  f"인덱스 전체 {len(self.keys)}"
                  + (f" | 수집기 수신→검색 가능 p50 {np.percentile(l, 50) / 1000:.2f}s p95 {np.percentile(l, 95) / 1000:.2f}s"
                     if l is not None else ""), flush=True)

    def _item(self, v: SimpleNamespace, kk: tuple[str, str], dist: float, now: int) -> dict:
        _, t, built, info = v.index[kk]
        return {"symbol": kk[1], "asset_class": self.cls[kk], "distance": round(float(dist), 4),
                "ret60": round(info["close"] / info["c0"] - 1, 6),              # 창 60분 동안의 등락
                "as_of": datetime.fromtimestamp(t / 1000, timezone.utc).isoformat(),
                "indexed_s_ago": round((now - built) / 1000, 1)}

    def _search_view(self, at, symbols):
        # 네트워크 대기 중 CDC를 막지 않는다. mat, keys와 각 벡터는 갱신 시 교체한다.
        with self.lock:
            v = self._view(self._pick(at, symbols))
            frozen = SimpleNamespace(at=v.at, keys=v.keys, mat=v.mat, index=v.index.copy(),
                                     computed_t=v.computed_t.copy(), reasons=v.reasons.copy())
            return frozen, self._when(v)

    def _distances(self, v, idx, queries):
        if self.search is not None and len(idx) and time.monotonic() >= self.retry_search_at:
            try:
                scores = self.search.distances(v, idx, queries)
            except (OSError, HTTPException, KeyError, ValueError, TypeError) as error:
                with self.lock:
                    self.stats["search_fallback_" + type(error).__name__] += 1
                    if isinstance(error, (OSError, HTTPException)):
                        self.retry_search_at = time.monotonic() + 3
            else:
                with self.lock:
                    self.stats["search_qdrant"] += 1
                return scores
        with self.lock:
            self.stats["search_numpy"] += 1
        q = np.stack([v.index[key][0] for key in queries])
        return np.linalg.norm(v.mat[idx][:, None, :] - q[None, :, :], axis=2)

    # ---------- 검색 (기능 1) ----------
    def similar(self, symbol: str, k: int, scope: str, include_stale: bool, fold: bool = True,
                at: str = "now") -> dict:
        """가까운 순 top-k. fold면 같은 기초자산을 접는다:
        - 질의와 같은 기초자산(BTC → IBIT)은 결과에서 빼고 same_underlying에 따로 둔다.
        - 결과끼리 같은 기초자산이면(IBIT, FBTC) 먼저 나온 것 하나만 남기고 나머지는 그 항목의 same_underlying에 넣는다."""
        v, when = self._search_view(at, [symbol])
        key = next((kk for kk in v.keys if kk[1] == symbol), None)
        if key is None:
            src = next((kk for kk in self.refs if kk[1] == symbol), None)
            return when | {"symbol": symbol, "error": "벡터 없음",
                    "reason": v.reasons.get(src, "unknown_symbol" if src is None else "no_data")}
        _, tq, built_q, _ = v.index[key]
        fresh_t = dict(v.computed_t)
        mask = np.ones(len(v.keys), bool)
        for i, kk in enumerate(v.keys):
            vec_t = v.index[kk][1]
            if kk == key or (scope != "all" and self.cls[kk] != scope):
                mask[i] = False
            elif not include_stale and vec_t < fresh_t.get(kk[0], vec_t):
                mask[i] = False
        idx = np.flatnonzero(mask)
        d = self._distances(v, idx, [key])[:, 0]
        o = np.argsort(d)
        now = int(time.time() * 1000)

        def item(i, dd):
            return self._item(v, v.keys[i], dd, now)

        res, same_q, kept = [], [], []                       # kept: (key, 결과 항목)
        for j in o:
            i, dd = idx[j], d[j]
            kk = v.keys[i]
            if fold and self.same(key, kk):
                c = self.pairs[key][kk]
                same_q.append(item(i, dd) | {"corr": None if c is None else round(c, 3)})
                continue
            if fold:
                host = next((x for x in kept if self.same(x[0], kk)), None)
                if host is not None:
                    host[1]["same_underlying"].append(kk[1])
                    continue
            if len(res) >= k:
                if not fold:
                    break
                continue                                     # 접을 것만 더 찾는다 (질의와 같은 기초자산)
            it = item(i, dd) | self._usual(key, kk) | ({"same_underlying": []} if fold else {})
            res.append(it)
            kept.append((kk, it))
        return when | {"symbol": symbol, "as_of": datetime.fromtimestamp(tq / 1000, timezone.utc).isoformat(),
                "indexed_s_ago": round((now - built_q) / 1000, 1), "candidates": int(len(idx)),
                "same_underlying": same_q, "results": res}

    # ---------- 추천 (기능 3 (a)) ----------
    def recommend(self, symbols: list[str], exclude: set[str], k: int, scope: str = "all",
                  at: str = "now") -> dict:
        """관심 종목 중 하나와 가장 가까운 순 top-k. because = 그 관심 종목.
        - 관심 종목, 그와 같은 기초자산, exclude(이미 본 종목)는 뺀다. 결과끼리 같은 기초자산이면 접는다 (기능 1과 같다).
        - 한 관심 종목이 결과를 다 차지하지 않게, 관심 종목마다 ceil(k / 관심 종목 수) + 1개까지만 넣는다.
        - 지금 벡터가 없는 관심 종목(장 마감, 거래 부족)은 unavailable에 이유와 함께 돌려준다."""
        v, when = self._search_view(at, symbols)
        newest = max(v.computed_t.values(), default=0)

        def is_now(kk):
            t = v.index[kk][1]
            return t >= v.computed_t.get(kk[0], t) and t >= newest - OLD_MS

        ref_of = {kk[1]: kk for kk in self.refs}
        watch = [ref_of[s] for s in dict.fromkeys(symbols) if s in ref_of]
        used = [kk for kk in watch if kk in v.index and is_now(kk)]
        unavailable = [{"symbol": kk[1], "reason": "old" if kk in v.index else self._reason(v, kk)}
                       for kk in watch if kk not in used]
        unavailable += [{"symbol": s, "reason": "unknown_symbol"} for s in dict.fromkeys(symbols) if s not in ref_of]
        out = when | {"used": [kk[1] for kk in used], "unavailable": unavailable, "candidates": 0, "results": []}
        if not used:
            return out
        wset = set(watch)
        idx = [i for i, kk in enumerate(v.keys)
               if kk not in wset and kk[1] not in exclude and (scope == "all" or self.cls[kk] == scope)
               and is_now(kk) and not any(self.same(w, kk) for w in watch)]
        out["candidates"] = len(idx)
        if not idx:
            return out
        D = self._distances(v, idx, used)
        best = D.argmin(axis=1)
        dist = D.min(axis=1)
        cap = -(-k // len(used)) + 1
        n_by = defaultdict(int)
        now = int(time.time() * 1000)
        kept = []
        for j in np.argsort(dist):
            kk = v.keys[idx[j]]
            host = next((x for x in kept if self.same(x[0], kk)), None)
            if host is not None:
                host[1]["same_underlying"].append(kk[1])
                continue
            if len(out["results"]) >= k or n_by[best[j]] >= cap:
                continue
            n_by[best[j]] += 1
            it = self._item(v, kk, dist[j], now) | self._usual(used[best[j]], kk) | {"because": used[best[j]][1], "same_underlying": []}
            out["results"].append(it)
            kept.append((kk, it))
        return out

    def _reason(self, v: SimpleNamespace, kk: tuple[str, str]) -> str:
        return v.reasons.get(kk, "no_data") if self.refs[kk].in_universe else "not_in_universe"

    def symbol(self, symbol: str, at: str = "now") -> dict:
        """한 종목의 최근 60분: 1분봉 종가, 등락, 벡터 상태."""
        with self.lock:
            v = self._view(self._pick(at, [symbol]))
            kk = next((x for x in self.refs if x[1] == symbol), None)
            if kk is None:
                return {"symbol": symbol, "error": "모르는 종목", "reason": "unknown_symbol"}
            bars = v.bars.get(kk, {})
            end = max(bars, default=0)
            pts = [[m, bars[m][3]] for m in sorted(bars) if m > end - 60 * MIN]
            return self._when(v) | {"symbol": symbol, "asset_class": self.cls[kk], "points": pts,
                    "reason": "ok" if kk in v.index else self._reason(v, kk),
                    "price": pts[-1][1] if pts else None,
                    "ret60": round(pts[-1][1] / bars[pts[0][0]][0] - 1, 6) if pts else None,
                    "as_of": datetime.fromtimestamp((end + MIN) / 1000, timezone.utc).isoformat() if pts else None}

    def moves(self) -> dict:
        """비교할 수 있는 종목의 60분 등락. 코인은 지금, 미국 주식은 장이 닫혀 있으면 마지막 장."""
        with self.lock:
            now, out = self._view("now"), {}
            us = now if self.us_live() else self.close
            for src, v in (("upbit", now), ("alpaca", us)):
                for kk in v.keys if v else []:
                    _, t, _, info = v.index[kk]
                    if kk[0] == src and t >= v.computed_t.get(src, t):
                        out[kk[1]] = round(info["close"] / info["c0"] - 1, 6)
            return self._when(now) | {"items": out}

    def vector(self, symbol, at):
        with self.lock:
            v = self._view(self._pick(at, [symbol]))
            key = next((k for k in self.refs if k[1] == symbol), None)
            meta = self._when(v) | {"symbol": symbol, "asset_class": self.cls.get(key)}
            if key not in v.index:
                reason = self._reason(v, key) if key else "unknown_symbol"
                return meta | {"error": "벡터 없음", "reason": reason}
            vec, t, _, info = v.index[key]
            return meta | {"as_of": datetime.fromtimestamp(t / 1000, timezone.utc).isoformat(),
                           "vector": vec.tolist(), "ret60": info["close"] / info["c0"] - 1}

    def vector_versions(self) -> dict:
        with self.lock:
            return {"worker_id": self.worker_id, "versions": self.versions.copy()}

    def snapshot(self, at: str) -> dict:
        # 교체만 하는 벡터 참조를 복사한다. 리스트 변환과 HTTP 전송은 잠금 밖에서 한다.
        with self.lock:
            version = self.versions[at]
            if not version:
                return {"ready": False}
            index = self.index if at == "now" else self.close.index
            rows = list(index.items())
        return {"ready": True, "worker_id": self.worker_id, "at": at, "version": version,
                "count": len(rows), "rows": [
                    {"source": s, "symbol": sym, "asset_class": self.cls[s, sym],
                     "as_of_ms": t, "built_at_ms": built, "vector": vec.tolist()}
                    for (s, sym), (vec, t, built, _) in rows]}

    def status(self) -> dict:
        def pct(dq):
            return {"p50_s": round(float(np.percentile(dq, 50)) / 1000, 3), "p95_s": round(float(np.percentile(dq, 95)) / 1000, 3),
                    "n": len(dq)} if dq else None
        with self.lock:
            by = defaultdict(int)
            for k in self.keys:
                by[self.cls[k]] += 1
            reasons = defaultdict(int)
            for k, r in self.reasons.items():
                reasons[r] += 1
            when = self._when(self._view("now"))
        return {"us_live": when["us_live"], "close_at": when["close_at"],
                "t": {s: datetime.fromtimestamp(t / 1000, timezone.utc).isoformat() for s, t in self.computed_t.items()},
                "index": dict(by), "reasons": dict(reasons), "stats": dict(self.stats),
                "collector_recv_to_searchable": {s: pct(d) for s, d in self.lat.items()},
                "bar_written_to_searchable": {s: pct(d) for s, d in self.lat_built.items()},
                "bar_written_to_cdc_arrival": {s: pct(d) for s, d in self.lat_cdc.items()}}


def serve(w: Worker, port: int) -> ThreadingHTTPServer:
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            u = urlparse(self.path)
            q = {k: v[0] for k, v in parse_qs(u.query).items()}
            at = q.get("at", "now")
            if u.path == "/similar":
                body = w.similar(q.get("symbol", ""), int(q.get("k", 10)), q.get("scope", "all"), q.get("stale") == "1",
                                 fold=q.get("fold", "1") != "0", at=at)
            elif u.path == "/recommend":
                body = w.recommend([x for x in q.get("symbols", "").split(",") if x],
                                   {x for x in q.get("exclude", "").split(",") if x}, int(q.get("k", 10)), q.get("scope", "all"), at)
            elif u.path == "/symbol":
                body = w.symbol(q.get("symbol", ""), at)
            elif u.path == "/moves":
                body = w.moves()
            elif u.path == "/status":
                body = w.status()
            elif u.path == "/vector":
                body = w.vector(q.get("symbol", ""), at)
            elif u.path == "/internal/vector-version":
                body = w.vector_versions()
            elif u.path == "/internal/vector-snapshot" and at in ("now", "close"):
                body = w.snapshot(at)
            else:
                self.send_response(404)
                self.end_headers()
                return
            data = json.dumps(body, ensure_ascii=False).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.end_headers()
            self.wfile.write(data)

    server = ThreadingHTTPServer(("127.0.0.1", port), H)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8780)
    ap.add_argument("--seconds", type=float, default=None)
    ap.add_argument("--search", choices=("qdrant", "numpy"), default=os.getenv("MARKET_SEARCH", "qdrant"))
    ap.add_argument("--qdrant", default=C.QDRANT_URL)
    a = ap.parse_args()
    w = Worker(search=QdrantStore(a.qdrant) if a.search == "qdrant" else None)
    w.load_refs()
    w.load_pairs()
    w.load_usual()
    c = Consumer({"bootstrap.servers": C.KAFKA, "group.id": "market-vector-worker", "enable.auto.commit": False})
    parts = c.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions
    tps = []
    for p in parts:                                   # 끝 오프셋을 먼저 잡는다
        lo, hi = c.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=10)
        tps.append(TopicPartition(TOPIC, p, hi))
    w.bootstrap()
    w.watch_close()
    c.assign(tps)
    serve(w, a.port)
    print(f"[vec] http://localhost:{a.port}/similar?symbol=KRW-BTC", flush=True)
    t_end = time.time() + a.seconds if a.seconds else None
    try:
        while t_end is None or time.time() < t_end:
            for m in c.consume(5000, timeout=0.2):
                if m.error() or m.value() is None:
                    continue
                v = json.loads(m.value())
                if v.get("op") in ("c", "u", "r") and v.get("after"):
                    with w.lock:
                        w.on_change(v["after"])
            w.tick()
            w.watch_close()
    except KeyboardInterrupt:
        pass
    finally:
        c.close()


if __name__ == "__main__":
    main()
