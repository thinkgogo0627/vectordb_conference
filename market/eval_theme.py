"""기능 1 평가: "테마 ETF(고정된 짝)와 뭐가 다른가", "지금 찾은 짝이 잡음은 아닌가".

    python -m market.eval_theme                 # docs/results/market_theme/result.json

- 평소 짝 = 시험일 **이전** 날들의 정규장 5분 수익률 상관 상위 10개 (고정된 테마 목록 역할).
- 지금 짝 = 시각 T의 상태 벡터로 가장 가까운 10개 (기능 1과 같은 거리). 같은 기초자산은 두 쪽 모두 뺀다.
- 질문 1 겹침: 지금 짝과 평소 짝이 얼마나 같은가. 지금 짝은 5분·60분 뒤 얼마나 바뀌나.
- 질문 2 지속: 평소 짝(상위 50)에 없는 지금 짝이 다음 60분에도 더 같이 움직이는가 (5분 수익률 12개의 상관).
  대조군 = 같은 시각에 평소 상관이 거의 같은 다른 종목. 무작위 종목과만 비교하면 평소 상관이 높은 덕인지 가를 수 없다.
- 질문 3 이탈: 평소 짝 10개 중 지금 벡터가 먼 쪽은 다음 60분에 덜 같이 움직이는가.
  가까운 쪽이 평소 상관도 높을 수 있으므로, 평소 순위가 바로 옆인 둘(1·2위, 3·4위, …)끼리 가까운 쪽 - 먼 쪽을 비교한다.
- 시장 전체의 움직임을 뺀 수익률(잔차)로도 같은 계산을 한다.
- 신뢰구간: 시험일을 통째로 다시 뽑는 부트스트랩. 같은 날의 시각들은 서로 독립이 아니다.
- 한계: 평소 변동폭·거래량(symbol_ref)은 시험일을 포함한 기간의 값이다. 종목 크기를 맞추는 데만 쓴다.
"""
from __future__ import annotations

import argparse
import json
import warnings
from collections import defaultdict
from datetime import datetime, timezone
from functools import lru_cache

import numpy as np

from . import config as C
from . import pairs
from .features import MIN, Ref, state_vector, us_session_ms
from .store import Store

K, WIDE = 10, pairs.USUAL_K
T_AFTER_OPEN = (60, 120, 180, 240, 300)        # 개장 뒤 분. 다음 60분 창이 서로 겹치지 않는다
B5 = 5 * MIN


def zscore(X: np.ndarray) -> np.ndarray:
    """열마다 평균 0, 길이 1. 움직임이 없는 열은 NaN. Z.T @ Z가 상관 행렬이 된다."""
    X = X - X.mean(axis=0)
    n = np.linalg.norm(X, axis=0)
    with np.errstate(divide="ignore", invalid="ignore"):
        return np.where(n > 1e-12, X / n, np.nan)


def matched(c_row: np.ndarray, j: np.ndarray, ok: np.ndarray) -> np.ndarray:
    """j마다 평소 상관이 바로 위, 바로 아래인 대조 종목 2개 (ok인 종목 중에서). 모양 (len(j), 2)."""
    pool = np.flatnonzero(ok & np.isfinite(c_row))
    pool = pool[np.argsort(c_row[pool])]
    p = np.clip(np.searchsorted(c_row[pool], c_row[j]), 1, len(pool) - 1)
    return np.stack([pool[p - 1], pool[p]], axis=1)


def one_time(V, V5, V60, C_hist, F, same, rng) -> dict[str, float]:
    """한 시각의 종목 평균. 모든 배열은 이 시각에 벡터가 있는 종목끼리 맞춰져 있다.
    V5·V60: 5분·60분 뒤 벡터 (없으면 NaN 행). F: {이름: 다음 60분 상관 행렬}, C_hist: {이름: 평소 상관}."""
    n = len(V)
    sq = (V ** 2).sum(1)
    D = np.sqrt(np.maximum(sq[:, None] + sq[None] - 2 * V @ V.T, 0))
    D[same] = np.inf
    later = {}
    for name, W in (("5", V5), ("60", V60)):
        s = (W ** 2).sum(1)
        E = np.sqrt(np.maximum(s[:, None] + s[None] - 2 * W @ W.T, 0))
        E[same | ~np.isfinite(E)] = np.inf
        later[name] = E
    ch = np.where(same, np.nan, C_hist["raw"])
    out = defaultdict(list)
    for i in range(n):
        if np.isfinite(ch[i]).sum() < WIDE:
            continue
        now = np.argsort(D[i])[:K]
        order = np.argsort(-np.nan_to_num(ch[i], nan=-9))
        usual, wide = order[:K], order[:WIDE]
        out["overlap_usual10"].append(np.isin(now, usual).mean())
        out["overlap_usual50"].append(np.isin(now, wide).mean())
        for name, E in later.items():
            if np.isfinite(E[i]).sum() > K:
                out[f"overlap_after_{name}m"].append(np.isin(now, np.argsort(E[i])[:K]).mean())
        free = ~same[i]
        rand = rng.choice(np.flatnonzero(free), K, replace=False)
        only = now[~np.isin(now, wide)]
        only = only[np.isfinite(ch[i, only])]
        in_now = np.zeros(n, bool)
        in_now[now] = True
        duo = usual.reshape(-1, 2)                                  # 평소 순위가 바로 옆인 둘
        swap = D[i, duo[:, 0]] > D[i, duo[:, 1]]
        near, far = np.where(swap, duo[:, 1], duo[:, 0]), np.where(swap, duo[:, 0], duo[:, 1])
        for name, f in F.items():
            c = np.where(same, np.nan, C_hist[name])[i]
            def m(idx):
                v = f[i, idx]
                return np.nanmean(v) if np.isfinite(v).any() else np.nan
            out[f"{name}/usual10"].append(m(usual))
            out[f"{name}/now10"].append(m(now))
            out[f"{name}/random"].append(m(rand))
            if len(only):
                ctl = matched(c, only, free & ~in_now)
                out[f"{name}/now_only"].append(m(only))
                out[f"{name}/now_only_control"].append(m(ctl.ravel()))
                out[f"{name}/now_only_minus_control"].append(m(only) - m(ctl.ravel()))
                out[f"{name}/hist_now_only"].append(np.nanmean(c[only]))
                out[f"{name}/hist_control"].append(np.nanmean(c[ctl]))
            out[f"{name}/usual_near_minus_far"].append(m(near) - m(far))
            out[f"{name}/hist_usual_near_minus_far"].append(np.nanmean(c[near]) - np.nanmean(c[far]))
    return {k: float(np.nanmean(v)) for k, v in out.items()} | {"n_symbols": len(out["overlap_usual10"]),
                                                               "share_now_only": 1 - float(np.mean(out["overlap_usual50"]))}


def summarize(rows: list[dict], days: list[str], rng, n_boot: int = 10000) -> dict:
    """시각별 값 → 날짜 평균 → 날짜 부트스트랩 95% 구간."""
    out = {}
    for k in rows[0]:
        by = defaultdict(list)
        for d, r in zip(days, rows):
            by[d].append(r[k])
        x = np.array([np.mean(v) for v in by.values()])
        b = x[rng.integers(0, len(x), (n_boot, len(x)))].mean(1)
        out[k] = {"mean": round(float(x.mean()), 4), "ci95": [round(float(q), 4) for q in np.percentile(b, [2.5, 97.5])],
                  "days_positive": f"{int((x > 0).sum())}/{len(x)}"}
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--test-days", type=int, default=8)
    ap.add_argument("--until", default="2026-11-24", help="마지막 시험일 (그날 장이 온전해야 한다)")
    a = ap.parse_args()
    rng = np.random.default_rng(0)
    store = Store()
    cur = store.conn.cursor()
    cur.execute("SELECT symbol, sigma5, vref, fill5 FROM symbol_ref WHERE source = 'alpaca' AND in_universe ORDER BY symbol")
    refs = {s: Ref(sg, np.array(v, float), f, True) for s, sg, v, f in cur.fetchall()}
    cur.execute("""SELECT DISTINCT (minute_ts AT TIME ZONE 'America/New_York')::date d FROM bars_1m
                   WHERE source = 'alpaca' AND symbol = 'SPY' AND (minute_ts AT TIME ZONE 'America/New_York')::date <= %s ORDER BY d""",
                (a.until,))
    dates = [r[0] for r in cur.fetchall()]
    sess = [us_session_ms(int(datetime(d.year, d.month, d.day, 15, tzinfo=timezone.utc).timestamp() * 1000)) for d in dates]
    ts = lambda ms: datetime.fromtimestamp(ms / 1000, timezone.utc)
    cur.execute("""SELECT b.source, b.symbol, (floor(extract(epoch FROM b.minute_ts) / 300) * 300000)::bigint bk,
                          (array_agg(b.c ORDER BY b.minute_ts DESC))[1]
                   FROM bars_1m b JOIN symbol_ref r ON r.source = b.source AND r.symbol = b.symbol AND r.in_universe
                   WHERE b.source = 'alpaca' AND b.minute_ts >= %s AND b.minute_ts < %s GROUP BY 1, 2, 3""",
                (ts(sess[0][0]), ts(sess[-1][1])))
    keys, R = pairs.returns_grid(cur.fetchall(), sess)
    syms = [k[1] for k in keys]
    pair = pairs.load(store)
    S = np.eye(len(syms), dtype=bool)
    col = {s: i for i, s in enumerate(syms)}
    for (sa, x), d in pair.items():
        for (sb, y) in d:
            if x in col and y in col:
                S[col[x], col[y]] = True
    nb = (sess[0][1] - sess[0][0]) // B5
    print(f"[eval] 거래일 {len(dates)} ({dates[0]} ~ {dates[-1]}), 종목 {len(syms)}, 시험일 {a.test_days}", flush=True)

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)                 # 장 첫 묶음은 전부 NaN
        mkt = np.nanmean(R, axis=1, keepdims=True)                      # 같은 비중 시장 수익률
    rows, days = [], []
    for di in range(len(dates) - a.test_days, len(dates)):
        H, hm = R[:di * nb], mkt[:di * nb]                              # 시험일 이전만
        ok = np.isfinite(H) & np.isfinite(hm)
        beta = np.where(ok, H * hm, 0).sum(0) / np.maximum(np.where(ok, hm ** 2, 0).sum(0), 1e-18)
        hist = {"raw": pairs.corr_matrix(H)[0], "resid": pairs.corr_matrix(H - hm * beta)[0]}
        o, c = sess[di]
        cur.execute("""SELECT symbol, (extract(epoch FROM minute_ts) * 1000)::bigint, o, h, l, c, v FROM bars_1m
                       WHERE source = 'alpaca' AND minute_ts >= %s AND minute_ts < %s""", (ts(o), ts(c)))
        bars = defaultdict(dict)
        for s, m, *v in cur.fetchall():
            bars[s][m] = tuple(v)

        @lru_cache(maxsize=4)                      # t + 60분의 벡터는 다음 시각에 다시 쓴다
        def vectors(t):
            out = np.full((len(syms), 30), np.nan)
            for j, s in enumerate(syms):
                win = {m: v for m, v in bars[s].items() if t - 60 * MIN <= m < t}
                vec, _ = state_vector(win, t, refs[s], "us_equity")
                if vec is not None:
                    out[j] = vec
            return out

        for off in T_AFTER_OPEN:
            t = o + off * MIN
            V = vectors(t)
            i0 = di * nb + off // 5
            Fr = R[i0:i0 + 12]
            v = np.flatnonzero(np.isfinite(V[:, 0]) & np.isfinite(Fr).all(0))
            res = Fr - mkt[i0:i0 + 12] * beta
            F = {}
            for name, X in (("raw", Fr), ("resid", res)):
                Z = zscore(X[:, v])
                F[name] = Z.T @ Z
            r = one_time(V[v], vectors(t + B5)[v], vectors(t + 60 * MIN)[v],
                         {k: x[np.ix_(v, v)] for k, x in hist.items()}, F, S[np.ix_(v, v)], rng)
            rows.append(r)
            days.append(str(dates[di]))
            print(f"[eval] {dates[di]} 개장+{off}분 종목 {r['n_symbols']} 평소 짝과 겹침 {r['overlap_usual10']:.3f} | 다음 60분 상관 "
                  f"평소 {r['raw/usual10']:.3f} 지금만 {r['raw/now_only']:.3f} 대조 {r['raw/now_only_control']:.3f} "
                  f"무작위 {r['raw/random']:.3f}", flush=True)
    store.conn.commit()
    store.close()
    summ = summarize(rows, days, rng)
    out = C.ROOT / "docs" / "results" / "market_theme"
    out.mkdir(parents=True, exist_ok=True)
    (out / "result.json").write_text(json.dumps({"dates": [str(d) for d in dates], "test_days": sorted(set(days)), "k": K,
                                                 "wide": WIDE, "summary": summ, "per_time": [{"day": d} | r for d, r in zip(days, rows)]},
                                                ensure_ascii=False, indent=1), encoding="utf-8")
    for k, x in summ.items():
        print(f"{k:34} {x['mean']:+.4f}  95% [{x['ci95'][0]:+.4f}, {x['ci95'][1]:+.4f}]  양수인 날 {x['days_positive']}")


if __name__ == "__main__":
    main()
