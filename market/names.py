"""종목 이름 채우기: 업비트 한글 이름 + Alpaca 회사 이름 → symbol_name. symbol_ref에 있는 종목만.

    python -m market.names            # 둘 다
    python -m market.names upbit
"""
from __future__ import annotations

import argparse
import re

from . import config as C
from .backfill import _alpaca_get, _upbit_get
from .store import Store


def short(name: str) -> str:
    """'NVIDIA Corporation Common Stock' → 'NVIDIA Corporation'"""
    return re.sub(r"\s*[-,]?\s*(Class [A-Z] )?(Common Stock|Common Shares|Ordinary Shares?)\b.*$", "", name.strip()) or name


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("source", nargs="?", choices=["upbit", "alpaca", "all"], default="all")
    a = ap.parse_args()
    rows = []
    if a.source in ("upbit", "all"):
        rows += [("upbit", m["market"], m["korean_name"]) for m in _upbit_get("/v1/market/all", {"is_details": "false"})]
    if a.source in ("alpaca", "all"):
        key, secret = C.alpaca_keys()
        rows += [("alpaca", x["symbol"], short(x["name"])) for x in
                 _alpaca_get("/v2/assets", {"status": "active", "asset_class": "us_equity"}, key, secret,
                             host="https://paper-api.alpaca.markets") if x.get("name")]
    store = Store()
    with store.conn.cursor() as cur:
        cur.execute("SELECT source, symbol FROM symbol_ref")
        have = set(cur.fetchall())
        rows = [r for r in rows if r[:2] in have]
        cur.executemany("INSERT INTO symbol_name VALUES (%s, %s, %s) ON CONFLICT (source, symbol) DO UPDATE SET name = EXCLUDED.name",
                        rows)
    store.conn.commit()
    store.close()
    print(f"[names] 이름 {len(rows)}개 (symbol_ref {len(have)}종목)")


if __name__ == "__main__":
    main()
