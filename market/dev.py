"""내 PC에서 코인만으로 전체를 켠다 (Ctrl+C로 모두 끈다). 준비는 CONTRIBUTING.md.

    python -m market.dev

미국 주식 수집기(alpaca_collector)는 일부러 넣지 않았다. 키 하나에 연결이 1개라, 서버와 같은 키로 켜면 서버 수집이 끊긴다.
"""
from __future__ import annotations

import os
import subprocess
import sys
import time

MODULES = ["upbit_collector", "bar_builder", "session_worker", "vector_worker", "api"]


def main() -> None:
    env = {**os.environ, "PYTHONIOENCODING": "utf-8"}
    ps = {m: subprocess.Popen([sys.executable, "-m", f"market.{m}"], env=env) for m in MODULES}
    rarity = subprocess.Popen([sys.executable, "-m", "market.rarity"], env=env)
    sync = None
    if env.get("MARKET_SEARCH", "qdrant") == "qdrant":
        sync = subprocess.Popen([sys.executable, "-m", "market.qdrant_sync"], env=env)
    print("[dev] 화면: http://localhost:8790  (첫 목록이 나오기까지 1~2분). 끄기: Ctrl+C", flush=True)
    try:
        while True:
            if rarity is not None and rarity.poll() is not None:
                print("[dev] 과거 사례 서비스 종료. 기능 1·3은 계속 실행합니다.", flush=True)
                rarity = None
            if sync is not None and sync.poll() is not None:
                print("[dev] Qdrant 동기화 종료. 최신 데이터가 없으면 NumPy로 검색합니다.", flush=True)
                sync = None
            dead = [m for m, p in ps.items() if p.poll() is not None]
            if dead:
                print(f"[dev] {', '.join(dead)}가 꺼져서 모두 끈다. 위의 오류를 확인한다.", flush=True)
                break
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    if rarity is not None:
        rarity.terminate()
        rarity.wait()
    if sync is not None:
        sync.terminate()
        sync.wait()
    for p in ps.values():
        if p.poll() is None:
            p.terminate()
    for p in ps.values():
        p.wait()


if __name__ == "__main__":
    main()
