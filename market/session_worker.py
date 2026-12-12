"""⑦ 세션 처리기: Kafka user.events → Postgres user_event(기록) + user_watch(지금 관심 종목).

    python -m market.session_worker

- 이벤트 값: {"event_id", "user_id", "type", "symbol", "surface", "origin", "meta", "recv_ts"}. 키 = user_id라
  한 사용자의 이벤트는 순서가 보장된다.
- 기록과 관심 종목을 한 트랜잭션으로 쓰고, 그다음에 Kafka 오프셋을 커밋한다. 중간에 죽으면 다시 읽지만
  같은 event_id는 건너뛰므로 결과가 같다.
"""
from __future__ import annotations

import argparse
import json
import time

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from . import config as C
from .store import Store

TYPES = {"watch_add", "watch_remove", "view", "rec_reflected"}
FIELDS = ("event_id", "user_id", "type", "symbol", "surface", "origin", "recv_ts")


def apply(conn: psycopg.Connection, events: list[dict]) -> int:
    """이벤트를 순서대로 반영한다 (한 트랜잭션). 반환: 새로 반영한 수 (이미 처리한 것은 빼고)."""
    new = 0
    with conn.cursor() as cur:
        for e in events:
            cur.execute("""INSERT INTO user_event (event_id, user_id, type, symbol, surface, origin, meta, recv_ts, applied_ts)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT (event_id) DO NOTHING""",
                        (e["event_id"], e["user_id"], e["type"], e["symbol"], e["surface"], e["origin"],
                         json.dumps(e.get("meta") or {}), e["recv_ts"], int(time.time() * 1000)))
            if cur.rowcount == 0:
                continue
            new += 1
            if e["type"] == "watch_add":
                cur.execute("INSERT INTO user_watch VALUES (%s, %s, %s) ON CONFLICT DO NOTHING",
                            (e["user_id"], e["symbol"], e["recv_ts"]))
            elif e["type"] == "watch_remove":
                cur.execute("DELETE FROM user_watch WHERE user_id = %s AND symbol = %s", (e["user_id"], e["symbol"]))
    conn.commit()
    return new


def parse(raw: bytes) -> dict | None:
    """형식이 틀린 메시지는 None. 하나 때문에 처리기가 멈추지 않게 건너뛴다."""
    try:
        e = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(e, dict) or any(e.get(f) in (None, "") for f in FIELDS) or e["type"] not in TYPES:
        return None
    return e


def ensure_topic() -> None:
    """토픽이 없으면 만든다 (1파티션). 없는 토픽에는 앱의 첫 이벤트를 넣지 못한다."""
    admin = AdminClient({"bootstrap.servers": C.KAFKA})          # 결과를 받을 때까지 변수로 잡아 둬야 한다
    try:
        admin.create_topics([NewTopic(C.T_USER, 1, 1)])[C.T_USER].result(10)
    except KafkaException as e:
        if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=float, default=None)
    a = ap.parse_args()
    store = Store()
    ensure_topic()
    c = Consumer({"bootstrap.servers": C.KAFKA, "group.id": "market-session-worker", "enable.auto.commit": False,
                  "auto.offset.reset": "earliest"})
    # 처리기는 1개, 파티션도 1개다. subscribe를 쓰면 재시작할 때마다 이전 멤버가 빠지길 기다린다 (실측 9초, 최대 45초)
    c.assign([TopicPartition(C.T_USER, 0)])                  # 커밋한 오프셋부터
    print(f"[session] {C.T_USER} → user_event, user_watch", flush=True)
    t_end = time.time() + a.seconds if a.seconds else None
    try:
        while t_end is None or time.time() < t_end:
            first = c.poll(0.5)                              # 첫 메시지는 오자마자, 밀린 것은 한 번에
            if first is None:
                continue
            msgs = [m for m in [first, *c.consume(500, timeout=0)] if not m.error()]
            evs = [parse(m.value() or b"") for m in msgs]
            bad = sum(e is None for e in evs)
            n = apply(store.conn, [e for e in evs if e])
            try:
                if msgs:
                    c.commit(asynchronous=False)
            except KafkaException as e:                      # DB에는 이미 반영했다. 다시 시작하면 다시 읽고 건너뛴다
                print(f"[session] 오프셋 커밋 실패, 계속한다: {e.args[0].str()}", flush=True)
            for e in evs:
                if e:
                    print(f"[session] {e['user_id']} {e['type']} {e['symbol']} ({e['surface']})", flush=True)
            if bad or n != len(evs):
                print(f"[session] 새로 반영 {n}, 이미 처리함 {len(evs) - bad - n}, 형식 오류 {bad}", flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        c.close()
        store.close()


if __name__ == "__main__":
    main()
