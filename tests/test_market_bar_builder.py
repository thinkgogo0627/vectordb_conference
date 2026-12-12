"""bar_builder의 시작 오프셋: 새 토픽이 있을 때만 DB를 조회한다 (Kafka·DB 없이)."""
from types import SimpleNamespace

from confluent_kafka import OFFSET_BEGINNING, TopicPartition

from market import config as C
from market.bar_builder import LOOKBACK_MS, start_offsets

LAST = 1_700_000_000_000


class FakeStore:
    """conn과 cursor를 겸한다. 조회 횟수를 센다."""
    def __init__(self):
        self.conn, self.queries = self, 0

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *a):
        pass

    def execute(self, sql):
        self.queries += 1

    def fetchall(self):
        return [("upbit", LAST)]

    def commit(self):
        pass


class FakeConsumer:
    def __init__(self, *topics):
        self.names, self.asked = list(topics), []

    def list_topics(self, timeout):
        return SimpleNamespace(topics={t: SimpleNamespace(partitions={0: None}) for t in self.names})

    def offsets_for_times(self, tps, timeout):
        self.asked += [(tp.topic, tp.offset) for tp in tps]
        return [TopicPartition(tp.topic, tp.partition, 42) for tp in tps]


def test_start_offsets_queries_db_only_for_new_topics():
    s, c = FakeStore(), FakeConsumer(C.T_UPBIT_TRADE)
    got = start_offsets(c, s)
    assert [(tp.topic, tp.offset) for tp in got] == [(C.T_UPBIT_TRADE, 42)]
    assert c.asked == [(C.T_UPBIT_TRADE, LAST - LOOKBACK_MS)] and s.queries == 1

    assigned = {(C.T_UPBIT_TRADE, 0)}
    assert start_offsets(c, s, assigned) == [] and s.queries == 1          # 새 토픽 없음 → 조회하지 않는다

    c.names.append(C.T_ALPACA["b"])                                         # 실행 중에 토픽이 생김. DB에 봉이 없다 → 처음부터
    got = start_offsets(c, s, assigned)
    assert [(tp.topic, tp.offset) for tp in got] == [(C.T_ALPACA["b"], OFFSET_BEGINNING)] and s.queries == 2
