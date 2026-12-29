import json

import pytest
import snowflake.connector

from arrivals import config
from arrivals.tracker import ArrivalTracker
from consumer.processing_consumer import Processor
from consumer.snowflake_consumer import RETRY_WAITS, TARGETS, Sink
from producer.flight_producer import map_state

STATE = ["3c5ee1", "DLH1 ", "Germany", 100, 100, 9.1, 50.4, 3000, False, 120.0, 230.0,
         -5, None, 3010, "1000", False, 0]


def handle(raw):
    return Processor(ArrivalTracker(config.AIRPORT)).handle(raw)


def test_valid_event_goes_to_processed():
    out = handle(json.dumps(map_state(100, STATE)).encode())
    assert [o[0] for o in out] == [config.TOPIC_PROCESSED]


@pytest.mark.parametrize("raw,reason", [
    (b"{broken", "invalid_json"),
    (b"\xff\xfe\x00bad", "invalid_json"),
    (None, "invalid_json"),
    (b"[1, 2]", "not_an_object"),
    (json.dumps({**map_state(100, STATE), "latitude": None}).encode(), "missing_lat_lon"),
    (json.dumps({**map_state(100, STATE), "latitude": 999}).encode(), "bad_lat_lon"),
    (json.dumps({**map_state(100, STATE), "velocity": "fast"}).encode(), "missing_velocity"),
])
def test_bad_messages_go_to_dlq_without_crashing(raw, reason):
    [(topic, _, value)] = handle(raw)
    assert topic == config.TOPIC_DLQ
    assert value["validation_error"] == reason


class Msg:
    def topic(self):
        return config.TOPIC_PROCESSED

    def value(self):
        return b'{"event_id": "x"}'


class FakeConnection:
    def __init__(self, fail):
        self.fail, self.commits = fail, 0

    def cursor(self):
        return self

    def execute(self, sql):
        if self.fail and sql.startswith("MERGE"):
            raise snowflake.connector.errors.OperationalError("down")

    def executemany(self, sql, rows):
        pass

    def commit(self):
        self.commits += 1

    def close(self):
        pass


def test_sink_retries_then_succeeds():
    conns = [FakeConnection(True), FakeConnection(False)]
    remaining = iter(conns)
    Sink(lambda: next(remaining), sleep=lambda s: None).save([Msg()])
    assert [c.commits for c in conns] == [0, 1]


def test_sink_raises_when_snowflake_stays_down():
    waits = []
    with pytest.raises(snowflake.connector.errors.Error):
        Sink(lambda: FakeConnection(True), sleep=waits.append).save([Msg()])
    assert tuple(waits) == RETRY_WAITS


def test_sql_file_has_every_column_the_sink_writes():
    ddl = (config.ROOT / "sql" / "create_tables.sql").read_text()
    for table, _, columns in TARGETS.values():
        body = ddl.split(f"EXISTS {table} (")[1].split(");")[0]
        assert {c.upper() for c in columns} == {c.split()[0] for c in body.split(",")}
