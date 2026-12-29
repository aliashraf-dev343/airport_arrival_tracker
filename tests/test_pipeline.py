"""Real Kafka clients against a test broker that lives in memory."""
import json
import os
import subprocess
import sys
import time
import uuid

import pytest
from confluent_kafka import Consumer, Producer

from arrivals import config
from producer.flight_producer import map_state

TOTAL = 20000


@pytest.fixture
def broker():
    p = Producer({"bootstrap.servers": "ignored", "test.mock.num.brokers": 1, "log_level": 2})
    b = next(iter(p.list_topics(timeout=10).brokers.values()))
    for topic in (config.TOPIC_RAW, config.TOPIC_PROCESSED, config.TOPIC_ARRIVALS, config.TOPIC_DLQ):
        p.list_topics(topic, timeout=10)
    yield p, f"{b.host}:{b.port}"


def start_processor(address):
    return subprocess.Popen(
        [sys.executable, "consumer/processing_consumer.py"],
        cwd=config.ROOT, env={**os.environ, "KAFKA_BOOTSTRAP": address},
    )


def test_nothing_is_lost_when_the_processor_is_killed(broker):
    producer, address = broker
    producer.produce(config.TOPIC_RAW, value=b"{broken json")
    for i in range(TOTAL):
        state = [f"{i:06x}", "T", "X", 100, 100, 9.0, 50.0, 3000, False, 120.0, 90.0,
                 0, None, 3000, None, False, 0]
        producer.produce(config.TOPIC_RAW, value=json.dumps(map_state(100, state)).encode())
        producer.poll(0)
    assert producer.flush(20) == 0

    out = Consumer({"bootstrap.servers": address, "group.id": uuid.uuid4().hex,
                    "auto.offset.reset": "earliest"})
    out.subscribe([config.TOPIC_PROCESSED, config.TOPIC_DLQ])
    seen, bad, seen_at_kill = set(), 0, None
    processor = start_processor(address)
    deadline = time.time() + 50
    try:
        while time.time() < deadline and (len(seen) < TOTAL or not bad):
            for m in out.consume(200, 0.2):
                if m.error():
                    continue
                if m.topic() == config.TOPIC_DLQ:
                    bad += 1
                else:
                    seen.add(json.loads(m.value())["event_id"])
            if seen_at_kill is None and seen:
                processor.kill()
                processor.wait()
                seen_at_kill = len(seen)
                processor = start_processor(address)
    finally:
        processor.kill()
        processor.wait()
        out.close()
    assert seen_at_kill < TOTAL, "killed too late to prove anything"
    assert len(seen) == TOTAL
    assert bad >= 1
