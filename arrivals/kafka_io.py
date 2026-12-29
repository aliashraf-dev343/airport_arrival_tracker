"""Small Kafka helpers shared by every service."""
import json
import signal
import time

from confluent_kafka import Consumer, KafkaException, Producer

from arrivals import config


def log(message):
    print(f"[{time.strftime('%H:%M:%S')}] {message}", flush=True)


def stop_on_sigterm():
    def handler(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, handler)


def make_consumer(group, topics):
    consumer = Consumer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            # Notice a crashed service after 10s instead of 45s, so a restart takes over fast.
            "session.timeout.ms": 10000,
        }
    )
    consumer.subscribe(topics)
    return consumer


def read_batch(consumer, size=500, timeout=1.0):
    good = []
    for msg in consumer.consume(size, timeout):
        if msg.error() is None:
            good.append(msg)
        elif msg.error().fatal():
            raise KafkaException(msg.error())
        else:
            log(f"Kafka notice: {msg.error()}")
    return good


class SafeProducer:
    def __init__(self):
        self._producer = Producer(
            {
                "bootstrap.servers": config.KAFKA_BOOTSTRAP,
                "enable.idempotence": True,
                "linger.ms": 50,
                "compression.type": "lz4",
            }
        )
        self._failed = 0

    def _on_delivery(self, err, _msg):
        if err is not None:
            self._failed += 1
            log(f"Delivery failed: {err}")

    def send(self, topic, key, value):
        data = json.dumps(value).encode("utf-8")
        while True:
            try:
                self._producer.produce(
                    topic, key=key.encode("utf-8"), value=data, callback=self._on_delivery
                )
                break
            except BufferError:
                self._producer.poll(0.5)
        self._producer.poll(0)

    def confirm(self, timeout=30):
        waiting = self._producer.flush(timeout)
        failed, self._failed = self._failed, 0
        if waiting or failed:
            raise RuntimeError(f"{failed} messages failed, {waiting} not confirmed")
