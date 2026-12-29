"""Run everything on one computer without Docker, using a test Kafka broker.

  python scripts/demo.py            replay the recording
  python scripts/demo.py live       use live traffic
The test broker lives in memory. It is for demos only.
"""
import os
import pathlib
import subprocess
import sys
import time

from confluent_kafka import Producer

ROOT = pathlib.Path(__file__).resolve().parents[1]


def main():
    source = sys.argv[1] if len(sys.argv) > 1 else "replay"
    broker = Producer({"bootstrap.servers": "ignored", "test.mock.num.brokers": 1, "log_level": 2})
    brokers = broker.list_topics(timeout=10).brokers.values()
    address = ",".join(f"{b.host}:{b.port}" for b in brokers)
    env = {**os.environ, "KAFKA_BOOTSTRAP": address, "SOURCE": source}
    for topic in ("flight_raw_events", "flight_processed_events", "arrival_events", "flight_dlq"):
        broker.list_topics(topic, timeout=10)
    services = ("consumer/processing_consumer.py", "dashboard/app.py", "producer/flight_producer.py")
    running = [subprocess.Popen([sys.executable, str(ROOT / s)], env=env, cwd=ROOT) for s in services]
    print(f"Test broker on {address}. Press Ctrl+C to stop.", flush=True)
    try:
        while all(p.poll() is None for p in running[:2]):
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        for p in running:
            if p.poll() is None:
                p.terminate()
        for p in running:
            p.wait()


if __name__ == "__main__":
    main()
