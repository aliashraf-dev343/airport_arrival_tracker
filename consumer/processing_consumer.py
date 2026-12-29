"""Step 2: check each position, then work out landings, holding and rush periods.

raw positions → valid positions (flight_processed_events)
              → arrival predictions and alerts (arrival_events)
              → bad messages (flight_dlq)
"""
import json
import pathlib
import sys
from datetime import datetime, timezone

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from arrivals import config
from arrivals.kafka_io import SafeProducer, log, make_consumer, read_batch, stop_on_sigterm
from arrivals.tracker import ArrivalTracker


def is_number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def find_problem(e):
    if not isinstance(e, dict):
        return "not_an_object"
    if not isinstance(e.get("icao24"), str) or not e["icao24"]:
        return "missing_icao24"
    if not e.get("event_id"):
        return "missing_event_id"
    if not is_number(e.get("event_time")):
        return "missing_event_time"
    if not is_number(e.get("latitude")) or not is_number(e.get("longitude")):
        return "missing_lat_lon"
    if not (-90 <= e["latitude"] <= 90 and -180 <= e["longitude"] <= 180):
        return "bad_lat_lon"
    if not is_number(e.get("velocity")):
        return "missing_velocity"
    for name in ("time_position", "baro_altitude", "geo_altitude", "true_track"):
        if e.get(name) is not None and not is_number(e[name]):
            return f"bad_{name}"
    return None


class Processor:
    def __init__(self, tracker):
        self.tracker = tracker
        self.snapshot_time = None

    def handle(self, raw):
        now = datetime.now(timezone.utc).isoformat()
        try:
            event = json.loads(raw)
            problem = find_problem(event)
        except (ValueError, TypeError):
            event, problem = None, "invalid_json"
        if problem:
            text = raw.decode("utf-8", "replace") if raw is not None else None
            bad = {"validation_error": problem, "processed_ts": now, "original": text}
            key = event.get("icao24") if isinstance(event, dict) else None
            return [(config.TOPIC_DLQ, str(key or "unknown"), bad)]

        arrivals = []
        if self.snapshot_time is not None and event["event_time"] > self.snapshot_time:
            arrivals += self.tracker.tick(self.snapshot_time)
        self.snapshot_time = max(self.snapshot_time or 0, event["event_time"])
        arrivals += self.tracker.update(event)

        event["processed_ts"] = now
        out = [(config.TOPIC_PROCESSED, event["icao24"], event)]
        for a in arrivals:
            a["processed_ts"] = now
            out.append((config.TOPIC_ARRIVALS, a.get("icao24") or a["airport"], a))
            if a["type"] != "eta":
                log(f"{a['type']}: {a.get('callsign') or a.get('icao24') or a['airport']}")
        return out


def main():
    stop_on_sigterm()
    consumer = make_consumer("processing_group_v2", [config.TOPIC_RAW])
    producer = SafeProducer()
    processor = Processor(
        ArrivalTracker(config.AIRPORT, config.RADIUS_KM, config.RUSH_THRESHOLD)
    )
    log(f"Processor started for {config.AIRPORT.name}")
    try:
        while True:
            batch = read_batch(consumer)
            if not batch:
                continue
            for msg in batch:
                for topic, key, value in processor.handle(msg.value()):
                    producer.send(topic, key, value)
            # Order matters: confirm the results are safe, only then mark input as done.
            # If confirm() raises, the service stops and the batch is read again on restart.
            producer.confirm()
            consumer.commit(asynchronous=False)
    except KeyboardInterrupt:
        log("Stopping")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
