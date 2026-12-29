"""Step 1: read live aircraft positions and put them on Kafka."""
import pathlib
import sys
from datetime import datetime, timezone

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from arrivals import config
from arrivals.kafka_io import SafeProducer, log, stop_on_sigterm
from arrivals.sources import get_source


def map_state(snapshot_time, s):
    icao24 = (s[0] or "").strip()
    return {
        "event_id": f"{icao24}_{snapshot_time}",
        "event_time": snapshot_time,
        "ingest_ts": datetime.now(timezone.utc).isoformat(),
        "source": config.SOURCE,
        "icao24": icao24,
        "callsign": (s[1] or "").strip(),
        "origin_country": s[2],
        "time_position": s[3],
        "last_contact": s[4],
        "longitude": s[5],
        "latitude": s[6],
        "baro_altitude": s[7],
        "on_ground": s[8],
        "velocity": s[9],
        "true_track": s[10],
        "vertical_rate": s[11],
        "geo_altitude": s[13],
        "squawk": s[14],
        "position_source": s[16],
    }


def main():
    stop_on_sigterm()
    producer = SafeProducer()
    log(f"Producer started: source={config.SOURCE} airport={config.AIRPORT.name}")
    try:
        for snapshot in get_source().snapshots():
            sent = 0
            for s in snapshot.get("states") or []:
                if len(s) < 17 or not s[0]:
                    continue
                event = map_state(snapshot["time"], s)
                producer.send(config.TOPIC_RAW, event["icao24"], event)
                sent += 1
            try:
                producer.confirm()
                log(f"Sent {sent} positions")
            except RuntimeError as e:
                log(f"Some positions were not delivered: {e}")
        log("Source finished")
    except KeyboardInterrupt:
        log("Stopping")


if __name__ == "__main__":
    main()
