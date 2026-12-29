"""Replay a recording through the tracker and report how close predictions were.

Usage: python scripts/measure_accuracy.py [recording.jsonl]
"""
import json
import pathlib
import sys
from collections import Counter
from statistics import mean, median

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from arrivals import config
from arrivals.tracker import CHECKPOINTS_MIN, ArrivalTracker
from consumer.processing_consumer import find_problem
from producer.flight_producer import map_state


def replay(path):
    tracker = ArrivalTracker(config.AIRPORT, config.RADIUS_KM, config.RUSH_THRESHOLD)
    events, first, last = [], None, None
    with open(path, encoding="utf-8") as f:
        for line in f:
            snap = json.loads(line)
            first, last = first or snap["time"], snap["time"]
            for s in snap["states"] or []:
                e = map_state(snap["time"], s)
                if not find_problem(e):
                    events += tracker.update(e)
            events += tracker.tick(snap["time"])
    return events, (last - first) / 60


def main():
    path = sys.argv[1] if len(sys.argv) > 1 else config.REPLAY_FILE
    events, minutes = replay(path)
    print(f"{minutes:.0f} minutes of traffic")
    print("events:", dict(Counter(e["type"] for e in events)))
    landed = [e for e in events if e["type"] == "landed"]
    print("landings:", dict(Counter(e["method"] for e in landed)))
    for method in ("observed", "estimated"):
        for m in CHECKPOINTS_MIN:
            errors = [e["error_minutes"][str(m)] for e in landed
                      if e["method"] == method and str(m) in e["error_minutes"]]
            if errors:
                sizes = [abs(x) for x in errors]
                print(f"{method:9} {m:2} min before: average miss {mean(sizes):.1f}, "
                      f"median {median(sizes):.1f}, bias {mean(errors):+.1f}, n={len(errors)}")


if __name__ == "__main__":
    main()
