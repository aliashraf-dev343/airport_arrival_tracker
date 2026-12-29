"""Save live traffic to a file so it can be replayed and used to measure accuracy.

Usage: python scripts/record.py [number_of_snapshots]
"""
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from arrivals import config
from arrivals.sources import LiveSource


def main():
    limit = int(sys.argv[1]) if len(sys.argv) > 1 else 180
    out = pathlib.Path(config.REPLAY_FILE)
    out.parent.mkdir(exist_ok=True)
    with open(out, "a", encoding="utf-8") as f:
        for i, snap in enumerate(LiveSource().snapshots(), start=1):
            f.write(json.dumps(snap) + "\n")
            f.flush()
            print(f"{i}/{limit} aircraft={len(snap.get('states') or [])}", flush=True)
            if i >= limit:
                break


if __name__ == "__main__":
    main()
