"""Where flight positions come from. Swap the provider here without touching the pipeline.

Every source yields snapshots: {"time": unix_seconds, "states": [[...17 values...], ...]}
"""
import json
import math
import time

import requests

from arrivals import config


def bounding_box(airport, radius_km):
    dlat = radius_km / 111.2
    dlon = dlat / math.cos(math.radians(airport.lat))
    return {
        "lamin": round(airport.lat - dlat, 3),
        "lamax": round(airport.lat + dlat, 3),
        "lomin": round(airport.lon - dlon, 3),
        "lomax": round(airport.lon + dlon, 3),
    }


class LiveSource:
    def __init__(self):
        self._session = requests.Session()
        self._token = None
        self._token_expires = 0.0

    def _headers(self):
        if not (config.FEED_TOKEN_URL and config.FEED_CLIENT_ID and config.FEED_CLIENT_SECRET):
            return {}
        if time.time() > self._token_expires - 60:
            r = self._session.post(
                config.FEED_TOKEN_URL,
                data={
                    "grant_type": "client_credentials",
                    "client_id": config.FEED_CLIENT_ID,
                    "client_secret": config.FEED_CLIENT_SECRET,
                },
                timeout=30,
            )
            r.raise_for_status()
            body = r.json()
            self._token = body["access_token"]
            self._token_expires = time.time() + body.get("expires_in", 300)
        return {"Authorization": f"Bearer {self._token}"}

    def snapshots(self):
        box = bounding_box(config.AIRPORT, config.RADIUS_KM)
        failures = 0
        while True:
            started = time.time()
            wait = config.POLL_SECONDS
            try:
                r = self._session.get(
                    config.FEED_URL, params=box, headers=self._headers(), timeout=30
                )
                if r.status_code == 429:
                    wait = float(r.headers.get("X-Rate-Limit-Retry-After-Seconds", 300))
                    print(f"Feed limit reached, waiting {wait:.0f}s", flush=True)
                else:
                    r.raise_for_status()
                    yield r.json()
                    failures = 0
            except (requests.RequestException, ValueError) as e:
                failures += 1
                wait = min(300, config.POLL_SECONDS * 2 ** min(failures, 4))
                print(f"Feed error ({e}), retrying in {wait:.0f}s", flush=True)
            time.sleep(max(0.0, wait - (time.time() - started)))


class ReplaySource:
    def snapshots(self):
        previous = None
        with open(config.REPLAY_FILE, encoding="utf-8") as f:
            for line in f:
                snap = json.loads(line)
                if previous is not None and config.REPLAY_SPEED > 0:
                    time.sleep(max(0, snap["time"] - previous) / config.REPLAY_SPEED)
                previous = snap["time"]
                yield snap


def get_source():
    sources = {"live": LiveSource, "replay": ReplaySource}
    if config.SOURCE not in sources:
        raise ValueError(f"SOURCE must be one of {sorted(sources)}, got {config.SOURCE!r}")
    return sources[config.SOURCE]()
