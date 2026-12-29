"""Step 4: a web page for the ground team. Open http://localhost:8080"""
import json
import os
import pathlib
import sys
import threading
import uuid
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from arrivals import config
from arrivals.kafka_io import log, make_consumer, read_batch, stop_on_sigterm

PAGE = pathlib.Path(__file__).with_name("index.html")
STALE_SECONDS = 180


class DashboardState:
    def __init__(self):
        self._lock = threading.Lock()
        self.now = 0
        self.planes = {}
        self.landings = deque(maxlen=500)
        self.alerts = deque(maxlen=30)
        self.rush = False
        self._seen = set()

    def apply(self, e):
        with self._lock:
            if e["arrival_event_id"] in self._seen:
                return
            kind, key = e["type"], e.get("icao24")
            self.now = max(self.now, e["event_time"])
            if kind != "eta":
                self._seen.add(e["arrival_event_id"])
            if kind == "eta":
                self.planes[key] = e
            elif kind in ("landed", "left"):
                self.planes.pop(key, None)
            if kind == "landed":
                self.landings.appendleft(e)
            if kind.startswith("rush"):
                self.rush = kind == "rush_started"
            if kind.startswith(("rush", "holding")):
                self.alerts.appendleft(e)

    def view(self):
        with self._lock:
            planes = sorted(
                (p for p in self.planes.values() if self.now - p["event_time"] < STALE_SECONDS),
                key=lambda p: p["eta"],
            )
            misses = [abs(l["error_minutes"]["10"]) for l in self.landings
                      if "10" in l["error_minutes"]]
            return {
                "airport": config.AIRPORT.name,
                "lat": config.AIRPORT.lat, "lon": config.AIRPORT.lon,
                "radius_km": config.RADIUS_KM,
                "now": self.now,
                "rush": self.rush,
                "due_15": sum(1 for p in planes
                              if not p["holding"] and p["eta"] - self.now <= 900),
                "circling": sum(1 for p in planes if p["holding"]),
                "average_miss": round(sum(misses) / len(misses), 1) if misses else None,
                "scored": len(misses),
                "planes": planes,
                "alerts": list(self.alerts)[:10],
                "landings": list(self.landings)[:10],
            }


def follow_kafka(state):
    consumer = make_consumer(f"dashboard_{uuid.uuid4().hex[:8]}", [config.TOPIC_ARRIVALS])
    while True:
        for msg in read_batch(consumer):
            try:
                state.apply(json.loads(msg.value()))
            except (ValueError, KeyError, TypeError) as e:
                log(f"Skipped a bad event: {e}")


def make_handler(state):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/":
                self._reply("text/html; charset=utf-8", PAGE.read_bytes())
            elif self.path == "/api/state":
                self._reply("application/json", json.dumps(state.view()).encode())
            else:
                self.send_error(404)

        def _reply(self, kind, body):
            self.send_response(200)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    return Handler


def main():
    stop_on_sigterm()
    state = DashboardState()

    def run():
        try:
            follow_kafka(state)
        except Exception as e:
            log(f"Lost Kafka: {e}")
            os._exit(1)  # stop rather than show an old picture as if it were live

    threading.Thread(target=run, daemon=True).start()
    host = os.getenv("DASHBOARD_HOST", "127.0.0.1")
    port = int(os.getenv("DASHBOARD_PORT", "8080"))
    log(f"Dashboard on http://localhost:{port}")
    try:
        ThreadingHTTPServer((host, port), make_handler(state)).serve_forever()
    except KeyboardInterrupt:
        log("Stopping")


if __name__ == "__main__":
    main()
