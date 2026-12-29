"""The brain of the project. Pure Python: no Kafka, no database, easy to test.

Feed it one position at a time. It answers three questions:
  1. When will this plane land?            → "eta" events
  2. Is it circling instead of landing?    → "holding_started" / "holding_ended" events
  3. Are many planes about to land at once? → "rush_started" / "rush_ended" events
When a plane lands it also reports how good the earlier predictions were ("landed").
"""
import math
from collections import deque
from dataclasses import dataclass, field

HISTORY_SECONDS = 480
MAX_GAP_SECONDS = 60         # longer gaps make turn counting unreliable
HOLDING_TURN_DEGREES = 340
LOST_AFTER_SECONDS = 90
APPROACH_SPEED = 72.0
FINAL_LENGTH_KM = 18.0
RUSH_WINDOW_SECONDS = 15 * 60
CHECKPOINTS_MIN = (30, 20, 10, 5)


def distance_km(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = (
        math.sin((p2 - p1) / 2) ** 2
        + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    )
    return 2 * 6371.0 * math.asin(math.sqrt(a))


def angle_diff(a, b):
    return (a - b + 180) % 360 - 180


@dataclass
class Plane:
    icao24: str
    callsign: str = ""
    history: deque = field(default_factory=deque)
    last: dict = None
    last_time: int = 0
    inbound: bool = False
    holding: bool = False
    was_holding: bool = False
    landed: bool = False
    eta: float = None
    predictions: list = field(default_factory=list)


class ArrivalTracker:
    def __init__(self, airport, radius_km=150, rush_threshold=12):
        self.airport = airport
        self.radius_km = radius_km
        self.rush_threshold = rush_threshold
        self.planes = {}
        self.rush = False
        self.now = 0


    def update(self, e):
        t = e.get("time_position") or e["event_time"]
        plane = self.planes.setdefault(e["icao24"], Plane(e["icao24"]))
        if t <= plane.last_time:
            return []
        plane.callsign = e.get("callsign") or plane.callsign

        dist = distance_km(e["latitude"], e["longitude"], self.airport.lat, self.airport.lon)
        alt = e.get("baro_altitude")
        if alt is None:
            alt = e.get("geo_altitude")
        if alt is None:
            alt = plane.history[-1][2] if plane.history else 0.0
        self._remember(plane, e, t, dist, alt)

        if e.get("on_ground"):
            if plane.inbound and not plane.landed and dist < 5:
                return self._land(plane, t, "observed")
            plane.inbound = False
            return []
        if plane.landed:
            return []

        events = []
        was_inbound = plane.inbound
        plane.inbound = self._is_inbound(plane, dist, alt)
        events += self._check_holding(plane, t, dist)
        if plane.inbound:
            plane.eta = t + self._seconds_to_land(e, dist)
            plane.predictions.append((t, plane.eta))
            events.append(self._event("eta", plane, t, eta=round(plane.eta)))
        elif was_inbound:
            events.append(self._event("left", plane, t))
            plane.predictions.clear()
        return events

    def tick(self, now):
        self.now = max(self.now, now)
        events = []
        for key, plane in list(self.planes.items()):
            if self.now - plane.last_time < LOST_AFTER_SECONDS:
                continue
            if plane.inbound and not plane.landed:
                landing = self._landing_after_signal_loss(plane)
                if landing:
                    events += self._land(plane, landing, "estimated")
                else:
                    events.append(self._event("left", plane, self.now))
            del self.planes[key]

        due = self.due_soon()
        if not self.rush and due >= self.rush_threshold:
            self.rush = True
            events.append(self._airport_event("rush_started", due))
        elif self.rush and due <= self.rush_threshold - 3:
            self.rush = False
            events.append(self._airport_event("rush_ended", due))
        return events

    def due_soon(self):
        return sum(
            1
            for p in self.planes.values()
            if p.inbound and not p.landed and not p.holding
            and p.eta - self.now <= RUSH_WINDOW_SECONDS
        )


    def _is_inbound(self, plane, dist, alt):
        """The feed has no destination, so we infer it from how the plane flies."""
        height = alt - self.airport.elevation_m
        if dist > self.radius_km:
            return False
        if height > 1000 + 75 * dist:
            return False
        t = plane.last_time
        old = next((h for h in plane.history if t - h[0] <= 180), None)
        if old is None or t - old[0] < 40:
            return plane.inbound
        closer = old[1] - dist
        lower = old[2] - alt
        if plane.inbound:
            leaving = lower < -300 and closer < 0
            return not leaving
        return closer > 2 and lower > 100

    def _check_holding(self, plane, t, dist):
        turned = sum(h[3] for h in plane.history)
        high_enough = plane.history[-1][2] - self.airport.elevation_m > 1000
        circling = abs(turned) >= HOLDING_TURN_DEGREES and high_enough
        if circling and plane.inbound and not plane.holding:
            plane.holding = plane.was_holding = True
            return [self._event("holding_started", plane, t)]
        if plane.holding and (abs(turned) < 180 or not plane.inbound):
            plane.holding = False
            return [self._event("holding_ended", plane, t)]
        return []

    def _seconds_to_land(self, e, dist):
        speed = max(e.get("velocity") or APPROACH_SPEED, APPROACH_SPEED)
        path_km = self._path_km(e, dist)
        final_km = min(path_km, FINAL_LENGTH_KM)
        cruise_km = path_km - final_km
        return cruise_km * 1000 / ((speed + 110) / 2) + final_km * 1000 / (
            (min(speed, 95) + APPROACH_SPEED) / 2
        )

    def _path_km(self, e, dist):
        """Planes don't fly straight to the airport: they join a line to the runway first."""
        x, y = self._runway_frame(e["latitude"], e["longitude"])
        best = None
        for x_side in (x, -x):
            if x_side >= 0 and abs(y) < 3:
                path = x_side
            else:
                path = math.hypot(x_side - FINAL_LENGTH_KM, y) + FINAL_LENGTH_KM
            best = path if best is None else min(best, path)
        return max(best, dist)

    def _runway_frame(self, lat, lon):
        north = (lat - self.airport.lat) * 111.2
        east = (lon - self.airport.lon) * 111.2 * math.cos(math.radians(self.airport.lat))
        h = math.radians(self.airport.runway_heading)
        x = -(north * math.cos(h) + east * math.sin(h))
        y = east * math.cos(h) - north * math.sin(h)
        return x, y


    def _remember(self, plane, e, t, dist, alt):
        turn = 0.0
        if plane.last is not None:
            before, after = plane.last.get("true_track"), e.get("true_track")
            if t - plane.last_time > MAX_GAP_SECONDS:
                plane.history.clear()
            elif before is not None and after is not None:
                turn = angle_diff(after, before)
        plane.history.append((t, dist, alt, turn))
        while t - plane.history[0][0] > HISTORY_SECONDS:
            plane.history.popleft()
        plane.last, plane.last_time = e, t

    def _landing_after_signal_loss(self, plane):
        """Coverage near the ground is patchy. If the signal ended low and lined up with
        the runway, assume it landed and estimate when. Otherwise return None."""
        _, dist, alt, _ = plane.history[-1]
        _, y = self._runway_frame(plane.last["latitude"], plane.last["longitude"])
        if dist < 12 and alt - self.airport.elevation_m < 800 and abs(y) < 3:
            return plane.last_time + dist * 1000 / APPROACH_SPEED
        return None

    def _land(self, plane, landing_time, method):
        plane.landed, plane.inbound = True, False
        errors = {}
        for minutes in CHECKPOINTS_MIN:
            target = landing_time - minutes * 60
            near = [p for p in plane.predictions if abs(p[0] - target) <= 30]
            if near:
                made_at, predicted = min(near, key=lambda p: abs(p[0] - target))
                errors[str(minutes)] = round((predicted - landing_time) / 60, 2)
        plane.predictions.clear()
        return [
            self._event(
                "landed", plane, round(landing_time),
                landing_time=round(landing_time), method=method,
                error_minutes=errors, was_holding=plane.was_holding,
            )
        ]

    def _event(self, kind, plane, t, **extra):
        last = plane.last
        return {
            "arrival_event_id": f"{plane.icao24}_{t}_{kind}",
            "type": kind,
            "airport": self.airport.code,
            "event_time": t,
            "icao24": plane.icao24,
            "callsign": plane.callsign,
            "latitude": last["latitude"],
            "longitude": last["longitude"],
            "distance_km": round(plane.history[-1][1], 1),
            "altitude_m": plane.history[-1][2],
            "holding": plane.holding,
            **extra,
        }

    def _airport_event(self, kind, due):
        return {
            "arrival_event_id": f"{self.airport.code}_{self.now}_{kind}",
            "type": kind,
            "airport": self.airport.code,
            "event_time": self.now,
            "arrivals_next_15_min": due,
        }
