import math

from arrivals.config import AIRPORTS
from arrivals.tracker import ArrivalTracker, angle_diff, distance_km

FRA = AIRPORTS["FRA"]
START = 1_800_000_000


def pos(t, east_km, north_km, alt, track, speed=100.0, icao="abc123", ground=False):
    return {
        "icao24": icao,
        "callsign": "TEST1",
        "event_time": t,
        "time_position": t,
        "latitude": FRA.lat + north_km / 111.2,
        "longitude": FRA.lon + east_km / (111.2 * math.cos(math.radians(FRA.lat))),
        "baro_altitude": alt,
        "geo_altitude": alt,
        "velocity": speed,
        "true_track": track,
        "on_ground": ground,
    }


def straight_in(tracker, icao="abc123", start_km=60, t0=START, stop_km=0.0):
    h = math.radians(FRA.runway_heading)
    events, t, d = [], t0, float(start_km)
    while d > stop_km:
        alt = FRA.elevation_m + 52 * d
        speed = 72 if d < 18 else 110
        e = pos(t, -d * math.sin(h), -d * math.cos(h), alt, FRA.runway_heading, speed, icao)
        events += tracker.update(e) + tracker.tick(t)
        d -= speed * 20 / 1000
        t += 20
    return events, t


def kinds(events):
    return [e["type"] for e in events]


def test_helpers():
    assert angle_diff(10, 350) == 20
    assert angle_diff(350, 10) == -20
    assert 390 < distance_km(50.03, 8.57, 52.36, 13.51) < 440


def test_landing_is_predicted_and_scored():
    tracker = ArrivalTracker(FRA)
    events, t = straight_in(tracker)
    events += tracker.update(pos(t, 0, 0, FRA.elevation_m, 250, 30, ground=True))
    assert "eta" in kinds(events)
    landed = [e for e in events if e["type"] == "landed"]
    assert len(landed) == 1
    assert landed[0]["method"] == "observed"
    assert abs(landed[0]["error_minutes"]["5"]) < 1.5


def test_landing_is_estimated_when_signal_lost_near_runway():
    tracker = ArrivalTracker(FRA)
    events, t = straight_in(tracker, stop_km=5)
    events += tracker.tick(t + 200)
    landed = [e for e in events if e["type"] == "landed"]
    assert len(landed) == 1
    assert landed[0]["method"] == "estimated"


def test_signal_lost_far_away_is_not_a_landing():
    tracker = ArrivalTracker(FRA)
    events, t = straight_in(tracker, stop_km=40)
    events += tracker.tick(t + 200)
    assert "landed" not in kinds(events)
    assert "left" in kinds(events)


def test_overflight_is_ignored():
    tracker = ArrivalTracker(FRA)
    events = []
    for i in range(40):
        events += tracker.update(pos(START + i * 20, -80 + i * 4, 5, 11000, 90, 200))
        events += tracker.tick(START + i * 20)
    assert events == []


def test_departure_is_ignored():
    tracker = ArrivalTracker(FRA)
    events = []
    for i in range(30):
        events += tracker.update(pos(START + i * 20, 2 + i * 3, 0, 300 + i * 200, 90, 150))
    assert events == []


def test_circling_plane_raises_and_clears_holding():
    tracker = ArrivalTracker(FRA)
    events, t = straight_in(tracker, start_km=70, stop_km=45)
    h = math.radians(FRA.runway_heading)
    cx, cy = -45 * math.sin(h), -45 * math.cos(h)
    for i in range(24):
        a = math.radians(30 * i)
        events += tracker.update(
            pos(t, cx + 4 * math.cos(a), cy + 4 * math.sin(a), 2450, (-30 * i) % 360)
        )
        t += 20
    assert kinds(events).count("holding_started") == 1
    more, _ = straight_in(tracker, start_km=44, t0=t)
    assert "holding_ended" in kinds(more)


def test_rush_starts_once_and_ends():
    tracker = ArrivalTracker(FRA, rush_threshold=3)
    h = math.radians(FRA.runway_heading)
    events = []
    for step in range(80):
        t = START + step * 20
        for n in range(4):
            d = 40 + n * 6 - step * 1.8
            if d > 0:
                events += tracker.update(
                    pos(t, -d * math.sin(h), -d * math.cos(h), 111 + 52 * d, 249.5, 90, f"p{n}")
                )
        events += tracker.tick(t)
    assert kinds(events).count("rush_started") == 1
    assert kinds(events).count("rush_ended") == 1


def test_repeated_position_is_ignored():
    tracker = ArrivalTracker(FRA)
    e = pos(START, 50, 0, 2500, 270)
    tracker.update(e)
    assert tracker.update(e) == []
    assert len(tracker.planes["abc123"].history) == 1
