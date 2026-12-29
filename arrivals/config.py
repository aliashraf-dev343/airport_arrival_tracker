"""All settings in one place. Every value can be overridden in config/app.env."""
import os
import pathlib
from dataclasses import dataclass

from dotenv import load_dotenv

ROOT = pathlib.Path(__file__).resolve().parents[1]
load_dotenv(ROOT / "config" / "app.env")


@dataclass(frozen=True)
class Airport:
    code: str
    name: str
    lat: float
    lon: float
    elevation_m: float
    runway_heading: float


AIRPORTS = {
    "FRA": Airport("FRA", "Frankfurt", 50.0333, 8.5706, 111.0, 249.5),
}

AIRPORT = AIRPORTS[os.getenv("AIRPORT", "FRA")]

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_RAW = "flight_raw_events"
TOPIC_PROCESSED = "flight_processed_events"
TOPIC_ARRIVALS = "arrival_events"
TOPIC_DLQ = "flight_dlq"

SOURCE = os.getenv("SOURCE", "live")
FEED_URL = os.getenv("FEED_URL", "https://opensky-network.org/api/states/all")
FEED_TOKEN_URL = os.getenv("FEED_TOKEN_URL", "")
FEED_CLIENT_ID = os.getenv("FEED_CLIENT_ID", "")
FEED_CLIENT_SECRET = os.getenv("FEED_CLIENT_SECRET", "")
POLL_SECONDS = float(os.getenv("POLL_SECONDS", "20"))
REPLAY_FILE = os.getenv("REPLAY_FILE", str(ROOT / "data" / "recording.jsonl"))
REPLAY_SPEED = float(os.getenv("REPLAY_SPEED", "20"))

RADIUS_KM = float(os.getenv("RADIUS_KM", "150"))

RUSH_THRESHOLD = int(os.getenv("RUSH_THRESHOLD", "12"))
