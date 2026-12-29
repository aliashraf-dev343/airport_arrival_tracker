"""Step 3: store positions and arrival events in Snowflake, in batches.

Each batch goes into a temporary table and is then merged by ID, so reading the same
Kafka message twice never creates a duplicate row.
"""
import os
import pathlib
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

import snowflake.connector
from dotenv import load_dotenv

from arrivals import config
from arrivals.kafka_io import log, make_consumer, read_batch, stop_on_sigterm

BATCH_SIZE = 5000
MAX_WAIT_SECONDS = 20
RETRY_WAITS = (2, 5, 15, 30)  # stays well below the 5 minute limit Kafka allows for processing

TARGETS = {
    config.TOPIC_PROCESSED: (
        "FLIGHT_POSITIONS",
        "event_id",
        {
            "event_id": "STRING", "event_time": "NUMBER", "ingest_ts": "TIMESTAMP_TZ",
            "processed_ts": "TIMESTAMP_TZ", "source": "STRING", "icao24": "STRING",
            "callsign": "STRING", "origin_country": "STRING", "time_position": "NUMBER",
            "last_contact": "NUMBER", "longitude": "FLOAT", "latitude": "FLOAT",
            "baro_altitude": "FLOAT", "geo_altitude": "FLOAT", "on_ground": "BOOLEAN",
            "velocity": "FLOAT", "true_track": "FLOAT", "vertical_rate": "FLOAT",
            "squawk": "STRING", "position_source": "NUMBER",
        },
    ),
    config.TOPIC_ARRIVALS: (
        "ARRIVAL_EVENTS",
        "arrival_event_id",
        {
            "arrival_event_id": "STRING", "type": "STRING", "airport": "STRING",
            "event_time": "NUMBER", "processed_ts": "TIMESTAMP_TZ", "icao24": "STRING",
            "callsign": "STRING", "distance_km": "FLOAT", "altitude_m": "FLOAT",
            "eta": "NUMBER", "landing_time": "NUMBER", "method": "STRING",
            "error_minutes": "VARIANT", "was_holding": "BOOLEAN",
            "arrivals_next_15_min": "NUMBER",
        },
    ),
}


def merge_sql(table, id_field, columns):
    def value(name, kind):
        return f"S.V:{name}" if kind == "VARIANT" else f"S.V:{name}::{kind}"

    names = ", ".join(c.upper() for c in columns)
    values = ", ".join(value(n, k) for n, k in columns.items())
    return (
        f"MERGE INTO {table} T USING ("
        f"SELECT V FROM (SELECT PARSE_JSON(RAW) AS V FROM LOAD_BATCH) "
        f"QUALIFY ROW_NUMBER() OVER (PARTITION BY V:{id_field}::STRING "
        f"ORDER BY V:processed_ts::STRING DESC) = 1"
        f") S ON T.{id_field.upper()} = S.V:{id_field}::STRING "
        f"WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({values})"
    )


def connect():
    load_dotenv(config.ROOT / "config" / "snowflake.env")
    names = ("ACCOUNT", "USER", "WAREHOUSE", "DATABASE", "SCHEMA", "ROLE")
    settings = {n.lower(): os.getenv(f"SNOWFLAKE_{n}") for n in names}
    missing = [f"SNOWFLAKE_{n.upper()}" for n, v in settings.items() if not v]
    key_file, password = os.getenv("SNOWFLAKE_PRIVATE_KEY_FILE"), os.getenv("SNOWFLAKE_PASSWORD")
    if key_file:
        settings["private_key_file"] = key_file
        if os.getenv("SNOWFLAKE_PRIVATE_KEY_PASSWORD"):
            settings["private_key_file_pwd"] = os.environ["SNOWFLAKE_PRIVATE_KEY_PASSWORD"]
    elif password:
        settings["password"] = password
    else:
        missing.append("SNOWFLAKE_PRIVATE_KEY_FILE or SNOWFLAKE_PASSWORD")
    if missing:
        raise SystemExit(f"Missing in config/snowflake.env: {missing}")
    return snowflake.connector.connect(**settings, autocommit=False)


class Sink:
    def __init__(self, connect_fn=connect, sleep=time.sleep):
        self._connect, self._sleep = connect_fn, sleep
        self._conn = None

    def _write(self, rows_by_topic):
        if self._conn is None:
            self._conn = self._connect()
            cur = self._conn.cursor()
            cur.execute("CREATE TEMPORARY TABLE IF NOT EXISTS LOAD_BATCH (RAW STRING)")
        cur = self._conn.cursor()
        for topic, rows in rows_by_topic.items():
            table, id_field, columns = TARGETS[topic]
            cur.execute("DELETE FROM LOAD_BATCH")
            cur.executemany("INSERT INTO LOAD_BATCH (RAW) VALUES (%s)", [(r,) for r in rows])
            cur.execute(merge_sql(table, id_field, columns))
        self._conn.commit()

    def save(self, messages):
        rows = {}
        for m in messages:
            rows.setdefault(m.topic(), []).append(m.value().decode("utf-8"))
        for wait in (*RETRY_WAITS, None):
            try:
                return self._write(rows)
            except snowflake.connector.errors.Error as e:
                self.close()
                if wait is None:
                    raise
                log(f"Snowflake write failed ({e}), retrying in {wait}s")
                self._sleep(wait)

    def close(self):
        conn, self._conn = self._conn, None
        if conn is not None:
            try:
                conn.close()
            except Exception as e:
                log(f"Closing Snowflake connection failed: {e}")


def main():
    stop_on_sigterm()
    sink = Sink()
    consumer = make_consumer("snowflake_sink_v2", list(TARGETS))
    log("Snowflake sink started")
    pending, started = [], time.time()
    try:
        while True:
            pending += read_batch(consumer)
            waited = time.time() - started
            if len(pending) >= BATCH_SIZE or (pending and waited >= MAX_WAIT_SECONDS):
                sink.save(pending)
                consumer.commit(asynchronous=False)  # only after Snowflake has the data
                log(f"Stored {len(pending)} events")
                pending = []
            if not pending:
                started = time.time()
    except KeyboardInterrupt:
        log("Stopping")
    finally:
        sink.close()
        consumer.close()


if __name__ == "__main__":
    main()
