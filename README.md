# Airport Arrival Tracker

Airport ground teams book baggage crews, fuel trucks and gates around an expected landing
time. When that time is wrong, people stand idle or planes wait for a gate.

This project watches planes heading to one airport (Frankfurt) in real time and answers:

1. **When will each plane land?**
2. **Is it circling?** Then don't send the crew yet.
3. **Is a rush coming?** Then get extra staff.

It also checks itself: after each landing it compares the real time with what it predicted.

## How it works

```
          Live aircraft positions
          (~100 planes, every 20 sec)
                     │
                     ▼
               ┌──────────┐
               │ PRODUCER │  names and sends the data
               └────┬─────┘
                    ▼
        Kafka: flight_raw_events
                    │
                    ▼
        ┌───────────────────────┐
        │       PROCESSOR       │      bad data
        │ • checks the data     │─────────────────► Kafka: flight_dlq
        │ • predicts landings   │
        │ • spots circling      │
        │ • spots rush periods  │
        └─────┬───────────┬─────┘
              │           │
   valid positions    predictions and alerts
              ▼           ▼
   Kafka: flight_     Kafka: arrival_events
   processed_events       │
              │           ├──────────► DASHBOARD
              ▼           ▼            (ground team)
        ┌───────────────────────┐
        │    SNOWFLAKE SINK     │  batches, no duplicates
        └───────────┬───────────┘
                    ▼
                Snowflake
           (history and accuracy)
```

| Part | File |
|---|---|
| Reads positions every 20 seconds | `producer/flight_producer.py` |
| Predicts landings, spots circling and rushes | `consumer/processing_consumer.py`, `arrivals/tracker.py` |
| Web page for the ground team | `dashboard/app.py` |
| Stores history | `consumer/snowflake_consumer.py` |
| Settings | `arrivals/config.py`, `config/app.env` |

## Run it

Needs Python 3.10+.

```
python -m venv .venv
.venv\Scripts\activate            (Mac/Linux: source .venv/bin/activate)
pip install -r requirements-dev.txt
```

**Without Docker** (demo, everything in memory):

```
python scripts/demo.py live
```

**With Docker** (real Kafka):

```
docker compose -f docker/docker-compose.yml up -d --build
docker compose -f docker/docker-compose.yml logs -f processor
docker compose -f docker/docker-compose.yml down
```

Then open http://localhost:8080.

**With Snowflake:** copy `config/snowflake.env.example` to `config/snowflake.env`, fill it in,
run `sql/create_tables.sql` once, check with `python consumer/test_snowflake_conn.py`, then add
`--profile snowflake` before `up`.

## Test and measure

```
pytest
python scripts/record.py 240          record 80 minutes of traffic to data/
python scripts/measure_accuracy.py    how close were the predictions?
python scripts/demo.py                replay the recording at 20x speed
```

## Good to know

* **No data loss, no duplicates:** a message is marked done only after its result is safely
  stored. A crash can cause a repeat, and Snowflake merges by ID so repeats are not stored twice.
* **Destination is inferred.** The feed doesn't say where a plane is going, so we judge from
  height, distance and descent. Some planes for nearby airports may be included by mistake.
* **Some landings are estimated.** If the signal is lost just before the runway, the landing time
  is worked out from the last position. These are marked `estimated` and scored separately.
* **After a restart** the processor needs a few minutes of data before it can spot circling again.
* **One processor per airport**, because rush counts need every plane in one place.

## Data source

Positions come from the [OpenSky Network](https://opensky-network.org). Check its terms before any
commercial use. To use another provider, add a class to `arrivals/sources.py`.


