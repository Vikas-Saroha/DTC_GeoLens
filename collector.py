import os
import sys
import time
import requests
import psycopg2
from psycopg2.extras import execute_values
from google.transit import gtfs_realtime_pb2

URL = "https://dts-backend.transportstack.in/api/dataset/otd/get-file"
PARAMS = {"agency": "delhi-buses", "category": "realtime_gtfs", "filename": "VehiclePositions.pb"}
KEY = os.environ["DTC_API_KEY"].strip()
HEADERS = {"x-api-key": KEY}
MINUTES = int(os.environ.get("COLLECT_MINUTES", "5"))
EVERY_SECONDS = 60
MAX_CONSECUTIVE_ERRORS = 10

INSERT_SNAPSHOTS = """
    INSERT INTO raw_snapshots
        (feed_ts, vehicle_id, route_id, lat, lon, vehicle_ts, received_at)
    VALUES %s
    ON CONFLICT (feed_ts, vehicle_id) DO NOTHING
"""

INSERT_LOG = """
    INSERT INTO feed_fetch_log
        (feed_ts, received_at, vehicle_count, arrival_latency_seconds)
    VALUES (%s, %s, %s, %s)
"""


def fetch_rows():
    r = requests.get(URL, params=PARAMS, headers=HEADERS, timeout=30)
    r.raise_for_status()
    received_at = time.time()

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(r.content)
    feed_ts = feed.header.timestamp

    rows = []
    for e in feed.entity:
        if e.HasField("vehicle"):
            v = e.vehicle
            rows.append((
                feed_ts,
                v.vehicle.id,
                v.trip.route_id,
                round(v.position.latitude, 5),
                round(v.position.longitude, 5),
                v.timestamp,
                received_at,
            ))
    return rows, feed_ts, received_at


def connect():
    return psycopg2.connect(
        os.environ["SUPABASE_DB_URL"],
        connect_timeout=15,
        keepalives=1,
        keepalives_idle=30,
        keepalives_interval=10,
        keepalives_count=5,
    )


def main():
    conn = None
    end = time.time() + MINUTES * 60
    inserted_total = 0
    consecutive_errors = 0

    while time.time() < end:
        try:
            if conn is None:
                conn = connect()

            rows, feed_ts, received_at = fetch_rows()

            # Snapshot rows and the log line commit together, or not at all
            with conn.cursor() as cur:
                if rows:
                    execute_values(cur, INSERT_SNAPSHOTS, rows)
                cur.execute(
                    INSERT_LOG,
                    (feed_ts, received_at, len(rows), received_at - feed_ts),
                )
            conn.commit()

            consecutive_errors = 0
            inserted_total += len(rows)
            print(f"Fetched {len(rows)} vehicles" if rows else "Empty feed", flush=True)

        except Exception as ex:
            consecutive_errors += 1
            print(f"Error ({consecutive_errors}/{MAX_CONSECUTIVE_ERRORS}): {ex}", flush=True)
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
                try:
                    conn.close()
                except Exception:
                    pass
                conn = None
            if consecutive_errors >= MAX_CONSECUTIVE_ERRORS:
                sys.exit(f"CRITICAL: aborting after {MAX_CONSECUTIVE_ERRORS} consecutive failures.")

        time.sleep(EVERY_SECONDS)

    if conn is not None:
        conn.close()
    print(f"Done. Rows sent to database: {inserted_total}", flush=True)


if __name__ == "__main__":
    main()
