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


def fetch_rows():

    r = requests.get(
        URL,
        params=PARAMS,
        headers=HEADERS,
        timeout=30
    )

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


def main():
    conn = psycopg2.connect(os.environ["SUPABASE_DB_URL"])
    conn.autocommit = True
    cur = conn.cursor()
    end = time.time() + MINUTES * 60
    inserted_total = 0
    consecutive_errors = 0

    while time.time() < end:
        try:
            rows, feed_ts, received_at = fetch_rows()
            consecutive_errors = 0
            cur.execute(
    """
    INSERT INTO feed_fetch_log (
        feed_ts,
        received_at,
        vehicle_count,
        arrival_latency_seconds
    )
    VALUES (%s, %s, %s, %s)
    """,
    (
        feed_ts,
        received_at,
        len(rows),
        received_at - feed_ts
    )
)
            if rows:
                execute_values(
                    cur,
                    "INSERT INTO raw_snapshots "
                    "(feed_ts, vehicle_id, route_id, lat, lon, vehicle_ts, received_at) "
                    "VALUES %s "
                    "ON CONFLICT (feed_ts, vehicle_id) DO NOTHING",
                    rows,
                )
                inserted_total += len(rows)
                print(f"Fetched {len(rows)} vehicles", flush=True)
            else:
                print("Empty feed", flush=True)

            conn.commit()
        except Exception as ex:
            conn.rollback()
            consecutive_errors += 1
            print(f"Error ({consecutive_errors}/{MAX_CONSECUTIVE_ERRORS}): {ex}", flush=True)
            if consecutive_errors >= MAX_CONSECUTIVE_ERRORS:
                cur.close()
                conn.close()
                sys.exit(f"CRITICAL: Aborting after {MAX_CONSECUTIVE_ERRORS} consecutive failures.")
        time.sleep(EVERY_SECONDS)

    cur.close()
    conn.close()
    print(f"Done. Rows sent to database: {inserted_total}", flush=True)


if __name__ == "__main__":
    main()
