import csv
import gzip
import hashlib
import os
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import psycopg2
from dotenv import load_dotenv

load_dotenv()

DB_URL = os.environ["SUPABASE_DB_URL"]
DRY_RUN = os.environ.get("DRY_RUN", "1") == "1"   # 1 = check only, 0 = delete
BASE = os.path.dirname(os.path.abspath(__file__))
OUT_DIR = os.path.join(BASE, "data", "raw")
IST = ZoneInfo("Asia/Kolkata")
SAFETY = timedelta(minutes=15)
COLS = ["feed_ts", "vehicle_id", "route_id", "lat", "lon", "vehicle_ts"]

HOURS_SQL = """
    SELECT DISTINCT date_trunc('hour', to_timestamp(feed_ts) AT TIME ZONE 'Asia/Kolkata') AS h
    FROM raw_snapshots
    ORDER BY h
"""
EXPORT_SQL = """
    SELECT
        feed_ts,
        vehicle_id,
        route_id,
        lat,
        lon,
        vehicle_ts,
        received_at
    FROM raw_snapshots
    WHERE feed_ts >= %s AND feed_ts < %s
    ORDER BY feed_ts, vehicle_id
"""
DELETE_SQL = "DELETE FROM raw_snapshots WHERE feed_ts >= %s AND feed_ts < %s"


def connect():
    conn = psycopg2.connect(DB_URL)
    with conn.cursor() as cur:
        cur.execute("SET statement_timeout = 0")  # prevent Supabase from killing large deletes
    conn.commit()
    return conn


def format_row(row):
    # Convert database values into consistent strings matching standard CSV output
    return ["" if val is None else str(val) for val in row]


def hash_rows(rows):
    h = hashlib.sha256()
    for row in rows:
        line = "|".join(row).encode("utf-8") + b"\n"
        h.update(line)
    return h.hexdigest()


def sync_hour(conn, h_start):
    start = int(h_start.timestamp())
    end = start + 3600
    path = os.path.join(OUT_DIR, f"raw_{h_start:%Y-%m-%d_%H}.csv.gz")
    tmp = path + ".tmp"

    # 1. Export this hour from Supabase
    with conn.cursor() as cur:
        cur.execute(EXPORT_SQL, (start, end))
        raw_rows = cur.fetchall()
    if not raw_rows:
        return "nothing to sync"

    formatted_rows = [format_row(r) for r in raw_rows]
    n = len(formatted_rows)
    expected_hash = hash_rows(formatted_rows)

    # 2. Write compressed CSV, read it back, and verify SHA-256 hash before deleting
    with gzip.open(tmp, mode="wt", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(COLS)
        writer.writerows(formatted_rows)

    with gzip.open(tmp, mode="rt", encoding="utf-8", newline="") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        read_back = list(reader)

    if header != COLS or len(read_back) != n or hash_rows(read_back) != expected_hash:
        os.remove(tmp)
        return "VERIFY FAILED, Supabase data kept"

    os.replace(tmp, path)

    if DRY_RUN:
        return f"dry run: verified {n} rows, would delete"

    # 3. Delete from Supabase only after local file passes verification
    with conn.cursor() as cur:
        cur.execute(DELETE_SQL, (start, end))
        deleted = cur.rowcount
    if deleted != n:
        conn.rollback()
        return f"DELETE MISMATCH ({deleted} vs {n}), rolled back"
    conn.commit()
    return f"synced and deleted {n} rows"


def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    now = datetime.now(IST)
    conn = connect()

    with conn.cursor() as cur:
        cur.execute(HOURS_SQL)
        hours = [r[0] for r in cur.fetchall()]
    conn.commit()

    print("DRY RUN" if DRY_RUN else "LIVE: deletions enabled")

    if hours:
        oldest = hours[0].replace(tzinfo=IST)
        if now - oldest > timedelta(hours=12):
            print(f"WARNING: oldest unsynced hour is {oldest:%Y-%m-%d %H:%M} IST, over 12 hours old")

    for naive in hours:
        h = naive.replace(tzinfo=IST)
        if h + timedelta(hours=1) + SAFETY > now:
            print(f"{h:%Y-%m-%d %H:%M} IST: not complete yet, skipped")
            continue
        try:
            result = sync_hour(conn, h)
        except Exception as ex:
            try:
                conn.rollback()
            except Exception:
                conn = connect()  # reconnect with statement_timeout = 0
            result = f"error: {ex}"
        print(f"{h:%Y-%m-%d %H:%M} IST: {result}")

    conn.close()


if __name__ == "__main__":
    main()
