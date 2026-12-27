import os
import re
import sys
import glob

import pandas as pd

# ---- Rules (bump RULES_VERSION whenever a rule changes) ----
RULES_VERSION = "rules_v1"
STALE_SECONDS = 600        # a fix older than this, relative to its snapshot, is stale
FUTURE_SECONDS = 60        # a fix newer than its snapshot by this much is suspicious
LAT_MIN, LAT_MAX = 28.0, 29.0   # broad Delhi bounds; tighten later if needed
LON_MIN, LON_MAX = 76.0, 78.0

# ---- Paths ----
BASE = os.path.dirname(os.path.abspath(__file__))
RAW_DIR = os.path.join(BASE, "data", "raw")
CLEAN_DIR = os.path.join(BASE, "data", "clean")
SUMMARY_DIR = os.path.join(CLEAN_DIR, "summary")

TEXT_COLS = {"vehicle_id": str, "route_id": str}


def read_raw(path):
    df = pd.read_csv(
        path,
        compression="gzip",
        dtype=TEXT_COLS,
        keep_default_na=False,
        na_values=[""],
    )
    for c in ["feed_ts", "vehicle_ts", "lat", "lon"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


def clean_hour(df):
    rows_in = len(df)

    # Exact repeats of the same bus in the same snapshot
    df = df.drop_duplicates(subset=["feed_ts", "vehicle_id"], keep="first").copy()
    duplicates = rows_in - len(df)

    # Flags
    df["flag_missing"] = df[["vehicle_id", "feed_ts", "vehicle_ts", "lat", "lon"]].isna().any(axis=1)
    df["flag_bad_coords"] = ~(df["lat"].between(LAT_MIN, LAT_MAX) & df["lon"].between(LON_MIN, LON_MAX))
    df["age_s"] = df["feed_ts"] - df["vehicle_ts"]
    df["flag_stale"] = df["age_s"] > STALE_SECONDS
    df["flag_future"] = df["age_s"] < -FUTURE_SECONDS
    df["is_valid"] = ~(df["flag_missing"] | df["flag_bad_coords"] | df["flag_stale"] | df["flag_future"])

    # Snapshot-level context on every row
    snap_sizes = df.groupby("feed_ts").size()
    snap_gaps = snap_sizes.index.to_series().diff()
    df["snapshot_vehicles"] = df["feed_ts"].map(snap_sizes)
    df["snapshot_gap_s"] = df["feed_ts"].map(snap_gaps)

    gaps = snap_gaps.dropna()
    summary = {
        "rules_version": RULES_VERSION,
        "rows_in": rows_in,
        "duplicates_dropped": duplicates,
        "rows_out": len(df),
        "snapshots": int(len(snap_sizes)),
        "vehicles_per_snapshot_median": float(snap_sizes.median()) if len(snap_sizes) else None,
        "median_snapshot_gap_s": float(gaps.median()) if len(gaps) else None,
        "max_snapshot_gap_s": float(gaps.max()) if len(gaps) else None,
        "missing_rows": int(df["flag_missing"].sum()),
        "bad_coord_rows": int(df["flag_bad_coords"].sum()),
        "stale_rows": int(df["flag_stale"].sum()),
        "future_rows": int(df["flag_future"].sum()),
        "valid_rows": int(df["is_valid"].sum()),
    }
    return df, summary


def hour_key(path):
    m = re.search(r"raw_(\d{4}-\d{2}-\d{2}_\d{2})\.csv\.gz$", os.path.basename(path))
    return m.group(1) if m else None


def process_hour(path, key):
    out = os.path.join(CLEAN_DIR, f"clean_{RULES_VERSION}_{key}.csv.gz")
    tmp = out + ".tmp"

    df, summary = clean_hour(read_raw(path))
    summary["hour"] = key

    df.to_csv(tmp, index=False, compression="gzip")

    # Read back and confirm the row count before publishing the file
    check = pd.read_csv(tmp, usecols=["feed_ts"], compression="gzip")
    if len(check) != summary["rows_out"]:
        os.remove(tmp)
        raise RuntimeError("row count mismatch after writing clean file")
    os.replace(tmp, out)

    pd.DataFrame([summary]).to_csv(
        os.path.join(SUMMARY_DIR, f"summary_{RULES_VERSION}_{key}.csv"), index=False
    )
    return summary


def build_coverage():
    # Combine the small per-hour summaries into one table
    files = sorted(glob.glob(os.path.join(SUMMARY_DIR, f"summary_{RULES_VERSION}_*.csv")))
    if not files:
        return None
    table = pd.concat((pd.read_csv(f) for f in files), ignore_index=True)
    table.to_csv(os.path.join(CLEAN_DIR, f"coverage_{RULES_VERSION}.csv"), index=False)
    return table


def main():
    force = "--force" in sys.argv
    os.makedirs(SUMMARY_DIR, exist_ok=True)

    done = skipped = 0
    for path in sorted(glob.glob(os.path.join(RAW_DIR, "raw_*.csv.gz"))):
        key = hour_key(path)
        if key is None:
            continue
        out = os.path.join(CLEAN_DIR, f"clean_{RULES_VERSION}_{key}.csv.gz")
        if os.path.exists(out) and not force:
            skipped += 1
            continue
        try:
            s = process_hour(path, key)
            done += 1
            print(f"{key}: {s['rows_out']} rows, {s['snapshots']} snapshots, "
                  f"{s['valid_rows']} valid, {s['stale_rows']} stale")
        except Exception as ex:
            print(f"{key}: error: {ex}")

    print(f"Cleaned {done} new hour(s), {skipped} already done. Rules: {RULES_VERSION}")
    build_coverage()


if __name__ == "__main__":
    main()