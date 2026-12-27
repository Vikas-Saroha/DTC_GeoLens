import duckdb

# 1. Connect to your new database
con = duckdb.connect("dtc_analytics.duckdb")

# 2. Define the folder and target date properly
CLEAN_FOLDER = "data"
target_date = "2026-12-22"

# Searches inside data/summary/ (and any subfolders under data/) for summary CSVs
file_pattern = f"{CLEAN_FOLDER}/**/summary_rules_v1_{target_date}*.csv"

# 3. Read the CSVs directly in place and insert daily route summaries
con.execute(f"""
    INSERT OR REPLACE INTO fact_route_hourly
    WITH raw_day AS (
        SELECT * FROM read_csv_auto('{file_pattern}', union_by_name = true)
    ),
    bus_segments AS (
        SELECT
            CAST(to_timestamp(vehicle_ts) AT TIME ZONE 'Asia/Kolkata' AS DATE) AS service_date,
            dayofweek(to_timestamp(vehicle_ts) AT TIME ZONE 'Asia/Kolkata') AS day_of_week,
            hour(to_timestamp(vehicle_ts) AT TIME ZONE 'Asia/Kolkata') AS hour_of_day,
            CAST(route_id AS VARCHAR) AS route_id,
            CAST(vehicle_id AS VARCHAR) AS vehicle_id,
            vehicle_ts - LAG(vehicle_ts) OVER (PARTITION BY vehicle_id ORDER BY vehicle_ts) AS dt_sec,
            6371000.0 * 2.0 * ASIN(SQRT(
                POWER(SIN(RADIANS(lat - LAG(lat) OVER (PARTITION BY vehicle_id ORDER BY vehicle_ts)) / 2.0), 2) +
                COS(RADIANS(LAG(lat) OVER (PARTITION BY vehicle_id ORDER BY vehicle_ts))) * COS(RADIANS(lat)) *
                POWER(SIN(RADIANS(long - LAG(long) OVER (PARTITION BY vehicle_id ORDER BY vehicle_ts)) / 2.0), 2)
            )) AS dist_m
        FROM raw_day
    )
    SELECT
        service_date,
        day_of_week,
        hour_of_day,
        route_id,
        SUM(COALESCE(dist_m, 0)) AS total_distance_m,
        SUM(CASE WHEN dt_sec BETWEEN 1 AND 300 THEN dt_sec ELSE 0 END) AS total_travel_sec,
        COUNT(DISTINCT vehicle_id) AS active_unique_buses,
        SUM(CASE WHEN dt_sec > 0 AND (dist_m / dt_sec) < 1.0 THEN 1 ELSE 0 END) AS idling_pings,
        COUNT(*) AS total_pings
    FROM bus_segments
    WHERE service_date = DATE '{target_date}'
    GROUP BY 1, 2, 3, 4;
""")

# 4. Preview the loaded rows
df = con.execute("SELECT * FROM fact_route_hourly LIMIT 10;").df()
print(df)

con.close()
