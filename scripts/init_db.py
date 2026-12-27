import duckdb

# This automatically creates 'dtc_analytics.duckdb' in your GeoLens folder
con = duckdb.connect("dtc_analytics.duckdb")

# Create the table that will store your daily route summaries
con.execute("""
    CREATE TABLE IF NOT EXISTS fact_route_hourly (
        service_date        DATE,
        day_of_week         INTEGER,
        hour_of_day         INTEGER,
        route_id            VARCHAR,
        total_distance_m    DOUBLE,
        total_travel_sec    DOUBLE,
        active_unique_buses INTEGER,
        idling_pings        INTEGER,
        total_pings         INTEGER,
        PRIMARY KEY (service_date, hour_of_day, route_id)
    );
""")

print("Database and table created successfully!")
con.close()
