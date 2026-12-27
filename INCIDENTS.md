# Production Incident Log — GeoLens Transit Pipeline

## INC-001: Upstream API DNS Migration Outage (Dec 26, 2026)

| Attribute | Details |
| :--- | :--- |
| **Incident ID** | `INC-001` |
| **Status** | Resolved |
| **Outage Window** | `2026-12-26 02:00 IST` – `2026-12-26 19:43 IST` |
| **Duration** | ~17 hours 43 minutes |
| **Data Loss** | ~1,063 minute-level GTFS-RT snapshots (unrecoverable; live-only feed) |

### 1. Root Cause
The Delhi Transport Stack GTFS-RT API (`VehiclePositions.pb`) previously resolved via the bare root domain `https://transportstack.in`. Overnight, the upstream provider decommissioned DNS resolution for the bare domain, requiring all requests to target `https://transportstack.in`.

Because `collector.py` caught exceptions to prevent single-minute network blips from aborting 4-hour GitHub Actions batches, the job continued exiting with status `0` while logging `NameResolutionError`.

### 2. Resolution
* Migrated `URL` in `collector.py` to `https://transportstack.in`.
* Verified live ingestion into Supabase (`raw_snapshots`) and confirmed hourly `.csv.gz` archival via local `sync.py`.

### 3. Analytics & Modeling Handling
* Logged the exact downtime window in `data/outage_log.csv`.
* **SQL / Pandas:** Flagged affected hours as `OUTAGE` (distinguishing missing telemetry from `0` active vehicles) and excluded the window from daily volume aggregations and time-series training features.
* **Power BI:** Annotated the gap explicitly on trend visuals rather than interpolating across missing hours.

### 4. Preventive Action Items
* [ ] Enforce a consecutive failure threshold in `collector.py` (`sys.exit(1)` after 10 failed polls) so GitHub Actions triggers immediate email alerts on upstream outages.
* [ ] Move all feature development, SQL transformations, and modeling off `main` onto feature branches via Pull Requests.
