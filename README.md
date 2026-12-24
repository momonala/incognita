# Incognita

[![CI](https://github.com/momonala/incognita/actions/workflows/ci.yml/badge.svg)](https://github.com/momonala/incognita/actions/workflows/ci.yml)

Personal GPS tracking and travel visualization system. Collects location data from a GPS app ([Trace](https://github.com/momonala/Trace) or [Overland](https://github.com/aaronpk/Overland-iOS)) and HealthKit exports from an iOS export app, then provides interactive dashboards for GPS tracking, flight history, countries visited, and health metrics.

## Screenshots

![GPS trip tracks overlaid on a satellite map](static/img/gps_trips_map.png)
*GPS trip tracks for a date range, visualized on a satellite map*

![Global flights map with animated routes](static/img/flights_global_map.png)
*Global flight history with animated routes and travel statistics*

## Prerequisites

- Python 3.12+
- uv (Python package manager)
- phone with Trace or Overland installed for GPS dumps
- Apple push key (optional, for alerts in Trace)
- [spyglass](https://github.com/momonala/spyglass) server running locally (optional, for metrics — `cd ../spyglass && uv run spyglass serve`)

## Installation

1. Clone and install dependencies:
   ```bash
   git clone <repository-url>
   cd incognita
   curl -LsSf https://astral.sh/uv/install.sh | sh
   uv sync
   ```

2. Copy `.env.example` to `.env` and fill in:
   ```bash
   MAPBOX_API_KEY=...          # Required for maps
   GOOGLE_MAPS_API_KEY=...     # Optional (some views)
   APNS_KEY="..."              # Optional (heartbeat alerts): the .p8 key on one line, newlines as \n
   APNS_KEY_ID=...             # Optional (heartbeat alerts)
   APNS_TEAM_ID=...            # Optional (heartbeat alerts)
   ```

3. Initialize the database — see [Database Refresh](#database-refresh).

## Running

### Data API Server (GPS Data Receiver)

Receives GPS data from Overland app:

```bash
uv run data-api
# or: python -m incognita.data_api
```

Server runs on port 5003. Configure Overland app to POST to:
- `http://your-server-ip:5003/dump` - Receive location data
- `http://your-server-ip:5003/heartbeat` - Heartbeat endpoint

Set `TRACE_API_TOKEN` in `.env` (the server refuses to start without it; see [API Endpoints](#api-endpoints)).
Generate one with `python3 -c 'import secrets; print(secrets.token_urlsafe(32))'` and paste the same value
into the Trace app's Settings.

### Web Dashboard

Main Flask application for viewing data:

```bash
uv run app
# or: python -m incognita.app
```

Open `http://localhost:5004` — see [API Endpoints](#api-endpoints) for the full route list.

## Project Structure

```bash
incognita/
├── incognita/
│   ├── app.py                  # Main Flask web app (port 5004)
│   ├── data_api.py             # GPS data receiver server (port 5003)
│   ├── apns.py                 # Push notifications to the Trace app
│   ├── database.py             # SQLite ingest and GeoJSON parsing
│   ├── health_database.py      # HealthKit sample ingest/query (health_data.db)
│   ├── motion_stats.py         # Daily motion stats from geo_data.db
│   ├── gps_geometry.py         # Haversine distance and segment metrics on point series
│   ├── gps_trips_renderer.py   # Raw GPS trips (load, segment, simplify) + PyDeck map HTML
│   ├── gps_export.py           # Standalone GPS trace export page rendering
│   ├── flights.py              # Flight data processing
│   ├── countries.py            # Country tracking
│   ├── observability.py        # Spyglass metrics reporting helpers
│   ├── data_models.py          # Pydantic schemas (MotionStatsRange, HealthDump, etc.)
│   ├── utils.py                # Utility functions
│   ├── env.py                  # Secrets loaded from .env (git-ignored)
│   └── scripts/
│       ├── refresh_db.py       # Rebuild database from raw files
│       ├── health_step_duplicates.py  # Find days with step data from multiple hardware versions
│       └── generate_video.py   # Generate video from GPS tracks
├── ../incognita_raw_data/                # Organized GeoJSON files (sibling to repo)
│   └── YYYY/MM/DD/HH/          # Hierarchical structure
├── templates/                  # Jinja2 templates
│   ├── index.html
│   ├── gps.html
│   ├── gps_export.html
│   ├── flights.html
│   ├── passport.html
│   ├── health.html
│   ├── live.html
│   └── navbar.html
├── static/                     # Static assets
│   ├── trips_trace.js          # Shared deck.gl comet-trace animation (live + gps pages)
│   ├── table_utils.js
│   └── styles.css
├── data/
│   ├── geo_data.db             # SQLite database: GPS/motion data
│   ├── health_data.db          # SQLite database: HealthKit samples
│   └── push_device_token       # Push token of the phone running Trace
```

## Architecture

```mermaid
flowchart LR
    subgraph Mobile
        iPhone[iPhone] -->|HTTP POST| Overland[Overland App]
        iPhone -->|HealthKit export| HKApp[iOS Health Export App]
    end
    subgraph Server
        Overland -->|GeoJSON| DataAPI[Data API :5003]
        HKApp -->|HealthKit batches| DataAPI
        DataAPI -->|Store| Files[incognita_raw_data /YYYY/MM/DD/HH/]
        DataAPI -->|Update| DB[(geo_data.db)]
        DataAPI -->|Update| HealthDB[(health_data.db)]
        DataAPI -->|Heartbeat forward| WebApp
    end
    subgraph Web
        DB -->|Query| WebApp[Flask App :5004]
        HealthDB -->|Query| WebApp
        WebApp -->|Render| GPS[GPS Map]
        WebApp -->|Render| Flights[Flight Tracker]
        WebApp -->|Render| Passport[Countries Visited]
        WebApp -->|Render| Live[Live Location]
        WebApp -->|Render| Health[Health Dashboard]
    end
```

**Data flow:** iPhone → Overland App / HealthKit export app → HTTP POST → Data API → GeoJSON files + SQLite → Flask Web App → Interactive Maps

## API Endpoints

### Data API Server (`:5003`)

All endpoints except `/`, `/status` and `/observability` need the `Authorization: Bearer <TRACE_API_TOKEN>` header.

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/` | GET | Health check |
| `/status` | GET | Server status |
| `/dump` | POST | Receive GeoJSON location data (stored one file per UTC minute), or a Fiido Ride upload (stored whole, see [Fiido rides](#fiido-rides)) |
| `/heartbeat` | POST | Heartbeat endpoint for monitoring; forwards to web app |
| `/snooze` | POST | Mute downtime alerts for `{"minutes": 1–1440}` or `{"hours": 1–24}` (phone intentionally offline); `minutes` wins if both are sent |
| `/push-token` | POST | Store the phone's push token (`{"token": "<hex>"}`), sent by Trace on each launch |
| `/ios-dump` | POST | Receive HealthKit sample batches from the iOS export app |
| `/health-data` | GET | Daily HealthKit summary (steps, distance, energy, flights climbed) |
| `/motion-stats` | GET | Daily GPS motion summary from SQLite (distance, speed, altitude, by motion type) |
| `/motion-stats-range` | GET | Motion summaries for the last N days (`days`, default 7, max 366) |
| `/health-data-range` | GET | Daily health summaries for the last N days (`days`, default 7, max 366) |
| `/coordinates` | GET | Fetch simplified coordinates from raw GPS files |
| `/observability` | GET | Redirect to the Spyglass-hosted observability dashboard |

### Web App (`:5004`)

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/` | GET | Home page |
| `/gps` | GET/POST | GPS tracking map (date range selection); ranges ≤7 days render an animated comet-trace, longer ranges a static map |
| `/gps/export` | GET | Standalone GPS trace export page with motion stats and an interactive map (`title`, `start_date`, `end_date` query params) |
| `/flights` | GET | Flight history dashboard |
| `/passport` | GET | Countries visited visualization |
| `/health` | GET | HealthKit dashboard page (steps, distance, energy, flights climbed, heart rate, etc.) |
| `/health/meta` | GET | Available devices and date range for the Health dashboard's filter controls |
| `/health/data` | GET | Daily-aggregated chart data and raw samples for a given `metric` (+ `from`/`to`/`device` filters) |
| `/health/table` | GET | One row per day with a column per HealthKit metric |
| `/health/summary` | GET | Deduplicated totals/averages per metric over a date window |
| `/live` | GET | Live location map with animated day-path replay |
| `/live/current` | GET | JSON snapshot of current location, GPS fix time, and last heartbeat time |
| `/live/health` | GET | Proxies today's health stats from the iOS health API |
| `/internal/heartbeat` | POST | Internal endpoint; receives forwarded heartbeat from data API to update last-seen time |
| `/observability` | GET | Redirect to the Spyglass-hosted observability dashboard |

### `/coordinates`

Query params (pass at most one; neither means the last 24 hours):
- `date` - `YYYY-MM-DD` or `today`; one local calendar day
- `lookback_hours` - Number of hours to look back

Response:
```json
{
  "status": "success",
  "count": 1234,
  "lookback_hours": 24,
  "paths": [
    [
      {
        "timestamp": "2025-01-01T12:00:00Z",
        "latitude": 52.5200,
        "longitude": 13.4050
      }
    ],
    ...
  ]
}
```

### `/motion-stats`

Daily GPS activity from `geo_data.db` for the full calendar day. Moving distance, speed, and per-motion breakdowns use rows with `speed > 0`; `motion_type.stationary` reports time only (distance is always 0). Distance and time use haversine segments between consecutive readings; altitude gain/loss uses moving rows only; speeds use per-row Overland values (m/s).

Query params:
- `date` - Calendar day as `YYYY-MM-DD`, or `today` (default: today in local time)

Response:
```json
{
  "date": "2025-01-01",
  "total_km": 12.5,
  "max_speed_m_s": 20.0,
  "avg_speed_m_s": 5.0,
  "time_spent_seconds": 3600.0,
  "altitude_ascended_m": 150.0,
  "altitude_descended_m": 75.0,
  "motion_type": {
    "automotive": { "distance_km": 6.5, "time_seconds": 3000.0 },
    "cycling": { "distance_km": 3.0, "time_seconds": 300.0 },
    "running": { "distance_km": 1.5, "time_seconds": 150.0 },
    "stationary": { "distance_km": 0.0, "time_seconds": 900.0 },
    "unknown": { "distance_km": 1.0, "time_seconds": 100.0 },
    "walking": { "distance_km": 2.0, "time_seconds": 200.0 }
  }
}
```

`motion_type` keys: `automotive`, `cycling`, `running`, `stationary`, `unknown`, `walking`. Only rows with `speed > 0` contribute distance and moving time; `stationary` time is summed from rows labeled `stationary` on the full-day timeline.

## Data Model

```
overland (table)
├── timestamp: TEXT (PK, ISO 8601 format)
├── lon: REAL (longitude)
├── lat: REAL (latitude)
├── speed: REAL (m/s, nullable)
├── altitude: REAL (meters, nullable)
├── horizontal_accuracy: REAL (meters)
├── motion: TEXT (nullable)
└── geojson_file: TEXT (source file path)
```

Fiido Ride uploads (`/dump` bodies with a `fiido_ride` field) go to their own tables in the same database, never to `overland`:
```
fiido_rides (table, one row per ride)
├── id: TEXT (PK, the app's ride UUID)
├── start_time, end_time: TEXT
├── start_odometer_km, end_odometer_km: REAL
├── start_battery_pct, end_battery_pct: INTEGER
├── max_speed_kmh: REAL
├── temperature_c: REAL (air temperature at the start, from Open-Meteo; NULL if unknown)
└── app_version: TEXT

fiido_gps (table, one row per GPS fix)
├── ride_id: TEXT (fiido_rides.id)
├── time: TEXT (ISO 8601 with milliseconds)
├── lat, lon: REAL
├── altitude: REAL (meters)
├── speed: REAL (m/s)
├── course: REAL (degrees)
└── horizontal_accuracy: REAL (meters)
```

One table per HealthKit metric (`data/health_data.db`, schema in `health_database.py`), one row per sample:
```
<metric> (table, e.g. step_count, heart_rate, distance, active_energy, flights_climbed)
├── uuid: TEXT (PK)
├── type, start, end: TEXT
├── value: REAL
├── unit, source: TEXT
├── device_name, device_model, device_manufacturer: TEXT
├── device_hardware_version, device_software_version: TEXT
├── metadata: TEXT (JSON)
└── batch_index: INTEGER
```

**Key constraints:**
- `timestamp` is the unique primary key (one row per timestamp)
- Data filtered by `horizontal_accuracy <= 200m` by default
- Files organized in `incognita_raw_data/YYYY/MM/DD/HH/` structure

## Data Organization

### File Structure

Raw GeoJSON files are organized hierarchically (by default stored in a `incognita_raw_data/` directory
adjacent to this repository, e.g. `../incognita_raw_data` when running commands from the project root):
```
incognita_raw_data/
└── YYYY/
    └── MM/
        └── DD/
            └── HH/
                └── YYYYMMDD-HHMM00-{hash}.geojson.gz
```

Each file is the posted GeoJSON as compact JSON (no indentation), gzipped. Read one with
`gzip.open(path, "rt")` or `zcat file.geojson.gz`.

`/dump` splits each upload by its points' own UTC timestamps, so a file only ever holds one minute.
Files are named using:
- Date/time prefix: `YYYYMMDD-HHMM00`, the minute the points belong to
- Content hash: Deterministic hash based on first/last timestamp + count
- Prevents duplicates: Same content = same filename

### Fiido rides

A `/dump` body with a `fiido_ride` field is a whole e-bike ride from the Fiido Ride app. It is kept
whole at `incognita_raw_data/fiido_rides/<ride id>.json.gz` and parsed into `fiido_rides` and
`fiido_gps`. Its points never reach `overland`, because the phone records the same ride. The ride's
telemetry frames stay only in the raw file; Fiido Ride's `sync/sync.sh` pulls these files and decodes
them. A ride ID that is already stored is skipped.

Uploads from Fiido Ride 0.6.7 on carry `temperature_c`. `fiido_rides` gained that column then; an older
database needs it added before the new code starts, or storing a ride fails:

```bash
sqlite3 data/geo_data.db "ALTER TABLE fiido_rides ADD COLUMN temperature_c REAL"
```

To add the temperature to rides uploaded before that, look it up and rebuild `fiido_rides` and `fiido_gps`
from the files:

```bash
uv run python -m incognita.scripts.backfill_fiido_temperature --dry-run
uv run python -m incognita.scripts.backfill_fiido_temperature
```

It only rewrites files without `temperature_c`, so it's safe to re-run.

The R2 mirror copies with `--immutable` and would fail every run on a rewritten file it already has. Right after
the backfill, overwrite those copies once, outside the mirror (on the Pi, from the repo, where the raw data lives):

```bash
rclone copy incognita_raw_data/fiido_rides r2:incognita/raw/fiido_rides --include "*.json.gz"
```

This is the one exception to never overwriting in R2: the new files hold everything the old ones did, plus the
temperature.

### Migrating plain `.geojson` files to gzip

Converts a tree of plain `.geojson` files (the pre-2026-11 format, and what the frozen R2 history
restores as). It writes a compact `.geojson.gz` next to each plain file, checks the copy decompresses
to identical JSON, then deletes the original and keeps the file's mtime. Unreadable files are left in
place and listed at the end. Safe to re-run.

```bash
uv run python -m incognita.scripts.migrate_raw_to_gzip --dry-run
uv run python -m incognita.scripts.migrate_raw_to_gzip
```

The data API only reads `.geojson.gz`, so stop the service before migrating and start it after the new code is deployed.
Each converted file is fsynced before its original is deleted. On the Pi's SD card that is the slow part: about
2.7 ms per file with the default 16 workers, so roughly 20 minutes of fsync for 406k files.

### Backup to Cloudflare R2

`projects_incognita_raw-r2-mirror.timer` runs `incognita.scripts.mirror_raw_to_r2` every hour. It
uploads every `.geojson.gz` and Fiido ride file modified since the last successful run (minus a 15-minute overlap) to
`r2:incognita/raw/`, one object per file at the same relative path, then records the run's start time in
`~/.local/state/incognita-r2-mirror/last_success`. A failed run leaves that marker alone, so the next run
retries the same files, and the unit shows as failed.

- Selection is by file mtime, so batches the phone sends late into an old day's directory are still picked up.
- It only ever runs `rclone copy` with `--immutable`: nothing in R2 is deleted or overwritten. Never use `rclone sync` here; R2 keeps no versions.
- The first run needs a start point and refuses to guess:

```bash
uv run -m incognita.scripts.mirror_raw_to_r2 --since "2026-11-08 21:30:00"   # local time
journalctl -u projects_incognita_raw-r2-mirror.service -n 20                  # last runs
```

Data from before the mirror existed is in `r2:incognita/raw_data/YYYY/MM/DD.tar.zst`: one archive per day,
plain indented `.geojson`, frozen.

### Restore from R2

1. Download and extract the day archives into `incognita_raw_data/`:
   `rclone copy r2:incognita/raw_data archives/` then `zstd -dc DAY.tar.zst | tar -x -C incognita_raw_data` for each.
2. Convert them: `uv run python -m incognita.scripts.migrate_raw_to_gzip`. The app ignores plain `.geojson`, so skipping this leaves the maps empty.
3. Copy the live mirror on top: `rclone copy r2:incognita/raw incognita_raw_data/`.
4. Rebuild SQLite: `uv run refresh-db`.

### Local copy on the Mac

On macOS the raw tree lives beside the repo, at `~/code/projects/incognita_raw_data`. Seed it once with the restore steps above, then pull new files from the live mirror whenever you need them:

```bash
rclone copy r2:incognita/raw ../incognita_raw_data --transfers 32 --fast-list --size-only
```

The mirror never deletes, so files removed or re-filed on the Pi stay in the local copy until you remove them by hand. The SQLite databases are not in R2: use `deploy db pull`, or rebuild with `uv run refresh-db`.

### Database Refresh

Rebuild database from raw files:
```bash
uv run refresh-db
# or: python -m incognita.scripts.refresh```

This script:
- Processes all `.geojson.gz` files in `incognita_raw_data/`
- Rebuilds `fiido_rides` and `fiido_gps` from `incognita_raw_data/fiido_rides/`
- Uses parallel processing for speed
- Creates SQLite database with WAL mode
- Filters by horizontal accuracy
- Creates timestamp index
- Runs VACUUM to optimize database

### Trip cache

`/coordinates` and the dashboard map read trip paths from `data/trip_cache.db`: one row per UTC day folder, holding that day's trips after segmentation and Douglas-Peucker simplification. Each row stores a fingerprint of the day folder's sorted filenames. `/dump` never rewrites an existing raw file, so a new file changes the fingerprint and the day is recomputed on its next read. A script that rewrites a raw file in place under the same name must delete that day's row. Today is no special case: it recomputes whenever a new minute file has arrived.

Trips are cut at UTC midnight, because each day is segmented on its own.

A cold cache fills lazily, about 1-2 s per day on the Pi. To fill all of history at once, run the backfill on a faster machine against an up-to-date copy of the raw data, then copy the file to the Pi before the first deploy that reads it (once the Pi has its own `trip_cache.db`, stop the services before replacing it):

```bash
rsync -a --delete --exclude .git pi-cloud:/home/mnalavadi/incognita/incognita_raw_data/ ../incognita_raw_data/
uv run python -m incognita.scripts.backfill_trip_cache
rsync -a data/trip_cache.db pi-cloud:/home/mnalavadi/incognita/data/
```

The backfill only recomputes days whose fingerprint is missing or changed, so re-running it is cheap.

## Storage

| Path | Purpose |
|------|---------|
| `../incognita_raw_data/YYYY/MM/DD/HH/` | Raw `.geojson.gz` files, one per UTC minute (inside the project directory on the Pi) |
| `../incognita_raw_data/fiido_rides/` | Fiido Ride uploads, one `.json.gz` per ride |
| `r2:incognita/raw/` | Hourly per-file mirror of the raw tree |
| `r2:incognita/raw_data/` | Frozen per-day archives of the raw tree from before the mirror (plain `.geojson`) |
| `data/geo_data.db` | SQLite database with all location data (tracked via Git LFS) |
| `data/trip_cache.db` | Segmented, simplified trip paths per UTC day (see [Trip cache](#trip-cache)) |

## Background Jobs

Data API server includes two background threads:

| Schedule | Task |
|----------|------|
| Continuous | Monitor heartbeat endpoint (watchdog) |
| Escalating | Push an alert with sound to Trace if no heartbeat (1m, 5m, 10m, 60m, then every further hour) |
| Every minute | Silently update that same notification with the current downtime (first day only; after that, just the hourly alerts) |
| Recovery | Reset backoff to 1m when the heartbeat returns (no message sent; Trace removes the notification itself) |
| Muting | Suppress alerts during quiet hours (23:00–06:59) or an active `/snooze` window |
| Hourly | Report raw-data file count, total DB size, process RSS and GC object count to spyglass (`metrics_scheduler`, via the `schedule` library) |

## Observability

Both Flask servers report metrics to [spyglass](https://github.com/momonala/spyglass) under project `incognita` (`SPYGLASS_HOST` / `SPYGLASS_DASHBOARD_URL` in `pyproject.toml [tool.config]`). Metrics degrade silently if no spyglass server is reachable.

| Metric | Where | What it tracks |
|--------|-------|----------------|
| `<func>.duration_ms`, `<func>.mem_delta_mb` | `incognita.observability.timed` | Wall time and RSS memory delta for expensive functions (`gps_df_to_deck_map`, `get_trip_points_for_date_range`, `get_trips_for_date_range`) |
| `update_db.success` / `update_db.error` (tagged `kind`) | `database.update_db` | GPS ingest-to-SQLite success rate, both live `/dump` writes and bulk `refresh-db` runs |
| `dump.files_received`, `dump.locations_count`, `dump.wrote_file`, `dump.duplicate_skipped` | `data_api.dump` | Count of GeoJSON files received from Overland and whether each was new or a duplicate |
| `ios_dump.batches_received`, `ios_dump.validation_error` | `data_api.ios_dump` | Count of HealthKit batches received and schema-validation failures |
| `_require_api_token.unauthorized` | `data_api._require_api_token` | Requests to `:5003` rejected for a missing or wrong `TRACE_API_TOKEN`; a steady count means someone is probing the public endpoint |
| `insert_health_batch.samples_received`, `.inserted`, `.skipped`, `.success` / `.error` | `health_database.insert_health_batch` | HealthKit sample ingest-to-SQLite success rate |
| `api.<endpoint>.latency_ms` | both apps' `before_request`/`after_request` hooks | Per-route request latency |
| `report_storage_metrics.raw_data_file_count`, `.db_size_mb` | `data_api.report_storage_metrics` | File count under `incognita_raw_data/` and combined size (MB) of `geo_data.db` + `health_data.db` (with WAL/SHM sidecars); reported hourly |
| `report_process_metrics.rss_mb`, `.gc_objects` | `data_api.report_process_metrics` | Process resident set (MB) and GC-tracked object count, reported hourly. Only meaningful read together: both climbing means real object retention, `rss_mb` climbing alone means allocator fragmentation |

Visit `/observability` on either server to open the spyglass dashboard.

## Development Commands

```bash
# Format code
uvx ruff format . && uvx ruff check --fix .

# Find days with step data from multiple hardware versions
uv run health
# or: python -m incognita.scripts.health_step_duplicates
```
