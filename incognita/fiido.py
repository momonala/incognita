import gzip
import json
import sqlite3
from pathlib import Path

RIDES_DIR_NAME = "fiido_rides"

_SCHEMA = """
    CREATE TABLE IF NOT EXISTS fiido_rides (
        id TEXT PRIMARY KEY,
        start_time TEXT NOT NULL,
        end_time TEXT NOT NULL,
        start_odometer_km REAL,
        end_odometer_km REAL,
        start_battery_pct INTEGER,
        end_battery_pct INTEGER,
        max_speed_kmh REAL,
        temperature_c REAL,
        app_version TEXT
    );
    CREATE TABLE IF NOT EXISTS fiido_gps (
        ride_id TEXT NOT NULL REFERENCES fiido_rides (id),
        time TEXT NOT NULL,
        lat REAL NOT NULL,
        lon REAL NOT NULL,
        altitude REAL,
        speed REAL,
        course REAL,
        horizontal_accuracy REAL
    );
    CREATE INDEX IF NOT EXISTS idx_fiido_gps_ride_time ON fiido_gps (ride_id, time);
    CREATE INDEX IF NOT EXISTS idx_fiido_gps_time ON fiido_gps (time);
"""


def is_ride_upload(payload: dict) -> bool:
    return "fiido_ride" in payload


def ride_file(root: Path, payload: dict) -> Path:
    """Where a ride upload is kept whole: one `.json.gz` per ride ID, outside the per-minute GeoJSON tree."""
    return root / RIDES_DIR_NAME / f"{payload['fiido_ride']['ride']['id']}.json.gz"


def find_ride_files(root: Path) -> list[Path]:
    return sorted((root / RIDES_DIR_NAME).glob("*.json.gz"))


def read_ride_file(path: Path) -> dict:
    return json.loads(gzip.decompress(path.read_bytes()))


def create_tables(conn: sqlite3.Connection) -> None:
    conn.executescript(_SCHEMA)


def store_ride(conn: sqlite3.Connection, payload: dict) -> None:
    """Replace the ride's summary and GPS fixes in `fiido_rides` and `fiido_gps`."""
    upload = payload["fiido_ride"]
    ride = upload["ride"]
    create_tables(conn)
    conn.execute("DELETE FROM fiido_gps WHERE ride_id = ?", (ride["id"],))
    conn.execute(
        """
        INSERT OR REPLACE INTO fiido_rides
            (id, start_time, end_time, start_odometer_km, end_odometer_km, start_battery_pct, end_battery_pct,
             max_speed_kmh, temperature_c, app_version)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            ride["id"],
            ride["start"],
            ride["end"],
            ride["start_odometer_km"],
            ride["end_odometer_km"],
            ride["start_battery"],
            ride["end_battery"],
            ride["max_speed_kmh"],
            ride.get("temperature_c"),
            upload["app_version"],
        ),
    )
    conn.executemany(
        "INSERT INTO fiido_gps (ride_id, time, lat, lon, altitude, speed, course, horizontal_accuracy) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                ride["id"],
                feature["properties"]["fiido_time"],
                feature["geometry"]["coordinates"][1],
                feature["geometry"]["coordinates"][0],
                feature["properties"].get("altitude"),
                feature["properties"].get("speed"),
                feature["properties"].get("course"),
                feature["properties"].get("horizontal_accuracy"),
            )
            for feature in payload["locations"]
        ],
    )
    conn.commit()
