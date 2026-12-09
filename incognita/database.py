import gzip
import hashlib
import json
import logging
import os
import platform
import sqlite3
import uuid
import zlib
from datetime import UTC
from datetime import datetime
from pathlib import Path

import pandas as pd

from incognita.observability import metrics

logger = logging.getLogger(__name__)

DB_FILE = "data/geo_data.db"
DB_NAME = "overland"

MIN_HORIZONTAL_ACCURACY = 200.0

if platform.system() == "Darwin":
    RAW_DATA_ROOT = Path(__file__).resolve().parent.parent.parent / "incognita_raw_data"
else:
    RAW_DATA_ROOT = Path(__file__).resolve().parent.parent / "incognita_raw_data"


def connect(db_filename: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_filename)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


def update_db(
    geojson_filename: str,
    db_filename: str = DB_FILE,
    conn: sqlite3.Connection | None = None,
) -> None:
    """Update database with contents of parsed GeoJSON file.

    geojson_filename is appended to the table; conn is used if provided, else a new connection to db_filename.
    """
    raw_geojson = read_geojson_file(geojson_filename)
    if not raw_geojson:
        logger.warning("Failed parsing file %s", geojson_filename)
        metrics.increment("error", tags={"kind": "parse_failure"})
        return
    parsed = extract_properties_from_geojson(raw_geojson)
    df = pd.DataFrame(parsed)
    if df.empty:
        logger.debug("No data to update db with %s", geojson_filename)
        metrics.increment("error", tags={"kind": "empty"})
        return

    try:
        if conn is not None:
            # Use provided connection
            df.to_sql(DB_NAME, conn, if_exists="append", index=False)
        else:
            # Create new connection
            with connect(db_filename) as conn:
                df.to_sql(DB_NAME, conn, if_exists="append", index=False)
    except Exception:
        metrics.increment("error", tags={"kind": "sqlite_error"})
        raise
    metrics.increment("success")

    # Timestamps are always UTC "%Y-%m-%dT%H:%M:%SZ", so the date is a plain prefix slice.
    affected_dates = sorted({ts[:10] for ts in df["timestamp"]})
    from incognita.motion_stats import invalidate_motion_stats_cache

    invalidate_motion_stats_cache(affected_dates, db_filename)
    logger.debug(
        "Updated db_filename=%s with geojson_filename=%s shape=%s", db_filename, geojson_filename, df.shape
    )


def create_timestamp_index() -> None:
    """Create timestamp index on the location table for faster range queries."""
    with connect(DB_FILE) as conn:
        conn.execute(f"CREATE INDEX idx_timestamp ON {DB_NAME} (timestamp);")
        conn.commit()
    logger.info("Added index idx_timestamp")


def find_geojson_files(root: Path) -> list[Path]:
    """Return every raw gzipped GeoJSON file under root, sorted by path."""
    return sorted(root.rglob("*.geojson.gz"))


def _content_hash(features: list[dict]) -> str:
    first_ts = features[0]["properties"]["timestamp"]
    last_ts = features[-1]["properties"]["timestamp"]
    return hashlib.md5(f"{first_ts}|{last_ts}|{len(features)}".encode()).hexdigest()[:7]


def split_into_minute_files(payload: dict) -> list[tuple[Path, dict]]:
    """Split an upload into one payload per UTC minute of its points' own timestamps.

    Returns (path relative to the raw data root, payload) pairs. Each payload keeps the upload's
    other top-level keys.
    """
    by_minute: dict[datetime, list[dict]] = {}
    for feature in payload["locations"]:
        ts = datetime.fromisoformat(feature["properties"]["timestamp"]).astimezone(UTC)
        by_minute.setdefault(ts.replace(second=0, microsecond=0), []).append(feature)
    return [
        (
            Path(f"{minute:%Y/%m/%d/%H}") / f"{minute:%Y%m%d-%H%M}00-{_content_hash(features)}.geojson.gz",
            {**payload, "locations": features},
        )
        for minute, features in sorted(by_minute.items())
    ]


def pack_geojson(payload: dict) -> bytes:
    """Serialize a GeoJSON payload as compact, gzipped JSON."""
    compact = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return gzip.compress(compact, mtime=0)


def write_geojson_file(path: Path, packed: bytes) -> None:
    """Write packed GeoJSON so path holds either nothing or the whole file, even after a power cut.

    The data is on disk before the rename and the rename is on disk before this returns.
    """
    temp = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        with open(temp, "wb") as f:
            f.write(packed)
            f.flush()
            os.fsync(f.fileno())
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def read_geojson_file(filename: str) -> list[dict] | None:
    """Return parsed GeoJSON location entries with source filename added, or None on parse error."""
    with gzip.open(filename, "rt", encoding="utf-8") as f:
        try:
            data = json.load(f)
            raw_geojson = data["locations"]
            return [{**d, "geojson_file": filename} for d in raw_geojson]
        except (KeyError, json.JSONDecodeError, gzip.BadGzipFile, EOFError, zlib.error) as e:
            logger.error("Failed parsing %s: %s", filename, e)
            return None


def filter_by_accuracy(geo_data: list[dict], min_horizontal_accuracy: float) -> list[dict]:
    """Filter out GPS points with horizontal accuracy worse than specified threshold."""
    return [
        point
        for point in geo_data
        if point["properties"].get("horizontal_accuracy", float("inf")) <= min_horizontal_accuracy
    ]


def extract_properties_from_geojson(
    geo_data: list[dict], min_horizontal_accuracy: float = MIN_HORIZONTAL_ACCURACY
) -> list[dict]:
    """Parse out the relevant content from a raw geojson file."""
    geo_data = filter_by_accuracy(geo_data, min_horizontal_accuracy)

    geo_data_parsed = []
    for d in geo_data:
        try:
            motion = d["properties"].get("motion", [])
            motion = motion[0] if motion else None
            geo_data_parsed.append(
                {
                    "lon": d["geometry"]["coordinates"][0],
                    "lat": d["geometry"]["coordinates"][1],
                    "timestamp": d["properties"]["timestamp"],
                    "speed": d["properties"].get("speed"),
                    "altitude": d["properties"].get("altitude"),
                    "horizontal_accuracy": d["properties"].get("horizontal_accuracy"),
                    "motion": motion,
                    "geojson_file": d["geojson_file"],
                }
            )
        except KeyError:
            logger.exception(f"ERROR skipping row {d}")
            continue

    return geo_data_parsed


def get_gdf_for_map(
    date_min: str,
    date_max: str,
    min_accuracy: float = 100.0,
    db_filename: str = DB_FILE,
) -> pd.DataFrame:
    """Return GPS points for the DB-backed /coordinates API.

    Only moving points (speed > 0) with horizontal_accuracy <= min_accuracy
    in the given timestamp range.

    Returns:
        DataFrame with columns lon, lat, timestamp, accuracy, speed.
    """
    with connect(db_filename) as conn:
        query = f"""
            SELECT lon, lat, timestamp, horizontal_accuracy AS accuracy, speed
            FROM {DB_NAME}
            WHERE timestamp >= ? AND timestamp <= ?
            AND speed > 0
            AND horizontal_accuracy <= ?
            ORDER BY timestamp ASC
        """
        df = pd.read_sql(query, conn, params=[date_min, date_max, min_accuracy])
    return df.reset_index(drop=True)
