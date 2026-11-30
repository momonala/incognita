import hashlib
import json
import logging
import os
import sqlite3
import subprocess
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pydeck as pdk

from incognita.config import GPS_MAP_FILENAME
from incognita.data_models import GeoBoundingBox
from incognita.data_models import LiveLocationSnapshot
from incognita.data_models import MapBackend
from incognita.data_models import TripDisplayStats
from incognita.database import RAW_DATA_ROOT
from incognita.database import connect
from incognita.database import extract_properties_from_geojson
from incognita.database import find_geojson_files
from incognita.database import read_geojson_file
from incognita.env import GOOGLE_MAPS_API_KEY
from incognita.env import MAPBOX_API_KEY
from incognita.gps_geometry import add_speed_to_gdf
from incognita.observability import configure_logging
from incognita.observability import timed
from incognita.utils import BYTES_PER_MB
from incognita.utils import DEFAULT_MAP_BOX

logger = logging.getLogger(__name__)


GPS_POINT_COLUMNS = ["lon", "lat", "timestamp"]
TIMESTAMP_FMT = "%Y-%m-%dT%H:%M:%SZ"
METERS_PER_DEGREE = 111_000.0
MAX_WORKERS_CAP = 8
CPU_EXTRA_WORKERS = 4

# The Trace iOS app repeats these, and _segment_trips/_douglas_peucker, in Trace/Models/TodayTrail.swift.
MAX_GAP_SECONDS = 60.0
MAX_GAP_METERS = 100.0
MIN_POINTS_PER_TRIP = 10
SIMPLIFY_TOLERANCE_M = 5.0
LATEST_POINT_LOOKBACK_DAYS = 7

GPS_POINT_RADIUS_PX = 8
GPS_POINT_OPACITY = 180

TRIP_CACHE_DB = "data/trip_cache.db"
_TRIP_CACHE_TABLE = "day_trips"


@timed
def gps_df_to_deck_map(
    bbox: GeoBoundingBox,
    trips_df: pd.DataFrame,
    points_df: pd.DataFrame = pd.DataFrame(),
    filename: str = GPS_MAP_FILENAME,
    map_provider: str = MapBackend.AUTO.pydeck_provider,
) -> tuple[pdk.Deck, int, float]:
    """Build a PyDeck map HTML file from trip paths and optional scatter points."""
    layers = []
    if not points_df.empty:
        layers.append(
            pdk.Layer(
                "ScatterplotLayer",
                points_df,
                get_position=["lon", "lat"],
                get_radius=GPS_POINT_RADIUS_PX,
                get_fill_color=[255, 111, 0, GPS_POINT_OPACITY],
                pickable=True,
            )
        )

    if not trips_df.empty:
        layers.append(
            pdk.Layer(
                "TripsLayer",
                trips_df,
                get_path="geometry",
                get_color=[255, 111, 0, 200],
                width_min_pixels=3,
                rounded=True,
                pickable=True,
            )
        )

    view_state = pdk.ViewState(
        longitude=bbox.center.lon,
        latitude=bbox.center.lat,
        zoom=12,
        pitch=0,
        bearing=0,
    )

    deck = pdk.Deck(
        layers=layers,
        initial_view_state=view_state,
        api_keys={"mapbox": MAPBOX_API_KEY, "google_maps": GOOGLE_MAPS_API_KEY},
        map_provider=map_provider,
        map_style="satellite",
    )
    deck.to_html(filename=filename)
    size_bytes = os.path.getsize(filename)
    size_mb = size_bytes / BYTES_PER_MB
    points_count = len(points_df)
    if not trips_df.empty and "geometry" in trips_df.columns:
        points_count += sum(len(geom) for geom in trips_df["geometry"])
    logger.debug(
        "[gps_df_to_deck_map] points_shape=%s trips_shape=%s filename=%s provider=%s size_mb=%.2f",
        points_df.shape,
        trips_df.shape,
        filename,
        map_provider,
        size_mb,
    )
    return deck, points_count, size_mb


def _day_root(year: int, month: int, day: int) -> Path:
    return RAW_DATA_ROOT / f"{year:04d}" / f"{month:02d}" / f"{day:02d}"


def _load_one_geojson(path: Path) -> pd.DataFrame:
    """Read one GeoJSON file into a compact lon/lat/timestamp DataFrame, or empty on failure.

    Converting each file to columnar form here (rather than accumulating a shared list of
    dicts across the whole subtree) keeps only one file's worth of dicts alive at a time and
    drops every column the trip renderer doesn't need, capping peak memory on wide lookbacks.
    """
    raw = read_geojson_file(str(path))
    rows = extract_properties_from_geojson(raw) if raw else []
    if not rows:
        return pd.DataFrame(columns=GPS_POINT_COLUMNS)
    return pd.DataFrame(rows, columns=GPS_POINT_COLUMNS)


def _load_points_from_root(root: Path, scope_label: str) -> pd.DataFrame:
    """Load and sort raw GPS points from one directory subtree."""
    if not root.exists():
        logger.debug("No incognita_raw_data directory for %s (%s)", scope_label, root)
        return pd.DataFrame(columns=GPS_POINT_COLUMNS)

    paths = find_geojson_files(root)
    max_workers = min(MAX_WORKERS_CAP, (os.cpu_count() or 1) + CPU_EXTRA_WORKERS)
    frames: list[pd.DataFrame] = []
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        for frame in executor.map(_load_one_geojson, paths):
            if not frame.empty:
                frames.append(frame)

    if not frames:
        logger.debug("[_load_points_from_root] %s | %s | no points", scope_label, root)
        return pd.DataFrame(columns=GPS_POINT_COLUMNS)

    df = pd.concat(frames, ignore_index=True)
    del frames
    logger.debug(f"[_load_points_from_root] {scope_label} | {root} | {len(df)} points")
    df["timestamp"] = pd.to_datetime(df["timestamp"], format=TIMESTAMP_FMT, utc=True, errors="raise")
    df = df.sort_values("timestamp").reset_index(drop=True)
    return df


def _load_day_points(year: int, month: int, day: int) -> pd.DataFrame:
    """Load all raw GPS points for the given day from incognita_raw_data/."""
    return _load_points_from_root(_day_root(year, month, day), f"{year:04d}-{month:02d}-{day:02d}")


def _segment_trips(
    gdf: pd.DataFrame,
) -> list[pd.DataFrame]:
    """Split a points DataFrame into trip segments based on time/distance gaps."""
    if gdf.empty:
        return []

    gdf = add_speed_to_gdf(gdf)
    gdf["meters"] = gdf["meters"].fillna(0.0)

    time_gap = (gdf["time_diff"] > MAX_GAP_SECONDS).fillna(False)
    dist_gap = (gdf["meters"] > MAX_GAP_METERS).fillna(False)
    is_gap = time_gap | dist_gap

    split_indices = list(gdf.index[is_gap])
    segment_starts: list[int] = [0] + [gdf.index.get_loc(idx) for idx in split_indices] + [len(gdf)]

    trips: list[pd.DataFrame] = []
    for i in range(len(segment_starts) - 1):
        start_pos = segment_starts[i]
        end_pos = segment_starts[i + 1]
        trip_df = gdf.iloc[start_pos:end_pos]
        if len(trip_df) < MIN_POINTS_PER_TRIP:
            continue
        trips.append(trip_df)
    logger.debug(f"[_segment_trips] {len(gdf)} raw points into {len(trips)} trips")
    return trips


def _douglas_peucker(coords: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Douglas–Peucker simplification; returns (simplified_coords, keep_mask).

    keep_mask indexes into the original coords so callers can align timestamps.
    """
    if coords.shape[0] <= 2:
        keep = np.ones(coords.shape[0], dtype=bool)
        return coords.copy(), keep

    tol_deg = SIMPLIFY_TOLERANCE_M / METERS_PER_DEGREE
    keep = np.zeros(coords.shape[0], dtype=bool)
    keep[0] = True
    keep[-1] = True
    stack: list[tuple[int, int]] = [(0, coords.shape[0] - 1)]

    while stack:
        start_idx, end_idx = stack.pop()
        if end_idx - start_idx <= 1:
            continue
        start = coords[start_idx]
        end = coords[end_idx]
        segment = end - start
        seg_len = np.hypot(segment[0], segment[1])
        if seg_len == 0.0:
            continue
        idx_range = np.arange(start_idx + 1, end_idx)
        pts = coords[idx_range]
        v = pts - start
        cross = np.abs(segment[0] * v[:, 1] - segment[1] * v[:, 0])
        dist = cross / seg_len
        max_idx_rel = int(np.argmax(dist))
        if float(dist[max_idx_rel]) > tol_deg:
            idx_keep = idx_range[max_idx_rel]
            keep[idx_keep] = True
            stack.append((start_idx, idx_keep))
            stack.append((idx_keep, end_idx))

    return coords[keep], keep


def _trip_df_to_points_with_ts(trip_df: pd.DataFrame) -> list[list[float]]:
    """Convert one segment to simplified path as list of [lon, lat, ts] (ts = unix seconds)."""
    coords = trip_df[["lon", "lat"]].to_numpy(dtype="float64")
    ts = trip_df["timestamp"].map(lambda t: t.timestamp()).to_numpy(dtype="float64")
    simplified, keep = _douglas_peucker(coords)
    if simplified.shape[0] < 2:
        simplified = coords[[0, -1]]
        ts_kept = ts[[0, -1]]
    else:
        ts_kept = ts[keep]
    return [
        [float(simplified[i, 0]), float(simplified[i, 1]), float(ts_kept[i])] for i in range(len(ts_kept))
    ]


def _gdf_to_simplified_trip_paths(
    gdf: pd.DataFrame,
    source_label: str,
) -> list[list[list[float]]]:
    """Segment a GPS dataframe and simplify each trip path."""
    if gdf.empty:
        return []

    segments = _segment_trips(
        gdf,
    )
    if not segments:
        logger.debug("No trips found for %s after segmentation", source_label)
        return []

    trips: list[list[list[float]]] = []
    total_points_before = 0
    total_points_after = 0
    for trip_df in segments:
        total_points_before += len(trip_df)
        path = _trip_df_to_points_with_ts(trip_df)
        total_points_after += len(path)
        trips.append(path)

    reduction_pct = 0.0
    if total_points_before > 0:
        reduction_pct = 100.0 * (1.0 - total_points_after / total_points_before)
    logger.debug(
        f"[{source_label}] {len(trips)} trips | points {total_points_before} -> {total_points_after} | "
        f"{reduction_pct:.1f}% reduction | tolerance={SIMPLIFY_TOLERANCE_M:.1f}m"
    )
    return trips


def _truncate_trip_points_to_date_range(
    trips_with_ts: list[list[list[float]]],
    start: datetime,
    end: datetime,
) -> list[list[list[float]]]:
    """Filter trip points to [start, end] and keep [lon, lat, ts] vertices."""
    start_ts = start.timestamp()
    end_ts = end.timestamp()
    out: list[list[list[float]]] = []
    for path in trips_with_ts:
        in_range = [[lon, lat, ts] for lon, lat, ts in path if start_ts <= ts <= end_ts]
        if len(in_range) >= 2:
            out.append(in_range)
    return out


def day_folder_key(day_root: Path) -> str:
    """Fingerprint of a day folder's contents.

    Relies on `/dump` never rewriting an existing raw file under the same name: a file rewritten in
    place leaves its day stale. The key is identical on any machine holding the same files.
    """
    names = "\n".join(
        sorted(
            f"{hour.name}/{name}"
            for hour in os.scandir(day_root)
            if hour.is_dir()
            for name in os.listdir(hour.path)
            if name.endswith(".geojson.gz")
        )
    )
    return hashlib.sha256(names.encode("utf-8")).hexdigest()


def compute_day_trips(day_root: Path, day_label: str) -> list[list[list[float]]]:
    """Segment and simplify one UTC day folder. Each point is [lon, lat, ts] (ts = unix sec)."""
    return _gdf_to_simplified_trip_paths(_load_points_from_root(day_root, day_label), source_label=day_label)


def ensure_trip_cache_table(conn: sqlite3.Connection) -> None:
    conn.execute(f"""
        CREATE TABLE IF NOT EXISTS {_TRIP_CACHE_TABLE} (
            day TEXT PRIMARY KEY,
            folder_key TEXT NOT NULL,
            trips TEXT NOT NULL
        )
    """)


def read_cached_day_trips(
    conn: sqlite3.Connection, day_label: str, folder_key: str
) -> list[list[list[float]]] | None:
    row = conn.execute(
        f"SELECT trips FROM {_TRIP_CACHE_TABLE} WHERE day = ? AND folder_key = ?",
        (day_label, folder_key),
    ).fetchone()
    return None if row is None else json.loads(row[0])


def store_day_trips(
    conn: sqlite3.Connection, day_label: str, folder_key: str, trips: list[list[list[float]]]
) -> None:
    conn.execute(
        f"INSERT OR REPLACE INTO {_TRIP_CACHE_TABLE} (day, folder_key, trips) VALUES (?, ?, ?)",
        (day_label, folder_key, json.dumps(trips, separators=(",", ":"))),
    )


def _load_or_compute_day_trips(conn: sqlite3.Connection, day: date) -> list[list[list[float]]]:
    day_root = _day_root(day.year, day.month, day.day)
    if not day_root.exists():
        return []
    day_label = day.isoformat()
    folder_key = day_folder_key(day_root)
    cached = read_cached_day_trips(conn, day_label, folder_key)
    if cached is not None:
        return cached
    trips = compute_day_trips(day_root, day_label)
    store_day_trips(conn, day_label, folder_key, trips)
    conn.commit()
    return trips


def _utc_days(start: datetime, end: datetime) -> list[date]:
    """Every UTC calendar day touched by [start, end]; raw data folders are partitioned by UTC day."""
    first = start.astimezone(UTC).date()
    last = end.astimezone(UTC).date()
    return [first + timedelta(days=offset) for offset in range((last - first).days + 1)]


@timed
def get_trip_points_for_date_range(
    start: datetime,
    end: datetime,
) -> list[list[list[float]]] | None:
    """Return simplified trip paths with timestamps for the requested date range.

    Trips are cut at UTC midnight, since each UTC day is segmented and cached on its own.
    """
    if start > end:
        raise ValueError("start must be <= end")

    trips: list[list[list[float]]] = []
    with connect(TRIP_CACHE_DB) as conn:
        ensure_trip_cache_table(conn)
        for day in _utc_days(start, end):
            trips.extend(_load_or_compute_day_trips(conn, day))

    if not trips:
        logger.debug("No trips to render between %s and %s", start.isoformat(), end.isoformat())
        return None

    trips_in_range = _truncate_trip_points_to_date_range(trips, start, end)
    if not trips_in_range:
        logger.debug(
            "No trip points in range %s -> %s after truncation",
            start.date().isoformat(),
            end.date().isoformat(),
        )
        return None

    return trips_in_range


@timed
def get_trips_for_date_range(
    start: datetime,
    end: datetime,
) -> tuple[list[list[list[float]]] | None, TripDisplayStats]:
    """Load and prepare trip paths for the date range. Does not write any file.

    Returns (paths_for_map, stats) when there are trips; (None, empty stats) otherwise.
    paths_for_map is a list of paths, each path a list of [lon, lat] points.
    """
    trip_points = get_trip_points_for_date_range(
        start=start,
        end=end,
    )
    if trip_points is None:
        return None, TripDisplayStats(track_points=0, trips_count=0)

    paths_for_map = [[[lon, lat] for lon, lat, _ in path] for path in trip_points]
    track_points = sum(len(p) for p in paths_for_map)
    stats = TripDisplayStats(track_points=track_points, trips_count=len(paths_for_map))
    return paths_for_map, stats


def get_latest_location_snapshot() -> LiveLocationSnapshot | None:
    """Return the most recent GPS fix and that day's simplified trip paths, or None.

    Walks backwards up to LATEST_POINT_LOOKBACK_DAYS from today. Returns the last
    recorded point of the first non-empty day found, together with all trip paths
    for that same day (so the day is loaded exactly once).


    Returns:
        LiveLocationSnapshot with lat, lon, UTC timestamp, and day paths; or None.
    """
    now = datetime.now(UTC)
    for days_back in range(LATEST_POINT_LOOKBACK_DAYS):
        date = now - timedelta(days=days_back)
        day_root = _day_root(date.year, date.month, date.day)
        if not day_root.exists():
            continue
        df = _load_day_points(date.year, date.month, date.day)
        if df.empty:
            continue

        latest = df.iloc[-1]
        logger.debug(
            "[get_latest_location_snapshot] found point at %04d-%02d-%02d | %s",
            date.year,
            date.month,
            date.day,
            latest["timestamp"],
        )
        trip_paths_with_ts = _gdf_to_simplified_trip_paths(
            df,
            source_label=f"live {date.year}-{date.month:02d}-{date.day:02d}",
        )
        return LiveLocationSnapshot(
            lat=float(latest["lat"]),
            lon=float(latest["lon"]),
            timestamp=latest["timestamp"].to_pydatetime(),
            day_paths=trip_paths_with_ts,
        )

    logger.warning(
        "[get_latest_location_snapshot] no GPS data in the last %d days", LATEST_POINT_LOOKBACK_DAYS
    )
    return None


def render_trips_to_file(
    paths_for_map: list[list[list[float]]],
    gps_map_filename: Path,
    bbox: GeoBoundingBox,
    map_provider: str = MapBackend.AUTO.pydeck_provider,
) -> None:
    """Write trip paths to an HTML map file. No return value."""
    trips_df = pd.DataFrame({"geometry": paths_for_map})
    gps_df_to_deck_map(
        bbox,
        trips_df,
        points_df=pd.DataFrame(),
        filename=str(gps_map_filename),
        map_provider=map_provider,
    )


if __name__ == "__main__":
    configure_logging()
    start_date = datetime(2021, 10, 1)
    end_date = datetime.today()
    filename = (
        f"douglas_peucker-{start_date.year}{start_date.month:02d}-{end_date.year}{end_date.month:02d}.html"
    )
    gps_map_filename = Path("tmp", filename)
    paths, stats = get_trips_for_date_range(start_date, end_date)
    if paths is not None:
        render_trips_to_file(paths, gps_map_filename, DEFAULT_MAP_BOX)
        subprocess.run(["open", str(gps_map_filename)], check=True)
