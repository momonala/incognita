"""Fill data/trip_cache.db for every raw day folder, using every CPU core."""

import logging
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from tqdm import tqdm

from incognita.database import RAW_DATA_ROOT
from incognita.database import connect
from incognita.gps_trips_renderer import TRIP_CACHE_DB
from incognita.gps_trips_renderer import compute_day_trips
from incognita.gps_trips_renderer import day_folder_key
from incognita.gps_trips_renderer import ensure_trip_cache_table
from incognita.gps_trips_renderer import read_cached_day_trips
from incognita.gps_trips_renderer import store_day_trips

COMMIT_EVERY_DAYS = 50


def _day_label(day_root: Path) -> str:
    year, month, day = day_root.relative_to(RAW_DATA_ROOT).parts
    return f"{year}-{month}-{day}"


def _compute(day_root: Path) -> tuple[str, str, list[list[list[float]]]]:
    label = _day_label(day_root)
    return label, day_folder_key(day_root), compute_day_trips(day_root, label)


def main() -> None:
    logging.basicConfig(level=logging.WARNING)
    day_roots = sorted(RAW_DATA_ROOT.glob("[0-9][0-9][0-9][0-9]/[0-9][0-9]/[0-9][0-9]"))

    with connect(TRIP_CACHE_DB) as conn:
        ensure_trip_cache_table(conn)
        stale = [
            root
            for root in day_roots
            if read_cached_day_trips(conn, _day_label(root), day_folder_key(root)) is None
        ]
        print(f"{len(day_roots)} day folders under {RAW_DATA_ROOT}, {len(stale)} to compute")

        started = time.perf_counter()
        with ProcessPoolExecutor() as executor:
            results = executor.map(_compute, stale, chunksize=4)
            for done, (label, folder_key, trips) in enumerate(tqdm(results, total=len(stale)), start=1):
                store_day_trips(conn, label, folder_key, trips)
                if done % COMMIT_EVERY_DAYS == 0:
                    conn.commit()
        conn.commit()

    print(f"Computed {len(stale)} days in {time.perf_counter() - started:.0f}s into {TRIP_CACHE_DB}")


if __name__ == "__main__":
    main()
