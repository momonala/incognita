"""Add `temperature_c` to Fiido Ride uploads sent before the app looked it up, then rebuild the Fiido tables.

Looks temperatures up the way the app does (`TemperatureHistory` in FiidoRide's FiidoKit): Open-Meteo's historical
forecast at the ride's first GPS fix rounded to 1 decimal, between the hours either side of the start. A ride
Open-Meteo has no temperature for is left as it is.
"""

import logging
from collections import defaultdict
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from pathlib import Path
from typing import Annotated

import requests
import typer

from incognita import fiido
from incognita.database import DB_FILE
from incognita.database import RAW_DATA_ROOT
from incognita.database import connect
from incognita.database import pack_geojson
from incognita.database import write_geojson_file

logger = logging.getLogger(__name__)

REQUEST_TIMEOUT_SECONDS = 30

Place = tuple[float, float]
Hours = list[tuple[float, float]]
"""`(unix time, °C)`, oldest first."""


def start_place(payload: dict) -> Place:
    """Every upload has GPS: the app doesn't upload a ride without it."""
    first_fix = min(payload["locations"], key=lambda f: f["properties"]["fiido_time"])
    lon, lat = first_fix["geometry"]["coordinates"]
    return round(lat, 1), round(lon, 1)


def start_time(payload: dict) -> datetime:
    return datetime.fromisoformat(payload["fiido_ride"]["ride"]["start"])


def fetch_hours(place: Place, first: datetime, last: datetime) -> Hours:
    response = requests.get(
        "https://historical-forecast-api.open-meteo.com/v1/forecast",
        params={
            "latitude": f"{place[0]:.1f}",
            "longitude": f"{place[1]:.1f}",
            "hourly": "temperature_2m",
            "start_date": first.astimezone(UTC).date().isoformat(),
            "end_date": last.astimezone(UTC).date().isoformat(),
            "timezone": "GMT",
            "timeformat": "unixtime",
        },
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    response.raise_for_status()
    hourly = response.json()["hourly"]
    return [
        (time, celsius)
        for time, celsius in zip(hourly["time"], hourly["temperature_2m"], strict=True)
        if celsius is not None
    ]


def celsius_at(hours: Hours, moment: datetime) -> float | None:
    """Straight between the hours either side; None outside the hours there are."""
    at = moment.timestamp()
    for (before, before_c), (after, after_c) in zip(hours, hours[1:], strict=False):
        if before <= at <= after:
            return before_c + (after_c - before_c) * (at - before) / (after - before)
    if hours and hours[-1][0] == at:
        return hours[-1][1]
    return None


def migrate(
    root: Path, db_file: str, fetch: Callable[[Place, datetime, datetime], Hours], dry_run: bool
) -> int:
    """Rewrite every ride file without `temperature_c` that Open-Meteo has one for, then drop and refill the Fiido
    tables from all ride files.

    Returns how many files got a temperature.
    """
    old = defaultdict(list)
    for path in fiido.find_ride_files(root):
        payload = fiido.read_ride_file(path)
        if "temperature_c" not in payload["fiido_ride"]["ride"]:
            old[start_place(payload)].append((path, payload))

    updated = 0
    for place, rides in old.items():
        starts = [start_time(payload) for _, payload in rides]
        hours = fetch(place, min(starts), max(starts))
        for (path, payload), start in zip(rides, starts, strict=True):
            temperature = celsius_at(hours, start)
            logger.info("%s: %s °C", path.name, temperature)
            if temperature is None:
                continue
            payload["fiido_ride"]["ride"]["temperature_c"] = temperature
            updated += 1
            if not dry_run:
                write_geojson_file(path, pack_geojson(payload))

    if not dry_run:
        with connect(db_file) as conn:
            conn.executescript("DROP TABLE IF EXISTS fiido_gps; DROP TABLE IF EXISTS fiido_rides;")
            for path in fiido.find_ride_files(root):
                fiido.store_ride(conn, fiido.read_ride_file(path))
    return updated


def main(
    root: Annotated[Path, typer.Option(help="Raw data directory holding fiido_rides/.")] = RAW_DATA_ROOT,
    dry_run: Annotated[bool, typer.Option(help="Look temperatures up but change no file or table.")] = False,
) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s:%(message)s")
    count = migrate(root, str(DB_FILE), fetch_hours, dry_run)
    print(f"{'Would add' if dry_run else 'Added'} a temperature to {count} ride file(s)")


if __name__ == "__main__":
    typer.run(main)
