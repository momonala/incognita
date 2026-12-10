import sqlite3
from datetime import UTC
from datetime import datetime

from incognita import fiido
from incognita.database import pack_geojson
from incognita.database import write_geojson_file
from incognita.scripts.backfill_fiido_temperature import celsius_at
from incognita.scripts.backfill_fiido_temperature import migrate

HOURS = [(1_765_324_800, 2.0), (1_765_328_400, 4.0)]


def _ride(ride_id: str, start: str, coordinates: list[float], temperature_c: float | None = None) -> dict:
    ride = {
        "id": ride_id,
        "start": start,
        "end": start,
        "start_odometer_km": 1.0,
        "end_odometer_km": 2.0,
        "start_battery": 90,
        "end_battery": 80,
        "max_speed_kmh": 25.0,
    }
    if temperature_c is not None:
        ride["temperature_c"] = temperature_c
    return {
        "locations": [{"geometry": {"coordinates": coordinates}, "properties": {"fiido_time": start}}],
        "fiido_ride": {"schema": 1, "app_version": "0.6.0", "ride": ride, "frames": []},
    }


def _write(root, payload):
    path = root / fiido.RIDES_DIR_NAME / f"{payload['fiido_ride']['ride']['id']}.json.gz"
    path.parent.mkdir(parents=True, exist_ok=True)
    write_geojson_file(path, pack_geojson(payload))
    return path


def test_temperature_between_hours_is_interpolated_and_none_outside():
    assert celsius_at(HOURS, datetime.fromtimestamp(1_765_324_800 + 900, UTC)) == 2.5
    assert celsius_at(HOURS, datetime.fromtimestamp(1_765_328_400, UTC)) == 4.0
    assert celsius_at(HOURS, datetime.fromtimestamp(1_765_330_000, UTC)) is None


def test_rides_without_a_temperature_get_one_and_the_tables_are_rebuilt(tmp_path):
    near = _write(tmp_path, _ride("A", "2025-12-10T00:15:00.000Z", [13.391, 52.534]))
    _write(tmp_path, _ride("B", "2025-12-10T00:30:00.000Z", [13.42, 52.48]))
    unknown = _write(tmp_path, _ride("C", "2025-12-10T02:00:00.000Z", [13.4, 52.5]))
    already = _write(tmp_path, _ride("D", "2025-12-10T00:45:00.000Z", [13.4, 52.5], temperature_c=9.0))
    db_file = str(tmp_path / "geo.db")
    asked = []

    def fetch(place, first, last):
        asked.append(place)
        return HOURS

    count = migrate(tmp_path, db_file, fetch, dry_run=False)

    assert count == 2
    assert asked == [(52.5, 13.4)], "rides rounding to the same place share one request"
    assert fiido.read_ride_file(near)["fiido_ride"]["ride"]["temperature_c"] == 2.5
    assert "temperature_c" not in fiido.read_ride_file(unknown)["fiido_ride"]["ride"]
    assert fiido.read_ride_file(already)["fiido_ride"]["ride"]["temperature_c"] == 9.0
    with sqlite3.connect(db_file) as conn:
        rows = conn.execute("SELECT id, temperature_c FROM fiido_rides ORDER BY id").fetchall()
    assert rows == [("A", 2.5), ("B", 3.0), ("C", None), ("D", 9.0)]


def test_dry_run_changes_nothing(tmp_path):
    path = _write(tmp_path, _ride("A", "2025-12-10T00:15:00.000Z", [13.4, 52.5]))
    before = path.read_bytes()

    count = migrate(tmp_path, str(tmp_path / "geo.db"), lambda *_: HOURS, dry_run=True)

    assert count == 1
    assert path.read_bytes() == before
    assert not (tmp_path / "geo.db").exists()
