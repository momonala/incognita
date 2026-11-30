import os
from datetime import UTC
from datetime import datetime
from pathlib import Path

import pytest

from incognita.data_models import TripDisplayStats
from incognita.gps_trips_renderer import day_folder_key
from incognita.gps_trips_renderer import get_trip_points_for_date_range
from incognita.gps_trips_renderer import get_trips_for_date_range


@pytest.fixture
def raw_root(monkeypatch, tmp_path: Path) -> Path:
    root = tmp_path / "raw"
    monkeypatch.setattr("incognita.gps_trips_renderer.RAW_DATA_ROOT", root)
    monkeypatch.setattr("incognita.gps_trips_renderer.TRIP_CACHE_DB", str(tmp_path / "trip_cache.db"))
    return root


def _add_raw_file(raw_root: Path, relative: str) -> None:
    path = raw_root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"")


@pytest.fixture
def computed_days(monkeypatch) -> list[str]:
    calls: list[str] = []

    def fake_compute_day_trips(day_root: Path, day_label: str) -> list[list[list[float]]]:
        calls.append(day_label)
        midday = datetime.fromisoformat(f"{day_label}T12:00:00+00:00").timestamp()
        return [[[1.0, 2.0, midday], [3.0, 4.0, midday + 60]]]

    monkeypatch.setattr("incognita.gps_trips_renderer.compute_day_trips", fake_compute_day_trips)
    return calls


def test_day_folder_key_tracks_file_names_not_modification_times(tmp_path: Path):
    """A synced copy keeps its cache rows valid; a new file invalidates them."""
    first = tmp_path / "12" / "20240209-120000-aaaaaaa.geojson.gz"
    first.parent.mkdir(parents=True)
    first.write_bytes(b"")
    original_key = day_folder_key(tmp_path)

    os.utime(first, (0, 0))
    assert day_folder_key(tmp_path) == original_key

    (tmp_path / "12" / "20240209-120100-bbbbbbb.geojson.gz").write_bytes(b"")
    assert day_folder_key(tmp_path) != original_key


def test_days_are_computed_once_until_their_folder_changes(raw_root: Path, computed_days: list[str]):
    """Serve unchanged days from the cache and recompute only the day that received a new file."""
    _add_raw_file(raw_root, "2024/02/09/12/20240209-120000-aaaaaaa.geojson.gz")
    _add_raw_file(raw_root, "2024/02/10/12/20240210-120000-bbbbbbb.geojson.gz")
    start = datetime(2024, 2, 9, tzinfo=UTC)
    end = datetime(2024, 2, 11, tzinfo=UTC)

    first = get_trip_points_for_date_range(start, end)
    second = get_trip_points_for_date_range(start, end)
    _add_raw_file(raw_root, "2024/02/10/13/20240210-130000-ccccccc.geojson.gz")
    get_trip_points_for_date_range(start, end)

    assert first == second
    assert len(first) == 2
    assert computed_days == ["2024-02-09", "2024-02-10", "2024-02-10"]


def test_get_trip_points_for_date_range_filters_to_requested_window(raw_root: Path, computed_days: list[str]):
    """Return only simplified vertices that fall within the requested time window."""
    _add_raw_file(raw_root, "2024/01/10/12/20240110-120000-aaaaaaa.geojson.gz")
    midday = datetime(2024, 1, 10, 12, tzinfo=UTC)

    assert get_trip_points_for_date_range(midday, datetime(2024, 1, 10, 13, tzinfo=UTC)) == [
        [[1.0, 2.0, midday.timestamp()], [3.0, 4.0, midday.timestamp() + 60]]
    ]
    assert get_trip_points_for_date_range(midday, datetime(2024, 1, 10, 12, 0, 30, tzinfo=UTC)) is None


def test_get_trips_for_date_range_strips_timestamps(monkeypatch):
    """Return map paths without timestamps while preserving trip stats."""
    monkeypatch.setattr(
        "incognita.gps_trips_renderer.get_trip_points_for_date_range",
        lambda *_, **__: [[[1.0, 2.0, 100.0], [3.0, 4.0, 200.0]]],
    )

    paths, stats = get_trips_for_date_range(
        datetime(2024, 1, 10, tzinfo=UTC),
        datetime(2024, 1, 11, tzinfo=UTC),
    )

    assert paths == [[[1.0, 2.0], [3.0, 4.0]]]
    assert stats == TripDisplayStats(track_points=2, trips_count=1)


def test_get_trips_for_date_range_returns_empty_stats_when_no_points(monkeypatch):
    """Return empty stats when no simplified trip points are available."""
    monkeypatch.setattr("incognita.gps_trips_renderer.get_trip_points_for_date_range", lambda *_, **__: None)

    paths, stats = get_trips_for_date_range(
        datetime(2024, 1, 10, tzinfo=UTC),
        datetime(2024, 1, 11, tzinfo=UTC),
    )

    assert paths is None
    assert stats == TripDisplayStats(track_points=0, trips_count=0)
