"""Characterization tests for the heartbeat watchdog state machine and its endpoints."""

from datetime import datetime
from datetime import timedelta

import httpx
import pytest

from incognita import apns
from incognita import data_api
from incognita.data_api import Down
from incognita.data_api import PushNotifier
from incognita.data_api import Snoozed
from incognita.data_api import Up
from incognita.data_api import Watchdog
from incognita.data_api import app

NOON = datetime(2025, 1, 1, 12, 0, 0)


class FakeClock:
    def __init__(self, now: datetime):
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def at(self, seconds: float) -> None:
        self.now = NOON + timedelta(seconds=seconds)


class FakeNotifier:
    def __init__(self):
        self.sent: list[tuple[str, str]] = []
        self.silent_updates: list[str] = []

    def send(self, title: str, body: str, *, silent: bool) -> None:
        if silent:
            self.silent_updates.append(body)
        else:
            self.sent.append((title, body))


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(NOON)


@pytest.fixture
def notifier() -> FakeNotifier:
    return FakeNotifier()


@pytest.fixture
def watchdog(clock, notifier) -> Watchdog:
    return Watchdog(notifier, clock=clock)


def tick_at(watchdog: Watchdog, clock: FakeClock, seconds: float) -> None:
    clock.at(seconds)
    watchdog.on_tick()


THRESHOLDS = (60, 300, 600, 3600, 7200, 10800)


def drive_to_level(watchdog: Watchdog, clock: FakeClock, level: int) -> None:
    for threshold in THRESHOLDS[:level]:
        tick_at(watchdog, clock, threshold)


def test_first_alert_fires_at_exactly_60_seconds_with_exact_text(watchdog, clock, notifier):
    tick_at(watchdog, clock, 59)
    assert notifier.sent == []
    assert watchdog.state == Up()

    tick_at(watchdog, clock, 60)
    assert notifier.sent == [("🪦 Heartbeat lost 🪦", "1m ago · 1 Jan 12:00")]
    assert watchdog.state == Down(1)


@pytest.mark.parametrize("level,threshold", list(enumerate(THRESHOLDS))[1:])
def test_each_escalation_fires_at_its_exact_threshold(watchdog, clock, notifier, level, threshold):
    drive_to_level(watchdog, clock, level)
    sent_before = len(notifier.sent)
    assert watchdog.state == Down(level)

    tick_at(watchdog, clock, threshold - 1)
    assert len(notifier.sent) == sent_before
    assert watchdog.state == Down(level)

    tick_at(watchdog, clock, threshold)
    assert len(notifier.sent) == sent_before + 1
    assert watchdog.state == Down(level + 1)


def test_downtime_is_updated_silently_once_a_minute_between_alerts(watchdog, clock, notifier):
    for seconds in range(301):
        tick_at(watchdog, clock, seconds)

    assert [body for _, body in notifier.sent] == ["1m ago · 1 Jan 12:00", "5m ago · 1 Jan 12:00"]
    assert notifier.silent_updates == [f"{minutes}m ago · 1 Jan 12:00" for minutes in (2, 3, 4)]


def test_silent_updates_stop_when_the_heartbeat_returns_or_alerts_are_snoozed(watchdog, clock, notifier):
    tick_at(watchdog, clock, 60)
    watchdog.on_heartbeat()
    for seconds in range(61, 120):
        tick_at(watchdog, clock, seconds)
    assert notifier.silent_updates == []

    tick_at(watchdog, clock, 120)
    watchdog.snooze(5)
    for seconds in range(121, 420):
        tick_at(watchdog, clock, seconds)
    assert notifier.silent_updates == []


def test_late_tick_fires_one_alert_and_advances_one_level(watchdog, clock, notifier):
    tick_at(watchdog, clock, 700)
    assert notifier.sent == [("🪦 Heartbeat lost 🪦", "11m ago · 1 Jan 12:00")]
    assert watchdog.state == Down(1)


def test_recovery_on_next_tick_after_heartbeat_then_escalation_restarts(watchdog, clock, notifier):
    level = 5
    drive_to_level(watchdog, clock, level)
    sent_before = len(notifier.sent)
    clock.at(8000)
    watchdog.on_heartbeat()
    assert watchdog.state == Down(level)

    tick_at(watchdog, clock, 8001)
    assert watchdog.state == Up()
    assert len(notifier.sent) == sent_before

    tick_at(watchdog, clock, 8059)
    assert len(notifier.sent) == sent_before
    tick_at(watchdog, clock, 8060)
    assert len(notifier.sent) == sent_before + 1
    assert notifier.sent[-1] == ("🪦 Heartbeat lost 🪦", "1m ago · 1 Jan 14:13")
    assert watchdog.state == Down(1)


def test_recovery_needs_downtime_below_first_threshold(watchdog, clock, notifier):
    drive_to_level(watchdog, clock, 2)
    clock.at(400)
    watchdog.on_heartbeat()

    tick_at(watchdog, clock, 460)
    assert watchdog.state == Down(2)
    tick_at(watchdog, clock, 1000)
    assert len(notifier.sent) == 3
    assert watchdog.state == Down(3)


def test_snooze_suppresses_alerts_until_boundary(watchdog, clock, notifier):
    watchdog.snooze(60)

    tick_at(watchdog, clock, 3599)
    assert notifier.sent == []
    assert watchdog.state == Snoozed(NOON + timedelta(hours=1), 0)

    tick_at(watchdog, clock, 3600)
    assert notifier.sent == [("🪦 Heartbeat lost 🪦", "1h 0m ago · 1 Jan 12:00")]
    assert watchdog.state == Down(1)


def test_snooze_during_down_restarts_escalation_at_first_level(watchdog, clock, notifier):
    drive_to_level(watchdog, clock, 3)
    clock.at(700)
    watchdog.snooze(10)
    assert watchdog.state == Snoozed(NOON + timedelta(seconds=1300), 3)
    tick_at(watchdog, clock, 701)
    assert watchdog.state == Snoozed(NOON + timedelta(seconds=1300), 0)

    sent_before = len(notifier.sent)
    tick_at(watchdog, clock, 1300)
    assert watchdog.state == Down(1)
    tick_at(watchdog, clock, 1301)
    assert watchdog.state == Down(2)
    tick_at(watchdog, clock, 1302)
    assert watchdog.state == Down(3)
    tick_at(watchdog, clock, 1303)
    assert watchdog.state == Down(3)
    assert len(notifier.sent) == sent_before + 3


def test_heartbeat_during_snooze_keeps_snooze(watchdog, clock, notifier):
    watchdog.snooze(60)
    clock.at(1800)
    watchdog.on_heartbeat()

    tick_at(watchdog, clock, 1801)
    assert watchdog.state == Snoozed(NOON + timedelta(hours=1), 0)
    assert watchdog.muted_reason(clock()) == "snoozed until 13:00"

    tick_at(watchdog, clock, 3599)
    assert notifier.sent == []
    tick_at(watchdog, clock, 3600)
    assert notifier.sent == [("🪦 Heartbeat lost 🪦", "30m ago · 1 Jan 12:30")]
    assert watchdog.state == Down(1)


def test_snooze_with_no_tick_inside_window_keeps_escalation_level(watchdog, clock, notifier):
    drive_to_level(watchdog, clock, 3)
    clock.at(700)
    watchdog.snooze(1)
    sent_before = len(notifier.sent)

    for seconds in (770, 771, 772, 3599):
        tick_at(watchdog, clock, seconds)
        assert watchdog.state == Down(3)
    assert len(notifier.sent) == sent_before

    tick_at(watchdog, clock, 3600)
    assert notifier.sent[sent_before:] == [("🪦 Heartbeat lost 🪦", "1h 0m ago · 1 Jan 12:00")]
    assert watchdog.state == Down(4)


def test_resnooze_before_any_tick_keeps_escalation_level(watchdog, clock):
    drive_to_level(watchdog, clock, 2)
    clock.at(400)
    watchdog.snooze(120)
    clock.at(401)
    watchdog.snooze(1)
    assert watchdog.state == Snoozed(NOON + timedelta(seconds=461), 2)


@pytest.mark.parametrize(
    "alert_at,sends",
    [
        (datetime(2025, 1, 1, 22, 59, 59), True),
        (datetime(2025, 1, 1, 23, 0, 0), False),
        (datetime(2025, 1, 2, 6, 59, 59), False),
        (datetime(2025, 1, 2, 7, 0, 0), True),
    ],
)
def test_quiet_hours_boundaries(alert_at, sends):
    clock = FakeClock(alert_at - timedelta(seconds=60))
    notifier = FakeNotifier()
    watchdog = Watchdog(notifier, clock=clock)

    clock.now = alert_at
    watchdog.on_tick()
    assert (notifier.sent != []) is sends
    assert watchdog.state == Down(1)


def test_level_advances_into_quiet_hours_without_sending():
    clock = FakeClock(datetime(2025, 1, 1, 22, 58, 0))
    notifier = FakeNotifier()
    watchdog = Watchdog(notifier, clock=clock)

    clock.now = datetime(2025, 1, 1, 22, 59, 0)
    watchdog.on_tick()
    assert len(notifier.sent) == 1
    assert watchdog.state == Down(1)

    clock.now = datetime(2025, 1, 1, 23, 3, 0)
    watchdog.on_tick()
    assert len(notifier.sent) == 1
    assert watchdog.state == Down(2)


@pytest.fixture
def forwarded(monkeypatch) -> list[str]:
    urls: list[str] = []
    monkeypatch.setattr(data_api.requests, "post", lambda url, **kwargs: urls.append(url))
    return urls


@pytest.fixture
def app_watchdog(monkeypatch, clock, notifier, forwarded) -> Watchdog:
    watchdog = Watchdog(notifier, clock=clock)
    monkeypatch.setattr(data_api, "heartbeat_watchdog", watchdog)
    return watchdog


def test_heartbeat_endpoint_records_heartbeat_and_forwards(app_watchdog, clock, forwarded):
    clock.at(500)
    with app.test_client() as client:
        response = client.post("/heartbeat")

    assert response.status_code == 200
    assert response.get_json() == {"status": "ok"}
    assert app_watchdog.last_heartbeat == NOON + timedelta(seconds=500)
    assert forwarded == [f"http://localhost:{data_api.DASHBOARD_PORT}/internal/heartbeat"]


def test_heartbeat_endpoint_survives_dashboard_failure(monkeypatch, app_watchdog, clock):
    def fail(url, **kwargs):
        raise ConnectionError("down")

    monkeypatch.setattr(data_api.requests, "post", fail)
    clock.at(5)
    with app.test_client() as client:
        response = client.post("/heartbeat")

    assert response.status_code == 200
    assert app_watchdog.last_heartbeat == NOON + timedelta(seconds=5)


@pytest.mark.parametrize(
    "body,until",
    [
        ({"hours": 3}, datetime(2025, 1, 1, 15, 0)),
        ({"minutes": 95}, datetime(2025, 1, 1, 13, 35)),
        ({"minutes": 1, "hours": 5}, datetime(2025, 1, 1, 12, 1)),
        ({"minutes": 1440}, datetime(2025, 1, 2, 12, 0)),
    ],
)
def test_snooze_endpoint(app_watchdog, notifier, body, until):
    with app.test_client() as client:
        response = client.post("/snooze", json=body)

    assert response.status_code == 200
    assert response.get_json() == {"status": "ok", "snooze_until": until.isoformat()}
    assert app_watchdog.state == Snoozed(until, 0)
    assert notifier.sent == []


def test_rejected_snooze_leaves_state_alone(app_watchdog, notifier):
    with app.test_client() as client:
        response = client.post("/snooze", json={"minutes": 0})

    assert response.status_code == 400
    assert response.get_json() == {"error": "snooze must be between 1 minute and 24 hours"}
    assert app_watchdog.state == Up()
    assert notifier.sent == []


class FakeApnsClient:
    def __init__(self, error: Exception | None = None):
        self.error = error
        self.sent: list[tuple[str, str, str, bool]] = []

    def send_alert(self, device_token: str, title: str, body: str, *, silent: bool) -> None:
        self.sent.append((device_token, title, body, silent))
        if self.error:
            raise self.error


@pytest.fixture
def token_file(monkeypatch, tmp_path):
    path = tmp_path / "push_device_token"
    monkeypatch.setattr(apns, "DEVICE_TOKEN_FILE", path)
    return path


def test_push_notifier_sends_to_the_registered_phone(token_file):
    token_file.write_text("ab12")
    client = FakeApnsClient()
    PushNotifier(client).send("title", "body", silent=True)
    assert client.sent == [("ab12", "title", "body", True)]


def test_push_notifier_logs_when_no_phone_is_registered(token_file, caplog):
    client = FakeApnsClient()
    PushNotifier(client).send("title", "body", silent=True)
    assert client.sent == []
    assert "no phone is registered" in caplog.text


@pytest.mark.parametrize(
    "error", [httpx.ConnectTimeout("slow"), apns.ApnsError("410"), ValueError("bad key")]
)
def test_failed_push_is_logged_and_the_watchdog_keeps_running(token_file, clock, caplog, error):
    token_file.write_text("ab12")
    client = FakeApnsClient(error)
    watchdog = Watchdog(PushNotifier(client), clock=clock)

    drive_to_level(watchdog, clock, 2)

    assert len(client.sent) == 2
    assert "Failed to push alert" in caplog.text


def test_unreadable_token_file_is_logged_and_the_watchdog_keeps_running(token_file, clock, caplog):
    token_file.write_bytes(b"\xff")
    watchdog = Watchdog(PushNotifier(FakeApnsClient()), clock=clock)

    drive_to_level(watchdog, clock, 1)

    assert watchdog.state == Down(1)
    assert "Failed to push alert" in caplog.text
