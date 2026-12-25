"""Push notifications to the Trace app through the Apple Push Notification service (APNs)."""

import re
import time
from collections.abc import Callable
from pathlib import Path

import httpx
import jwt

from incognita.env import APNS_KEY
from incognita.env import APNS_KEY_ID
from incognita.env import APNS_TEAM_ID

# Development-signed builds get sandbox tokens; a TestFlight build needs api.push.apple.com.
APNS_HOST = "https://api.sandbox.push.apple.com"
TRACE_BUNDLE_ID = "org.mnalavadi.Trace"
DEVICE_TOKEN_FILE = Path("data/push_device_token")

# Apple rejects provider tokens older than an hour, and renewals more often than every 20 minutes.
PROVIDER_TOKEN_LIFETIME_SEC = 50 * 60


class ApnsError(Exception):
    pass


def save_device_token(token: str) -> None:
    """Store the phone's push token, replacing the previous one. Raises ValueError if it isn't hex."""
    if not re.fullmatch(r"[0-9a-fA-F]+", token):
        raise ValueError("device token must be a hex string")
    DEVICE_TOKEN_FILE.write_text(token)


def load_device_token() -> str | None:
    return DEVICE_TOKEN_FILE.read_text() if DEVICE_TOKEN_FILE.exists() else None


class ApnsClient:
    def __init__(self, transport: httpx.BaseTransport | None = None, clock: Callable[[], float] = time.time):
        self._transport = transport
        self._clock = clock
        self._provider_token = ""
        self._provider_token_issued_at = 0.0

    def send_alert(self, device_token: str, title: str, body: str, *, silent: bool) -> None:
        """Show an alert on the phone, replacing the previous one. Raises ApnsError if Apple rejects it.

        A silent alert changes the text without a sound or lighting up the screen. Trace's notification
        extension runs on it (`mutable-content`) and makes it visible if the previous one was dismissed.
        """
        delivery = {"interruption-level": "passive", "mutable-content": 1} if silent else {"sound": "default"}
        payload = {
            "aps": {
                "alert": {"title": title, "body": body},
                "category": "HEARTBEAT_LOST",
                **delivery,
            }
        }
        headers = {
            "authorization": f"bearer {self._current_provider_token()}",
            "apns-topic": TRACE_BUNDLE_ID,
            "apns-push-type": "alert",
            "apns-priority": "10",
            "apns-expiration": "0",
            "apns-collapse-id": "heartbeat",
        }
        with httpx.Client(http2=True, timeout=10, transport=self._transport) as client:
            response = client.post(f"{APNS_HOST}/3/device/{device_token}", json=payload, headers=headers)
        if response.status_code != 200:
            raise ApnsError(f"APNs returned {response.status_code}: {response.text}")

    def _current_provider_token(self) -> str:
        now = self._clock()
        if now - self._provider_token_issued_at >= PROVIDER_TOKEN_LIFETIME_SEC:
            self._provider_token = jwt.encode(
                {"iss": APNS_TEAM_ID, "iat": int(now)},
                APNS_KEY,
                algorithm="ES256",
                headers={"kid": APNS_KEY_ID},
            )
            self._provider_token_issued_at = now
        return self._provider_token
