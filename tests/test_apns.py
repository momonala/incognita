import json
from pathlib import Path

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec

from incognita import apns
from incognita.apns import ApnsClient
from incognita.apns import ApnsError
from incognita.data_api import app

DEVICE_TOKEN = "ab12" * 16
START = 1_700_000_000.0


@pytest.fixture
def signing_key(monkeypatch) -> ec.EllipticCurvePrivateKey:
    key = ec.generate_private_key(ec.SECP256R1())
    pem = key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    )
    monkeypatch.setattr(apns, "APNS_KEY", pem.decode())
    monkeypatch.setattr(apns, "APNS_KEY_ID", "KEY1234567")
    monkeypatch.setattr(apns, "APNS_TEAM_ID", "TEAM123456")
    return key


@pytest.fixture
def token_file(monkeypatch, tmp_path) -> Path:
    path = tmp_path / "push_device_token"
    monkeypatch.setattr(apns, "DEVICE_TOKEN_FILE", path)
    return path


class FakeApns:
    def __init__(self, response: httpx.Response):
        self.response = response
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self.response


def test_alert_request_matches_the_apns_contract(signing_key):
    server = FakeApns(httpx.Response(200))
    client = ApnsClient(transport=httpx.MockTransport(server), clock=lambda: START)

    client.send_alert(DEVICE_TOKEN, "Heartbeat lost", "1m ago", silent=False)

    [request] = server.requests
    assert str(request.url) == f"https://api.sandbox.push.apple.com/3/device/{DEVICE_TOKEN}"
    assert request.headers["apns-topic"] == "org.mnalavadi.Trace"
    assert request.headers["apns-push-type"] == "alert"
    assert request.headers["apns-priority"] == "10"
    assert request.headers["apns-expiration"] == "0"
    assert request.headers["apns-collapse-id"] == "heartbeat"
    assert json.loads(request.content) == {
        "aps": {
            "alert": {"title": "Heartbeat lost", "body": "1m ago"},
            "sound": "default",
            "category": "HEARTBEAT_LOST",
        }
    }

    scheme, provider_token = request.headers["authorization"].split(" ")
    assert scheme == "bearer"
    assert jwt.get_unverified_header(provider_token)["kid"] == "KEY1234567"
    claims = jwt.decode(
        provider_token, signing_key.public_key(), algorithms=["ES256"], options={"verify_iat": False}
    )
    assert claims == {"iss": "TEAM123456", "iat": 1_700_000_000}


def test_silent_alert_replaces_the_same_notification_without_a_sound(signing_key):
    server = FakeApns(httpx.Response(200))
    client = ApnsClient(transport=httpx.MockTransport(server), clock=lambda: START)

    client.send_alert(DEVICE_TOKEN, "Heartbeat lost", "2m ago", silent=True)

    [request] = server.requests
    assert request.headers["apns-collapse-id"] == "heartbeat"
    aps = json.loads(request.content)["aps"]
    assert aps["interruption-level"] == "passive"
    assert aps["mutable-content"] == 1
    assert "sound" not in aps


def test_provider_token_is_reused_for_20_minutes_and_renewed_within_the_hour(signing_key):
    server = FakeApns(httpx.Response(200))
    now = START
    client = ApnsClient(transport=httpx.MockTransport(server), clock=lambda: now)

    for elapsed_minutes in (0, 20, 60):
        now = START + elapsed_minutes * 60
        client.send_alert(DEVICE_TOKEN, "title", "body", silent=False)

    first, after_20_minutes, after_an_hour = (r.headers["authorization"] for r in server.requests)
    assert after_20_minutes == first
    assert after_an_hour != first


def test_rejected_push_raises_with_the_reason_from_apple(signing_key):
    server = FakeApns(httpx.Response(400, json={"reason": "BadDeviceToken"}))
    client = ApnsClient(transport=httpx.MockTransport(server), clock=lambda: START)

    with pytest.raises(ApnsError, match="400.*BadDeviceToken"):
        client.send_alert(DEVICE_TOKEN, "title", "body", silent=False)


def test_push_token_endpoint_keeps_the_latest_token(token_file):
    with app.test_client() as client:
        client.post("/push-token", json={"token": "cd34" * 16})
        response = client.post("/push-token", json={"token": DEVICE_TOKEN})

    assert response.status_code == 200
    assert apns.load_device_token() == DEVICE_TOKEN


@pytest.mark.parametrize("body", [{}, {"token": ""}, {"token": 5}, {"token": "../../3/device"}])
def test_push_token_endpoint_rejects_anything_but_hex(token_file, body):
    with app.test_client() as client:
        response = client.post("/push-token", json=body)

    assert response.status_code == 400
    assert not token_file.exists()


def test_no_device_token_before_the_phone_registers(token_file):
    assert apns.load_device_token() is None
