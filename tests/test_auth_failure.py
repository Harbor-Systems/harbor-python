"""Tests for detecting a camera that refuses the client credentials."""

from __future__ import annotations

import asyncio
import socket
import ssl
import threading
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from aiomqtt import MqttError
from aiomqtt.exceptions import MqttConnectError
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.reasoncodes import ReasonCode

from harbor import mqtt as harbor_mqtt
from harbor.config import HarborCameraConfig
from harbor.exceptions import HarborAuthError
from harbor.mqtt import (
    AUTH_FAILURE_THRESHOLD,
    MQTT_PORT,
    HarborMQTTClient,
    _auth_failure_reason,
    _probe_tls_rejection,
)
from harbor.utils import build_ssl_context

from .data.certs import TEST_CERT_PEM, TEST_KEY_PEM

NOT_AUTHORIZED = MqttConnectError(ReasonCode(PacketTypes.CONNACK, "Not authorized"))
UNKNOWN_CA = MqttError("[SSL: TLSV1_ALERT_UNKNOWN_CA] tlsv1 alert unknown ca (_ssl.c:1018)")
CONNACK_TIMEOUT = MqttError("Operation timed out")
REFUSED = MqttError("[Errno 61] Connection refused")


@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (NOT_AUTHORIZED, "Not authorized"),
        (MqttConnectError(ReasonCode(PacketTypes.CONNACK, "Bad user name or password")), "Bad user name or password"),
        (MqttConnectError(ReasonCode(PacketTypes.CONNACK, "Banned")), "Banned"),
        (MqttConnectError(5), "Not authorized"),
        (MqttConnectError(4), "Bad user name or password"),
        (UNKNOWN_CA, "TLSV1_ALERT_UNKNOWN_CA"),
        (
            MqttError("[SSL: SSLV3_ALERT_BAD_CERTIFICATE] sslv3 alert bad certificate (_ssl.c:1018)"),
            "SSLV3_ALERT_BAD_CERTIFICATE",
        ),
        (
            MqttError("[SSL: TLSV13_ALERT_CERTIFICATE_REQUIRED] tlsv13 alert certificate required"),
            "TLSV13_ALERT_CERTIFICATE_REQUIRED",
        ),
        (
            ssl.SSLError(1, "[SSL: SSLV3_ALERT_CERTIFICATE_REVOKED] sslv3 alert certificate revoked"),
            "SSLV3_ALERT_CERTIFICATE_REVOKED",
        ),
    ],
)
def test_auth_failure_reason_detects_rejections(error: Exception, reason: str) -> None:
    assert _auth_failure_reason(error) == reason


@pytest.mark.parametrize(
    "error",
    [
        MqttConnectError(ReasonCode(PacketTypes.CONNACK, "Server unavailable")),
        MqttConnectError(3),
        CONNACK_TIMEOUT,
        REFUSED,
        MqttError("[SSL: UNEXPECTED_EOF_WHILE_READING] EOF occurred in violation of protocol (_ssl.c:1018)"),
        MqttError("[SSL: SSLV3_ALERT_HANDSHAKE_FAILURE] sslv3 alert handshake failure (_ssl.c:1018)"),
        TimeoutError(),
        OSError("No route to host"),
    ],
)
def test_auth_failure_reason_ignores_transient_errors(error: Exception) -> None:
    assert _auth_failure_reason(error) is None


class _FakeClient:
    """Stand-in for aiomqtt.Client whose connect raises queued errors."""

    def __init__(self, errors: list[Exception], stop_event: asyncio.Event) -> None:
        self.errors = errors
        self.stop_event = stop_event
        self.attempts = 0

    def __call__(self, **kwargs: Any) -> _FakeClient:
        return self

    async def __aenter__(self) -> _FakeClient:
        self.attempts += 1
        if len(self.errors) == 1:
            self.stop_event.set()
        if not self.errors:
            raise AssertionError("connected after the run loop should have stopped")
        raise self.errors.pop(0)

    async def __aexit__(self, *args: object) -> None:
        return None


@pytest.fixture(autouse=True)
def _fast_reconnect() -> Iterator[None]:
    with (
        patch.object(harbor_mqtt, "INITIAL_RECONNECT_DELAY", 0),
        patch.object(harbor_mqtt, "get_ssl_context", return_value=ssl.create_default_context()),
    ):
        yield


def _make_client(**kwargs: Any) -> HarborMQTTClient:
    async def handler(topic: str, payload: object) -> None:
        return None

    config = HarborCameraConfig(serial="TEST123", cert_pem=TEST_CERT_PEM, key_pem=TEST_KEY_PEM, ip_address="127.0.0.1")
    return HarborMQTTClient(config=config, topics=[], message_handler=handler, **kwargs)


async def _run_with_errors(client: HarborMQTTClient, errors: list[Exception]) -> _FakeClient:
    fake = _FakeClient(errors, client._stop_event)
    with patch.object(harbor_mqtt, "Client", fake):
        await asyncio.wait_for(client.run(), timeout=5)
    return fake


async def test_repeated_rejection_stops_loop_and_notifies() -> None:
    on_auth_failure = AsyncMock()
    client = _make_client(on_auth_failure=on_auth_failure)

    fake = await _run_with_errors(client, [NOT_AUTHORIZED] * AUTH_FAILURE_THRESHOLD + [REFUSED])

    assert fake.attempts == AUTH_FAILURE_THRESHOLD
    on_auth_failure.assert_awaited_once()
    error = on_auth_failure.await_args.args[0]
    assert isinstance(error, HarborAuthError)
    assert error.serial == "TEST123"
    assert error.reason == "Not authorized"
    assert client.auth_error is error


async def test_tls_alert_rejection_stops_loop() -> None:
    on_auth_failure = AsyncMock()
    client = _make_client(on_auth_failure=on_auth_failure)

    await _run_with_errors(client, [UNKNOWN_CA] * AUTH_FAILURE_THRESHOLD + [REFUSED])

    on_auth_failure.assert_awaited_once()
    assert on_auth_failure.await_args.args[0].reason == "TLSV1_ALERT_UNKNOWN_CA"


async def test_transient_error_resets_rejection_count() -> None:
    on_auth_failure = AsyncMock()
    client = _make_client(on_auth_failure=on_auth_failure)
    errors: list[Exception] = [NOT_AUTHORIZED] * (AUTH_FAILURE_THRESHOLD - 1)
    errors += [REFUSED] + [NOT_AUTHORIZED] * (AUTH_FAILURE_THRESHOLD - 1) + [REFUSED]

    expected_attempts = len(errors)

    fake = await _run_with_errors(client, errors)

    assert fake.attempts == expected_attempts
    on_auth_failure.assert_not_awaited()
    assert client.auth_error is None


async def test_connack_timeout_probes_for_tls13_rejection() -> None:
    on_auth_failure = AsyncMock()
    client = _make_client(on_auth_failure=on_auth_failure)
    probe = AsyncMock(return_value="TLSV1_ALERT_UNKNOWN_CA")

    with patch.object(harbor_mqtt, "_probe_tls_rejection", probe):
        await _run_with_errors(client, [CONNACK_TIMEOUT] * AUTH_FAILURE_THRESHOLD + [REFUSED])

    assert probe.await_count == AUTH_FAILURE_THRESHOLD
    assert probe.await_args.args[:2] == ("127.0.0.1", MQTT_PORT)
    on_auth_failure.assert_awaited_once()
    assert on_auth_failure.await_args.args[0].reason == "TLSV1_ALERT_UNKNOWN_CA"


async def test_connack_timeout_without_rejection_keeps_reconnecting() -> None:
    on_auth_failure = AsyncMock()
    client = _make_client(on_auth_failure=on_auth_failure)
    probe = AsyncMock(return_value=None)

    with patch.object(harbor_mqtt, "_probe_tls_rejection", probe):
        fake = await _run_with_errors(client, [CONNACK_TIMEOUT] * (AUTH_FAILURE_THRESHOLD + 1))

    assert fake.attempts == AUTH_FAILURE_THRESHOLD + 1
    on_auth_failure.assert_not_awaited()


async def test_other_errors_do_not_probe() -> None:
    client = _make_client()
    probe = AsyncMock(return_value="TLSV1_ALERT_UNKNOWN_CA")

    with patch.object(harbor_mqtt, "_probe_tls_rejection", probe):
        await _run_with_errors(client, [REFUSED, TimeoutError(), OSError("No route to host")])

    probe.assert_not_awaited()
    assert client.auth_error is None


async def test_unloadable_certificate_is_an_auth_failure() -> None:
    on_auth_failure = AsyncMock()
    client = _make_client(on_auth_failure=on_auth_failure)
    pem_error = ssl.SSLError(9, "[SSL] PEM lib (_ssl.c:3900)")

    with (
        patch.object(harbor_mqtt, "get_ssl_context", side_effect=pem_error),
        patch.object(harbor_mqtt, "Client") as client_cls,
    ):
        await asyncio.wait_for(client.run(), timeout=5)

    client_cls.assert_not_called()
    on_auth_failure.assert_awaited_once()
    assert "certificate could not be loaded" in on_auth_failure.await_args.args[0].reason


async def test_auth_failure_reports_disconnect_without_grace_period() -> None:
    on_connection_change = AsyncMock()
    client = _make_client(on_connection_change=on_connection_change, connection_grace_period=3600)
    client._reported_connected = True

    await _run_with_errors(client, [NOT_AUTHORIZED] * AUTH_FAILURE_THRESHOLD + [REFUSED])

    on_connection_change.assert_awaited_once_with(False)


async def test_listener_may_stop_client_from_callback() -> None:
    client: HarborMQTTClient

    async def on_auth_failure(error: HarborAuthError) -> None:
        await client.stop()

    client = _make_client(on_auth_failure=on_auth_failure)
    fake = _FakeClient([NOT_AUTHORIZED] * AUTH_FAILURE_THRESHOLD + [REFUSED], client._stop_event)

    with patch.object(harbor_mqtt, "Client", fake):
        await client.start()
        assert client._task is not None
        await asyncio.wait_for(client._task, timeout=5)

    assert client.auth_error is not None
    assert client._task.exception() is None


async def test_start_clears_previous_auth_error() -> None:
    client = _make_client()
    client.auth_error = HarborAuthError("TEST123", "Not authorized")
    fake = _FakeClient([REFUSED], client._stop_event)

    with patch.object(harbor_mqtt, "Client", fake):
        await client.start()
        assert client.auth_error is None
        await client.stop()


def _tls_server(tmp_path: Path, trusted_ca_pem: str | None) -> tuple[int, threading.Thread]:
    """Start a one-shot blocking TLS server that requires a client certificate."""
    cert_file = tmp_path / "server.pem"
    key_file = tmp_path / "server.key"
    cert_file.write_text(TEST_CERT_PEM)
    key_file.write_text(TEST_KEY_PEM)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(cert_file, key_file)
    ctx.verify_mode = ssl.CERT_REQUIRED
    if trusted_ca_pem is not None:
        ctx.load_verify_locations(cadata=trusted_ca_pem)

    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    listener.settimeout(5)

    def serve() -> None:
        try:
            conn, _ = listener.accept()
        except OSError:
            return
        with conn:
            conn.settimeout(5)
            try:
                with ctx.wrap_socket(conn, server_side=True) as tls:
                    tls.recv(1)
            except OSError:
                pass
        listener.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    return listener.getsockname()[1], thread


def _client_context() -> ssl.SSLContext:
    config = HarborCameraConfig(serial="TEST123", cert_pem=TEST_CERT_PEM, key_pem=TEST_KEY_PEM)
    return build_ssl_context(config)


@pytest.mark.parametrize("tls_version", [ssl.TLSVersion.TLSv1_2, ssl.TLSVersion.TLSv1_3])
async def test_probe_reports_real_tls_rejection(tmp_path: Path, tls_version: ssl.TLSVersion) -> None:
    port, thread = _tls_server(tmp_path, trusted_ca_pem=None)
    ctx = _client_context()
    ctx.minimum_version = ctx.maximum_version = tls_version

    reason = await _probe_tls_rejection("127.0.0.1", port, ctx, timeout=3)

    assert reason == "TLSV1_ALERT_UNKNOWN_CA"
    thread.join(timeout=5)


async def test_probe_returns_none_when_certificate_is_accepted(tmp_path: Path) -> None:
    port, thread = _tls_server(tmp_path, trusted_ca_pem=TEST_CERT_PEM)

    reason = await _probe_tls_rejection("127.0.0.1", port, _client_context(), timeout=0.5)

    assert reason is None
    thread.join(timeout=5)


async def test_probe_returns_none_when_camera_is_unreachable() -> None:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]

    assert await _probe_tls_rejection("127.0.0.1", port, _client_context(), timeout=1) is None
