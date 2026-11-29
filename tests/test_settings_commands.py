"""Tests for the settings-write and command methods on HarborMQTTClient.

Every command runs against :class:`_FakeCamera`, a fake transport that
answers each publish over the real response path. ``get-settings`` replies
with a real settings payload captured from a camera on firmware 2.8.0
(``tests/data/baseline_settings.json``), so read-modify-write setters go
through the real :meth:`HarborMQTTClient.get_settings` parsing.
"""

from __future__ import annotations

import asyncio
import copy
import inspect
import json
import logging
from collections.abc import Callable, Coroutine
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, patch

import pytest
from pydantic import ValidationError

from harbor.config import HarborCameraConfig
from harbor.data.mqtt_models import AlertWindow, Settings, validate_settings_event
from harbor.exceptions import HarborCommandError
from harbor.mqtt import LONG_COMMAND_TIMEOUT, HarborMQTTClient, decode_silence_until

BASELINE: dict[str, Any] = json.loads((Path(__file__).parent / "data" / "baseline_settings.json").read_text())

Call = Callable[[HarborMQTTClient], Coroutine[Any, Any, Any]]


def _create_config() -> HarborCameraConfig:
    return HarborCameraConfig(
        serial="TEST123",
        cert_path="/path/to/cert.pem",
        key_path="/path/to/key.pem",
        cert_dir="/path/to/cert_dir",
        ip_address="192.168.1.100",
    )


async def _noop_handler(topic: str, payload: object) -> None:
    pass


def _baseline(anomaly_configs: dict[str, Any] | None = None, **settings: Any) -> dict[str, Any]:
    """Return a copy of the real get-settings reply, optionally modified."""
    data = copy.deepcopy(BASELINE)
    if anomaly_configs is not None:
        data["settings"]["preference_anomaly_configs"] = copy.deepcopy(anomaly_configs)
    data["settings"].update(settings)
    return data


class _FakeCamera:
    """Fake MQTT transport that answers commands like the camera does.

    ``responses`` maps a command to its reply (without ``seq``), or to
    ``None`` to leave it unanswered. Unlisted commands reply
    ``{"status": "OK"}``; ``get-settings`` replies with ``settings_reply``.
    """

    def __init__(
        self,
        client: HarborMQTTClient,
        settings_reply: dict[str, Any],
        responses: dict[str, dict[str, Any] | None] | None = None,
    ) -> None:
        self.client = client
        self.settings_reply = settings_reply
        self.responses = responses or {}
        self.published: list[tuple[str, dict[str, Any]]] = []
        self._tasks: list[asyncio.Task[None]] = []

    @property
    def commands(self) -> list[str]:
        return [command for command, _ in self.published]

    def payloads(self, command: str) -> list[dict[str, Any]]:
        return [payload for name, payload in self.published if name == command]

    async def publish(self, topic: str, payload: str, *, qos: int, retain: bool) -> None:
        assert qos == 2
        assert retain is False
        assert topic.startswith("cameras/TEST123/")
        command = topic.rsplit("/", 1)[1]
        body = json.loads(payload)
        self.published.append((command, body))
        if command in self.responses:
            reply = self.responses[command]
        elif command == "get-settings":
            reply = self.settings_reply
        else:
            reply = {"status": "OK"}
        if reply is None:
            return
        raw = json.dumps({**reply, "seq": body["seq"]})
        self._tasks.append(
            asyncio.get_running_loop().create_task(
                self.client._handle_message(f"cameras/TEST123/responses/{command}", raw)
            )
        )


def _camera(
    settings_reply: dict[str, Any] | None = None,
    responses: dict[str, dict[str, Any] | None] | None = None,
) -> tuple[HarborMQTTClient, _FakeCamera]:
    client = HarborMQTTClient(
        config=_create_config(),
        topics=[],
        message_handler=_noop_handler,
        client_id="test-client",
    )
    fake = _FakeCamera(client, settings_reply or _baseline(), responses)
    client.connected = True
    client._client = cast(Any, fake)
    return client, fake


async def _run(call: Call, **kwargs: Any) -> tuple[_FakeCamera, Any]:
    client, fake = _camera(**kwargs)
    result = await call(client)
    assert client._pending_responses == {}
    return fake, result


async def _write(call: Call, *, read_first: bool = False, **kwargs: Any) -> dict[str, Any]:
    """Run an update-settings setter; return the ``settings`` object it sent.

    Pins the exact command sequence, so the post-write refresh is proven to
    be a ``get-settings`` sent *after* the write.
    """
    fake, _ = await _run(call, **kwargs)
    expected = ["get-settings"] if read_first else []
    assert fake.commands == [*expected, "update-settings", "get-settings"]
    (payload,) = fake.payloads("update-settings")
    assert set(payload) == {"seq", "settings", "client", "triggeredBy"}
    return cast(dict[str, Any], payload["settings"])


async def _assert_rejected(call: Call, match: str | None = None, **kwargs: Any) -> _FakeCamera:
    """Assert ``call`` raises ValueError and nothing but reads reached the camera."""
    client, fake = _camera(**kwargs)
    with pytest.raises(ValueError, match=match):
        await call(client)
    assert "update-settings" not in fake.commands
    return fake


# --- IR brightness -----------------------------------------------------------


def test_no_ir_brightness_setter() -> None:
    """set-night-mode-ir-brightness restarted the camera app on firmware 2.8.1; keep it out of the API."""
    assert not hasattr(HarborMQTTClient, "set_ir_brightness")
    import harbor.mqtt as mqtt_module

    assert not hasattr(mqtt_module, "SET_IR_BRIGHTNESS_COMMAND")


# --- Simple update-settings writes -----------------------------------------


@pytest.mark.parametrize(
    ("call", "expected"),
    [
        (lambda c: c.set_low_light_brightness(-128, timeout=1), {"preference_video_brightness_low_light": -128}),
        (lambda c: c.set_low_light_brightness(60, timeout=1), {"preference_video_brightness_low_light": 60}),
        (lambda c: c.set_low_light_brightness(30.0, timeout=1), {"preference_video_brightness_low_light": 30}),
        (
            lambda c: c.set_temperature_calibration_offset(-1.5, timeout=1),
            {"preference_temperature_calibration_offset": -1.5},
        ),
        (
            lambda c: c.set_temperature_calibration_offset(2, timeout=1),
            {"preference_temperature_calibration_offset": 2.0},
        ),
        (lambda c: c.set_moment_length(10, timeout=1), {"preference_moment_length": 10}),
        (lambda c: c.set_moment_length(60, timeout=1), {"preference_moment_length": 60}),
        (lambda c: c.set_moment_length(20.0, timeout=1), {"preference_moment_length": 20}),
        (lambda c: c.set_alert_throttle(30, timeout=1), {"preference_anomaly_throttle_duration_seconds": 30}),
        (lambda c: c.set_alert_throttle(1800, timeout=1), {"preference_anomaly_throttle_duration_seconds": 1800}),
        (lambda c: c.set_alert_throttle(300.0, timeout=1), {"preference_anomaly_throttle_duration_seconds": 300}),
        (
            lambda c: c.set_stream_resolution("1920x1080", timeout=1),
            {"preference_stream_config": {"resolution": "1920x1080"}},
        ),
        (
            lambda c: c.set_whip_endpoint("https://ha.local:8555/whip", timeout=1),
            {"preference_stream_config": {"external_whip_endpoint": "https://ha.local:8555/whip"}},
        ),
        (
            lambda c: c.set_whip_endpoint(None, timeout=1),
            {"preference_stream_config": {"external_whip_endpoint": None}},
        ),
        (lambda c: c.set_whip_endpoint("", timeout=1), {"preference_stream_config": {"external_whip_endpoint": None}}),
        (lambda c: c.silence_alerts_until(None, timeout=1), {"preference_silence_alerting_until": None}),
        (
            lambda c: c.set_wake_words(True, timeout=1),
            {"preference_ai": {"wake_words": {"enabled": True}}},
        ),
        (
            lambda c: c.set_wake_words(False, [" hey harbor ", "wake up"], timeout=1),
            {"preference_ai": {"wake_words": {"enabled": False, "phrases": ["hey harbor", "wake up"]}}},
        ),
        (
            lambda c: c.set_wake_words(True, [], timeout=1),
            {"preference_ai": {"wake_words": {"enabled": True, "phrases": []}}},
        ),
    ],
)
async def test_settings_write_pins_payload(call: Call, expected: dict[str, Any]) -> None:
    settings = await _write(call)
    assert settings == expected
    # Integral floats are sent as ints, never as 50.0.
    for key, value in expected.items():
        assert type(settings[key]) is type(value)


async def test_temperature_calibration_is_sent_as_float() -> None:
    settings = await _write(lambda c: c.set_temperature_calibration_offset(3, timeout=1))
    assert isinstance(settings["preference_temperature_calibration_offset"], float)


@pytest.mark.parametrize(
    "call",
    [
        lambda c: c.set_low_light_brightness(-129),
        lambda c: c.set_low_light_brightness(61),
        lambda c: c.set_low_light_brightness(30.5),
        lambda c: c.set_low_light_brightness(float("nan")),
        lambda c: c.set_temperature_calibration_offset(60.1),
        lambda c: c.set_temperature_calibration_offset(-60.1),
        lambda c: c.set_temperature_calibration_offset(float("nan")),
        lambda c: c.set_temperature_calibration_offset(float("inf")),
        lambda c: c.set_temperature_calibration_offset(True),
        lambda c: c.set_moment_length(9),
        lambda c: c.set_moment_length(61),
        lambda c: c.set_moment_length(False),
        lambda c: c.set_alert_throttle(29),
        lambda c: c.set_alert_throttle(1801),
        lambda c: c.set_alert_throttle("300"),
        lambda c: c.set_alert_throttle(float("inf")),
        lambda c: c.set_active_detection_profile("Primary"),
        lambda c: c.set_stream_resolution("4k"),
        lambda c: c.set_whip_endpoint("rtsp://cam/whip"),
        lambda c: c.set_whip_endpoint("ha.local/whip"),
        lambda c: c.set_whip_endpoint("https://"),
        lambda c: c.set_wake_words(1),
        lambda c: c.set_wake_words(True, ["ok", ""]),
        lambda c: c.set_wake_words(True, "hey harbor"),
        lambda c: c.set_no_alert_windows([{"enabled": True, "start": "22:00", "end": "07:00"}]),
    ],
)
async def test_settings_write_validates(call: Call) -> None:
    fake = await _assert_rejected(call)
    assert fake.commands == []


async def test_settings_write_device_rejection_raises() -> None:
    response = {
        "status": "REQUEST_MALFORMED",
        "errors": [{"error_code": "INVALID_VALUE", "key": "/preference_moment_length", "value": 45}],
    }
    with pytest.raises(HarborCommandError) as excinfo:
        await _run(lambda c: c.set_moment_length(45, timeout=1), responses={"update-settings": response})
    assert excinfo.value.command == "update-settings"
    assert excinfo.value.status == "REQUEST_MALFORMED"
    assert excinfo.value.errors[0]["key"] == "/preference_moment_length"


# --- Post-write refresh -----------------------------------------------------


async def test_refresh_timeout_does_not_fail_write() -> None:
    client, fake = _camera()
    original = client.get_settings

    async def refresh(**kwargs: Any) -> Any:
        fake.responses["get-settings"] = None  # the refresh goes unanswered
        return await original(**{**kwargs, "timeout": 0.01})

    with patch.object(client, "get_settings", side_effect=refresh):
        await client.set_moment_length(20, timeout=1)
    assert fake.commands == ["update-settings", "get-settings"]
    assert client._pending_responses == {}


async def test_unexpected_refresh_error_is_logged_not_raised(caplog: pytest.LogCaptureFixture) -> None:
    client, fake = _camera()
    with patch.object(client, "get_settings", AsyncMock(side_effect=RuntimeError("boom"))) as get_settings:
        with caplog.at_level(logging.WARNING, logger="harbor.mqtt"):
            await client.set_alert_throttle(60, timeout=1)
    get_settings.assert_awaited_once()
    assert fake.commands == ["update-settings"]
    assert "settings refresh after successful command update-settings failed" in caplog.text


# --- Lenient get-settings parsing -------------------------------------------


async def test_get_settings_parses_real_baseline() -> None:
    _, event = await _run(lambda c: c.get_settings(timeout=1))
    assert event.settings is not None
    assert event.settings.preference_anomaly_configs["active_config"] == "primary"
    assert event.settings.preference_moment_length == 10
    assert event.state is not None
    assert event.state.network_bars == 2


async def test_get_settings_drops_mistyped_fields(caplog: pytest.LogCaptureFixture) -> None:
    reply = _baseline(preference_moment_length="ten", preference_video_flip="sideways")
    reply["state"]["temperature"] = "warm"
    reply["isUpdating"] = "maybe"
    with caplog.at_level(logging.WARNING):
        _, event = await _run(lambda c: c.get_settings(timeout=1), settings_reply=reply)
    assert event.settings is not None
    assert event.settings.preference_moment_length is None
    assert event.settings.preference_video_flip is None
    assert event.settings.preference_video_ir_brightness == 18
    assert event.state is not None
    assert event.state.temperature is None
    assert event.state.network_bars == 2
    assert event.is_updating is None
    assert "settings.preference_moment_length" in caplog.text


def test_validate_settings_event_rejects_non_object() -> None:
    with pytest.raises(ValidationError):
        validate_settings_event("not a payload")


@pytest.mark.parametrize(
    "field",
    [
        "preference_anomaly_throttle_duration_seconds",
        "preference_moment_length",
        "preference_video_brightness_low_light",
        "preference_video_ir_brightness",
    ],
)
def test_number_fields_accept_floats(field: str) -> None:
    settings = Settings.model_validate({field: 30.5})
    assert getattr(settings, field) == 30.5


# --- Silence alerts ---------------------------------------------------------


async def test_silence_alerts_until_sends_epoch_seconds() -> None:
    until = (datetime.now(UTC) + timedelta(hours=1)).astimezone(timezone(timedelta(hours=-5)))
    settings = await _write(lambda c: c.silence_alerts_until(until, timeout=1))
    value = settings["preference_silence_alerting_until"]
    assert isinstance(value, int)
    assert value == int(until.timestamp())


async def test_silence_alerts_until_accepts_24_hours() -> None:
    until = datetime.now(UTC) + timedelta(hours=24) - timedelta(seconds=5)
    await _write(lambda c: c.silence_alerts_until(until, timeout=1))


@pytest.mark.parametrize(
    "until",
    [
        lambda now: now - timedelta(minutes=1),
        lambda now: now - timedelta(days=400),
        lambda now: now + timedelta(hours=24, minutes=1),
        lambda now: (now + timedelta(hours=1)).replace(tzinfo=None),
        lambda now: int((now + timedelta(hours=1)).timestamp()),
    ],
)
async def test_silence_alerts_until_validates(until: Callable[[datetime], Any]) -> None:
    value = until(datetime.now(UTC))
    fake = await _assert_rejected(lambda c: c.silence_alerts_until(value))
    assert fake.commands == []


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, None),
        (0, None),
        (-1, None),
        (True, None),
        ("1795977108", None),
        (float("nan"), None),
        (1795977108, datetime(2026, 11, 29, 18, 31, 48, tzinfo=UTC)),
        (1795977108.0, datetime(2026, 11, 29, 18, 31, 48, tzinfo=UTC)),
        (1795977108000, datetime(2026, 11, 29, 18, 31, 48, tzinfo=UTC)),
    ],
)
def test_decode_silence_until(value: Any, expected: datetime | None) -> None:
    decoded = decode_silence_until(value)
    assert decoded == expected
    if decoded is not None:
        assert decoded.tzinfo is not None


def test_settings_parses_numeric_silence_until() -> None:
    settings = Settings.model_validate({"preference_silence_alerting_until": 1795977108})
    assert settings.preference_silence_alerting_until == 1795977108


# --- Detection profile ------------------------------------------------------

_CARE_WITH_MOTION = {
    "active_config": "primary",
    "care": {"audio": [], "motion": [{"strategy": "motion_level", "motion_level": "low"}]},
    "primary": BASELINE["settings"]["preference_anomaly_configs"]["primary"],
}


async def test_set_active_detection_profile_refuses_empty_profile() -> None:
    # The real "care" profile has no rules at all.
    fake = await _assert_rejected(lambda c: c.set_active_detection_profile("care", timeout=1), match="allow_empty")
    assert fake.commands == ["get-settings"]


async def test_set_active_detection_profile_refuses_missing_profile() -> None:
    reply = _baseline({"active_config": "primary", "primary": {"motion": [{"strategy": "motion_level"}]}})
    await _assert_rejected(lambda c: c.set_active_detection_profile("care", timeout=1), settings_reply=reply)


async def test_set_active_detection_profile_allow_empty_warns(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING, logger="harbor.mqtt"):
        settings = await _write(
            lambda c: c.set_active_detection_profile("care", allow_empty=True, timeout=1), read_first=True
        )
    assert settings == {"preference_anomaly_configs": {"active_config": "care"}}
    assert "(2 rules) to 'care' (0 rules)" in caplog.text


async def test_set_active_detection_profile_warns_on_fewer_rules(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING, logger="harbor.mqtt"):
        settings = await _write(
            lambda c: c.set_active_detection_profile("care", timeout=1),
            read_first=True,
            settings_reply=_baseline(_CARE_WITH_MOTION),
        )
    assert settings == {"preference_anomaly_configs": {"active_config": "care"}}
    assert "(1 rules)" in caplog.text


async def test_set_active_detection_profile_no_warning_with_more_rules(caplog: pytest.LogCaptureFixture) -> None:
    configs = {**_CARE_WITH_MOTION, "active_config": "care"}
    with caplog.at_level(logging.WARNING, logger="harbor.mqtt"):
        settings = await _write(
            lambda c: c.set_active_detection_profile("primary", timeout=1),
            read_first=True,
            settings_reply=_baseline(configs),
        )
    assert settings == {"preference_anomaly_configs": {"active_config": "primary"}}
    assert "switching detection profile" not in caplog.text


# --- Anomaly rule read-modify-write ----------------------------------------


async def test_set_motion_sensitivity_through_real_settings() -> None:
    settings = await _write(lambda c: c.set_motion_sensitivity("low", timeout=1), read_first=True)
    assert settings == {
        "preference_anomaly_configs": {"primary": {"motion": [{"motion_level": "low", "strategy": "motion_level"}]}}
    }


async def test_set_motion_sensitivity_targets_active_non_primary_profile() -> None:
    configs = {**_CARE_WITH_MOTION, "active_config": "care"}
    settings = await _write(
        lambda c: c.set_motion_sensitivity("high", timeout=1), read_first=True, settings_reply=_baseline(configs)
    )
    assert settings == {
        "preference_anomaly_configs": {"care": {"motion": [{"strategy": "motion_level", "motion_level": "high"}]}}
    }


async def test_set_motion_sensitivity_explicit_profile_overrides_active() -> None:
    settings = await _write(
        lambda c: c.set_motion_sensitivity("medium", profile="primary", timeout=1),
        read_first=True,
        settings_reply=_baseline({**_CARE_WITH_MOTION, "active_config": "care"}),
    )
    assert list(settings["preference_anomaly_configs"]) == ["primary"]


async def test_set_motion_sensitivity_updates_only_first_rule() -> None:
    configs = copy.deepcopy(BASELINE["settings"]["preference_anomaly_configs"])
    configs["primary"]["motion"] = [
        "opaque-entry",
        {"strategy": "something_else", "threshold": 3},
        {"strategy": "motion_level", "motion_level": "high", "zone": "crib"},
        {"strategy": "motion_level", "motion_level": "high", "zone": "door"},
    ]
    settings = await _write(
        lambda c: c.set_motion_sensitivity("medium", timeout=1), read_first=True, settings_reply=_baseline(configs)
    )
    assert settings["preference_anomaly_configs"]["primary"]["motion"] == [
        "opaque-entry",
        {"strategy": "something_else", "threshold": 3},
        {"strategy": "motion_level", "motion_level": "medium", "zone": "crib"},
        {"strategy": "motion_level", "motion_level": "high", "zone": "door"},
    ]


async def test_set_motion_sensitivity_appends_rule_when_profile_has_none() -> None:
    settings = await _write(lambda c: c.set_motion_sensitivity("medium", profile="care", timeout=1), read_first=True)
    assert settings == {
        "preference_anomaly_configs": {"care": {"motion": [{"strategy": "motion_level", "motion_level": "medium"}]}}
    }


async def test_set_motion_sensitivity_handles_missing_profile() -> None:
    settings = await _write(
        lambda c: c.set_motion_sensitivity("high", profile="care", timeout=1),
        read_first=True,
        settings_reply=_baseline({"active_config": "primary"}),
    )
    assert settings["preference_anomaly_configs"]["care"]["motion"] == [
        {"strategy": "motion_level", "motion_level": "high"}
    ]


async def test_set_sound_threshold_through_real_settings() -> None:
    settings = await _write(lambda c: c.set_sound_threshold(-40, 5, timeout=1), read_first=True)
    assert settings == {
        "preference_anomaly_configs": {
            "primary": {"audio": [{"duration_seconds": 5, "strategy": "volume_and_duration", "volume_decibels": -40}]}
        }
    }


async def test_set_sound_threshold_without_duration_switches_to_volume_strategy() -> None:
    settings = await _write(lambda c: c.set_sound_threshold(-45.5, timeout=1), read_first=True)
    # duration_seconds is forbidden by the firmware for strategy "volume".
    assert settings["preference_anomaly_configs"]["primary"]["audio"] == [
        {"strategy": "volume", "volume_decibels": -45.5}
    ]


async def test_set_sound_threshold_with_multiple_rules_updates_only_first() -> None:
    configs = copy.deepcopy(BASELINE["settings"]["preference_anomaly_configs"])
    configs["primary"]["audio"] = [
        42,
        {"strategy": "future_strategy", "x": 1},
        {"strategy": "volume", "volume_decibels": -30, "label": "loud"},
        {"strategy": "volume_and_duration", "volume_decibels": -50, "duration_seconds": 10},
    ]
    settings = await _write(
        lambda c: c.set_sound_threshold(-60, 20, timeout=1), read_first=True, settings_reply=_baseline(configs)
    )
    assert settings["preference_anomaly_configs"]["primary"]["audio"] == [
        42,
        {"strategy": "future_strategy", "x": 1},
        {"strategy": "volume_and_duration", "volume_decibels": -60, "duration_seconds": 20, "label": "loud"},
        {"strategy": "volume_and_duration", "volume_decibels": -50, "duration_seconds": 10},
    ]


async def test_set_sound_threshold_targets_active_profile() -> None:
    configs = {
        "active_config": "care",
        "care": {"audio": [{"strategy": "volume", "volume_decibels": -20}], "motion": []},
        "primary": BASELINE["settings"]["preference_anomaly_configs"]["primary"],
    }
    settings = await _write(
        lambda c: c.set_sound_threshold(-25, timeout=1), read_first=True, settings_reply=_baseline(configs)
    )
    assert settings == {
        "preference_anomaly_configs": {"care": {"audio": [{"strategy": "volume", "volume_decibels": -25}]}}
    }


async def test_set_sound_threshold_appends_rule_for_empty_profile() -> None:
    settings = await _write(lambda c: c.set_sound_threshold(-50, 3.0, profile="care", timeout=1), read_first=True)
    assert settings == {
        "preference_anomaly_configs": {
            "care": {"audio": [{"strategy": "volume_and_duration", "volume_decibels": -50, "duration_seconds": 3}]}
        }
    }


@pytest.mark.parametrize(
    "call",
    [
        lambda c: c.set_motion_sensitivity("max"),
        lambda c: c.set_motion_sensitivity("low", profile="night"),
        lambda c: c.set_sound_threshold("-50"),
        lambda c: c.set_sound_threshold(-101),
        lambda c: c.set_sound_threshold(1),
        lambda c: c.set_sound_threshold(float("nan")),
        lambda c: c.set_sound_threshold(-50, 0),
        lambda c: c.set_sound_threshold(-50, 61),
        lambda c: c.set_sound_threshold(-50, 2.5),
        lambda c: c.set_sound_threshold(-50, True),
        lambda c: c.set_sound_threshold(-50, profile="other"),
    ],
)
async def test_anomaly_writers_validate_before_reading(call: Call) -> None:
    fake = await _assert_rejected(call)
    assert fake.commands == []


@pytest.mark.parametrize("volume", [-100, 0, -50.5])
async def test_set_sound_threshold_accepts_bounds(volume: float) -> None:
    settings = await _write(lambda c: c.set_sound_threshold(volume, 60, timeout=1), read_first=True)
    assert settings["preference_anomaly_configs"]["primary"]["audio"][0]["volume_decibels"] == volume


async def test_anomaly_writer_raises_when_settings_missing() -> None:
    client, fake = _camera(settings_reply={"status": "ERROR"})
    with pytest.raises(HarborCommandError):
        await client.set_motion_sensitivity("low", timeout=1)
    assert fake.commands == ["get-settings"]


# --- No-alert windows -------------------------------------------------------


async def test_set_no_alert_windows_sends_full_list() -> None:
    windows = [
        AlertWindow(enabled=True, start="22:00", end="07:00"),
        AlertWindow(enabled=False, start="13:00", end="15:30"),
    ]
    settings = await _write(lambda c: c.set_no_alert_windows(windows, timeout=1))
    assert settings == {
        "preference_no_alert_windows": [
            {"enabled": True, "start": "22:00", "end": "07:00"},
            {"enabled": False, "start": "13:00", "end": "15:30"},
        ]
    }


async def test_set_no_alert_windows_empty_list_clears() -> None:
    settings = await _write(lambda c: c.set_no_alert_windows([], timeout=1))
    assert settings == {"preference_no_alert_windows": []}


def test_alert_window_allows_cross_midnight() -> None:
    window = AlertWindow.model_validate({"enabled": True, "start": "23:30", "end": "00:15"})
    assert (window.start, window.end) == ("23:30", "00:15")


@pytest.mark.parametrize(
    "data",
    [
        {"enabled": True, "start": "7:00", "end": "08:00"},
        {"enabled": True, "start": "24:00", "end": "08:00"},
        {"enabled": True, "start": "22:60", "end": "08:00"},
        {"enabled": True, "start": "22:00:00", "end": "08:00"},
        {"enabled": 1, "start": "22:00", "end": "08:00"},
        {"start": "22:00", "end": "08:00"},
        {"enabled": True, "start": "22:00", "end": "22:00"},
        {"enabled": True, "start": "22:00", "end": "07:00", "stop": "07:30"},
    ],
)
def test_alert_window_validation(data: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        AlertWindow.model_validate(data)


# --- save-moment ------------------------------------------------------------


def test_long_commands_default_to_45_seconds() -> None:
    assert LONG_COMMAND_TIMEOUT == 45.0
    methods: tuple[Callable[..., Any], ...] = (HarborMQTTClient.save_moment, HarborMQTTClient.run_sleep_insights)
    for method in methods:
        assert inspect.signature(method).parameters["timeout"].default == LONG_COMMAND_TIMEOUT


async def test_save_moment_pins_topic_and_payload() -> None:
    start = datetime(2026, 11, 29, 17, 0, 0, 500000, tzinfo=timezone(timedelta(hours=-5)))
    end = start + timedelta(seconds=30)
    fake, result = await _run(
        lambda c: c.save_moment(start, end, "Nap", triggered_by="users/u1", timeout=1),
        responses={"save-moment": {"status": "OK", "moment": "abc"}},
    )
    assert fake.commands == ["save-moment"]  # no settings refresh
    (payload,) = fake.payloads("save-moment")
    assert payload == {
        "seq": payload["seq"],
        "start": "2026-11-29 22:00:00",
        "end": "2026-11-29 22:00:30",
        "momentName": "Nap",
        "client": "test-client",
        "triggeredBy": "users/u1",
    }
    assert result["moment"] == "abc"


async def test_save_moment_sends_user_id_like_the_app() -> None:
    start = datetime(2026, 11, 29, 22, 0, tzinfo=UTC)
    fake, _ = await _run(lambda c: c.save_moment(start, start + timedelta(seconds=10), user_id="u42", timeout=1))
    (payload,) = fake.payloads("save-moment")
    assert payload["userId"] == "u42"
    assert payload["triggeredBy"] == "users/u42"


async def test_save_moment_omits_name_and_user_when_not_given() -> None:
    start = datetime(2026, 11, 29, 22, 0, tzinfo=UTC)
    fake, _ = await _run(lambda c: c.save_moment(start, start + timedelta(seconds=10), timeout=1))
    (payload,) = fake.payloads("save-moment")
    assert "momentName" not in payload
    assert "userId" not in payload
    assert payload["triggeredBy"] == "harbor-python"


@pytest.mark.parametrize("response", [{"status": "INTERNAL_FAILURE"}, {"error": "no recording"}])
async def test_save_moment_failure_raises(response: dict[str, Any]) -> None:
    start = datetime(2026, 11, 29, 22, 0, tzinfo=UTC)
    with pytest.raises(HarborCommandError) as excinfo:
        await _run(
            lambda c: c.save_moment(start, start + timedelta(seconds=10), timeout=1),
            responses={"save-moment": response},
        )
    assert excinfo.value.command == "save-moment"
    assert excinfo.value.status == response.get("status")


_T0 = datetime(2026, 11, 29, 22, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    "call",
    [
        lambda c: c.save_moment(_T0, _T0),
        lambda c: c.save_moment(_T0, _T0 - timedelta(seconds=1)),
        lambda c: c.save_moment(_T0, _T0 + timedelta(milliseconds=500)),
        lambda c: c.save_moment(datetime(2026, 11, 29, 22, 0), datetime(2026, 11, 29, 22, 1)),
        lambda c: c.save_moment(_T0, _T0 + timedelta(seconds=5), "  "),
        lambda c: c.save_moment(_T0, _T0 + timedelta(seconds=5), user_id=""),
        lambda c: c.save_moment(1764453600, 1764453630),
    ],
)
async def test_save_moment_validates(call: Call) -> None:
    fake = await _assert_rejected(call)
    assert fake.commands == []


# --- run-sleep-insights -----------------------------------------------------


async def test_run_sleep_insights_pins_topic_and_payload() -> None:
    reply = {"message": "Sleep insights triggered", "status": "OK"}
    fake, result = await _run(lambda c: c.run_sleep_insights(timeout=1), responses={"run-sleep-insights": reply})
    assert fake.commands == ["run-sleep-insights"]
    (payload,) = fake.payloads("run-sleep-insights")
    assert set(payload) == {"seq", "client", "triggeredBy"}
    assert payload["client"] == "test-client"
    assert result["message"] == "Sleep insights triggered"


async def test_run_sleep_insights_tolerates_bare_response() -> None:
    _, result = await _run(lambda c: c.run_sleep_insights(timeout=1), responses={"run-sleep-insights": {}})
    assert isinstance(result, dict)


@pytest.mark.parametrize("response", [{"status": "INTERNAL_FAILURE"}, {"status": "ERROR", "error": "busy"}])
async def test_run_sleep_insights_error_raises(response: dict[str, Any]) -> None:
    with pytest.raises(HarborCommandError):
        await _run(lambda c: c.run_sleep_insights(timeout=1), responses={"run-sleep-insights": response})


# --- request_command cleanup ------------------------------------------------


async def test_request_command_cancellation_cleans_up_pending() -> None:
    client, fake = _camera(responses={"run-sleep-insights": None})
    task = asyncio.create_task(client.run_sleep_insights(timeout=5))
    for _ in range(20):
        if fake.published:
            break
        await asyncio.sleep(0)
    assert len(client._pending_responses) == 1
    (future,) = client._pending_responses.values()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert client._pending_responses == {}
    assert future.cancelled()


async def test_request_command_timeout_cleans_up_pending() -> None:
    client, _ = _camera(responses={"run-sleep-insights": None})
    with pytest.raises(TimeoutError):
        await client.run_sleep_insights(timeout=0.01)
    assert client._pending_responses == {}


def test_no_operating_mode_setter() -> None:
    """Operating mode is deliberately read-only: 'direct' can drop the camera off the LAN."""
    assert not any("operating_mode" in name for name in dir(HarborMQTTClient))
