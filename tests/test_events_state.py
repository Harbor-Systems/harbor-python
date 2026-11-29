"""Tests for firmware-update, up/down, snapshot, sleep-insight, operating-mode
and extended-settings parsing and camera state.

Payloads marked REAL were captured from a camera on firmware 2.8.x
(``devtest/baseline_settings.json`` / ``baseline_events.jsonl``). Payloads
marked SYNTHETIC are shaped from the protocol doc or the app decompile and
have not been observed on a device.
"""

from __future__ import annotations

import copy
from datetime import UTC, datetime
from typing import Any

import pytest
from paho.mqtt.client import topic_matches_sub

from harbor.config import HarborCameraConfig
from harbor.devices.camera import HarborCamera
from harbor.events import (
    CAMERA_EVENT_TOPICS,
    CameraEventUpdate,
    DeviceDownUpdate,
    DeviceUpUpdate,
    EventType,
    FirmwareUpdateUpdate,
    HarborEvent,
    MotionDetectedUpdate,
    NoiseDetectedUpdate,
    OperatingModeChangedUpdate,
    RawEventUpdate,
    SettingsUpdate,
    SleepInsightsUpdate,
    normalize_update_state,
    parse_message,
)

SERIAL = "TEST123"

# REAL: full get-settings response (baseline_settings.json).
REAL_SETTINGS_RESPONSE: dict[str, Any] = {
    "client": None,
    "errors": [],
    "isUpdating": False,
    "seq": "0de341907d0343f3b2c4d87b6eeeadf4",
    "settings": {
        "log_level": "debug",
        "preference_ai": {
            "audio_classification": {"enabled": True, "labels": [{"label": "cry"}]},
            "sleep_insights": {
                "condition": "a baby or young child is present "
                "in the crib, bed or bassinet. "
                "Score 0.0 if you only see stuffed "
                "animals, blankets, pillows, or "
                "toys with no child. A child may "
                "be under a blanket or in a sleep "
                "sack — that still counts as "
                "present",
                "enabled": True,
            },
            "vision_alert": {
                "enabled": False,
                "rules": [
                    {"condition": "Example vision rule one"},
                    {"condition": "Example vision rule two"},
                    {"condition": "Camera view obstructed"},
                ],
            },
            "wake_words": {"enabled": False, "phrases": []},
        },
        "preference_anomaly_configs": {
            "active_config": "primary",
            "care": {"audio": [], "motion": []},
            "primary": {
                "audio": [{"duration_seconds": 10, "strategy": "volume_and_duration", "volume_decibels": -50}],
                "motion": [{"motion_level": "high", "strategy": "motion_level"}],
            },
        },
        "preference_anomaly_throttle_duration_seconds": 300,
        "preference_auto_pinning": True,
        "preference_connection_band": "auto",
        "preference_connection_bssid": "",
        "preference_display_name": "Nursery Camera",
        "preference_moment_length": 10,
        "preference_no_alert_windows": [],
        "preference_operating_mode": "global",
        "preference_scheduled_reboot": "",
        "preference_silence_alerting_until": None,
        "preference_stream_config": {
            "day_fps": 20,
            "e2ee_enabled": True,
            "external_whip_endpoint": "",
            "frame_size": 50,
            "max_bitrate": 1500000,
            "mic_volume": 2.0,
            "min_bitrate": 700000,
            "night_fps": 15,
            "resolution": "1728x1080",
            "speaker_volume_factor": 3.0,
            "variable_bitrate_enabled": True,
        },
        "preference_stream_paused": False,
        "preference_temperature_calibration_offset": 0.0,
        "preference_temperature_scale": "F",
        "preference_video_brightness_low_light": 30,
        "preference_video_clock_display_tz_abbrev": "EST",
        "preference_video_clock_display_tz_offset": -5,
        "preference_video_flip": False,
        "preference_video_has_clock_display": True,
        "preference_video_ir_brightness": 18,
        "preference_video_night_mode": "auto",
    },
    "state": {
        "application_state": 2,
        "network_bars": 2,
        "stream_state": 1,
        "temperature": 73.4816735004651,
        "video_night_mode": False,
        "volume_baseline_current": -73.61195675957543,
        "volume_baseline_reference": -78.25353842170131,
        "volume_threshold_effective": -45.35841833787413,
    },
    "status": "OK",
    "triggeredBy": None,
    "updated": {},
}

# REAL: local-livekit-heartbeat from baseline_events.jsonl.
REAL_LIVEKIT_HEARTBEAT: dict[str, Any] = {
    "app_start_time": "2026-11-29T12:01:59.022975236Z",
    "app_version": "2.8.1-rc1",
    "bitrate": 1.2207543199999997,
    "camera_present": True,
    "camera_state": "PLAYING",
    "is_healthy": {"details": [], "value": True},
    "network_bars": 2,
    "os_version": "2.8.1",
    "receiver_present": True,
    "speaker_state": "PLAYING",
    "stream_quality": "EXCELLENT",
    "stream_start_time": "2026-11-29T12:02:04.076748613Z",
    "viewers_by_identity": {"monitors/MONITOR0001/users/00000000-0000-4000-8000-000000000001": True},
    "viewers_by_identity_full": {
        "monitors/MONITOR0001/users/00000000-0000-4000-8000-000000000001": {
            "client": "MONITOR",
            "identity": "monitors/MONITOR0001/users/00000000-0000-4000-8000-000000000001",
            "is_local": True,
            "role": "UNKNOWN",
            "viewer_id": "00000000-0000-4000-8000-000000000001",
        }
    },
    "viewers_known": True,
}
{
    "app_start_time": "2026-11-29T12:01:59.022975236Z",
    "app_version": "2.8.1-rc1",
    "bitrate": 1.2565212266666665,
    "camera_present": True,
    "camera_state": "PLAYING",
    "is_healthy": {"details": [], "value": True},
    "network_bars": 2,
    "os_version": "2.8.1",
    "receiver_present": True,
    "speaker_state": "PLAYING",
    "stream_quality": "EXCELLENT",
    "stream_start_time": "2026-11-29T12:02:04.096580724Z",
    "viewers_by_identity": {"monitors/MONITOR0001/users/00000000-0000-4000-8000-000000000001": True},
    "viewers_by_identity_full": {
        "monitors/MONITOR0001/users/00000000-0000-4000-8000-000000000001": {
            "client": "MONITOR",
            "identity": "monitors/MONITOR0001/users/00000000-0000-4000-8000-000000000001",
            "is_local": True,
            "role": "UNKNOWN",
            "viewer_id": "00000000-0000-4000-8000-000000000001",
        }
    },
    "viewers_known": True,
}
{
    "app_start_time": "2026-11-29T12:01:59.022975236Z",
    "app_version": "2.8.1-rc1",
    "bitrate": 1.2646305866666667,
    "camera_present": True,
    "camera_state": "PLAYING",
    "is_healthy": {"details": [], "value": True},
    "network_bars": 2,
    "os_version": "2.8.1",
    "receiver_present": True,
    "speaker_state": "PLAYING",
    "stream_quality": "EXCELLENT",
    "stream_start_time": "2026-11-29T12:02:03.975282877Z",
    "viewers_by_identity": {"monitors/MONITOR0001/users/00000000-0000-4000-8000-000000000001": True},
    "viewers_by_identity_full": {
        "monitors/MONITOR0001/users/00000000-0000-4000-8000-000000000001": {
            "client": "MONITOR",
            "identity": "monitors/MONITOR0001/users/00000000-0000-4000-8000-000000000001",
            "is_local": True,
            "role": "UNKNOWN",
            "viewer_id": "00000000-0000-4000-8000-000000000001",
        }
    },
    "viewers_known": True,
}
{
    "app_start_time": "2026-11-29T12:01:59.022975236Z",
    "app_version": "2.8.1-rc1",
    "bitrate": 1.273325653333333,
    "camera_present": True,
    "camera_state": "PLAYING",
    "is_healthy": {"details": [], "value": True},
    "network_bars": 2,
    "os_version": "2.8.1",
    "receiver_present": True,
    "speaker_state": "PLAYING",
    "stream_quality": "EXCELLENT",
    "stream_start_time": "2026-11-29T12:02:04.080950282Z",
    "viewers_by_identity": {"monitors/MONITOR0001/users/00000000-0000-4000-8000-000000000001": True},
    "viewers_by_identity_full": {
        "monitors/MONITOR0001/users/00000000-0000-4000-8000-000000000001": {
            "client": "MONITOR",
            "identity": "monitors/MONITOR0001/users/00000000-0000-4000-8000-000000000001",
            "is_local": True,
            "role": "UNKNOWN",
            "viewer_id": "00000000-0000-4000-8000-000000000001",
        }
    },
    "viewers_known": True,
}
{
    "app_start_time": "2026-11-29T12:01:59.022975236Z",
    "app_version": "2.8.1-rc1",
    "bitrate": 1.2773290133333335,
    "camera_present": True,
    "camera_state": "PLAYING",
    "is_healthy": {"details": [], "value": True},
    "network_bars": 2,
    "os_version": "2.8.1",
    "receiver_present": True,
    "speaker_state": "PLAYING",
    "stream_quality": "EXCELLENT",
    "stream_start_time": "2026-11-29T12:02:04.087303304Z",
    "viewers_by_identity": {"monitors/MONITOR0001/users/00000000-0000-4000-8000-000000000001": True},
    "viewers_by_identity_full": {
        "monitors/MONITOR0001/users/00000000-0000-4000-8000-000000000001": {
            "client": "MONITOR",
            "identity": "monitors/MONITOR0001/users/00000000-0000-4000-8000-000000000001",
            "is_local": True,
            "role": "UNKNOWN",
            "viewer_id": "00000000-0000-4000-8000-000000000001",
        }
    },
    "viewers_known": True,
}

# REAL: sound-anomaly-detected payload (also used in test_subscription.py).
REAL_NOISE_PAYLOAD = {
    "active_config": "primary",
    "baseline": "-47.838640dB",
    "baseline_reference": "-47.838640dB",
    "duration": "10s",
    "file_duration": "10.000000s",
    "filename": "sound-anomaly-2026-08-18_19-10-24-516024038.mp4",
    "level": "-36.401137dB",
    "sensitivity": "0",
    "threshold": "-30.000000dB",
    "thumbnail": "sound-anomaly-2026-08-18_19-10-24-516024038.jpeg",
    "timestamp": "2026-08-18T19:10:24.516024038Z",
    "user_offset": "-30.000000dB",
}

# SYNTHETIC: motion payload in the shape of the verified noise payload.
SYNTHETIC_MOTION_PAYLOAD = {
    "active_config": "primary",
    "duration": "10s",
    "file_duration": "10.000000s",
    "filename": "motion-2026-03-07_16-00-00.mp4",
    "level": "medium",
    "sensitivity": "0",
    "threshold": "40",
    "thumbnail": "motion-2026-03-07_16-00-00.jpeg",
    "timestamp": "2026-03-07T16:00:00Z",
}

# SYNTHETIC: events/up per mqtt_home_assistant.md section 3.
SYNTHETIC_UP_PAYLOAD = {
    "os_version": "2.8.0",
    "app_version": "2.8.0-rc1",
    "release_version": "2.8.0",
    "golden_image_crc32": "deadbeef",
    "local_ip_address": "192.168.1.50",
    "settings": {"preference_display_name": "Nursery", "preference_operating_mode": "global"},
    "state": {"video_night_mode": False},
    "reboot_type": "soft",
    "reboot_reason": "scheduled",
    "reboot_timestamp": 1795976365,
    "isUpdating": False,
}

# SYNTHETIC: events/down (last will) per mqtt_home_assistant.md section 3.
SYNTHETIC_DOWN_PAYLOAD = {
    "reason": "unexpected_disconnect",
    "app_version": "2.8.0-rc1",
    "os_version": "2.8.0",
    "release_version": "2.8.0",
}


def _topic(name: str, root: str = "events") -> str:
    return f"cameras/{SERIAL}/{root}/{name}"


def _create_camera() -> HarborCamera:
    return HarborCamera(HarborCameraConfig(serial=SERIAL, cert_path="/path/to/cert.pem", key_path="/path/to/key.pem"))


async def _camera_with_baseline() -> HarborCamera:
    camera = _create_camera()
    await camera.handle_message(_topic("get-settings", "responses"), copy.deepcopy(REAL_SETTINGS_RESPONSE))
    return camera


# --- topics -----------------------------------------------------------------


def test_subscription_topics_cover_every_known_event() -> None:
    topics = _create_camera().get_topics()
    for name in (*CAMERA_EVENT_TOPICS, "update-event", "up", "down", "sleep-insights"):
        assert any(topic_matches_sub(sub, _topic(name)) for sub in topics), name
    for name in ("get-settings", "update-settings"):
        assert any(topic_matches_sub(sub, _topic(name, "responses")) for sub in topics), name


# --- firmware update ----------------------------------------------------------


async def test_update_event_parses_and_updates_state() -> None:
    camera = _create_camera()
    # SYNTHETIC: documented {state, progress, reason} plus an unknown field.
    event = await camera.handle_message(
        _topic("update-event"),
        {"state": "DOWNLOADING", "progress": 42, "reason": "user_requested", "eta": 30},
    )

    assert isinstance(event, FirmwareUpdateUpdate)
    assert isinstance(event, CameraEventUpdate)
    assert event.event_type is EventType.FIRMWARE_UPDATE
    assert event.state == "downloading"
    assert event.is_updating is True
    assert event.payload.model_extra == {"eta": 30}
    values = camera.state.values
    assert values["update_state"] == "downloading"
    assert values["update_progress"] == 42.0
    assert values["update_reason"] == "user_requested"
    assert values["is_updating"] is True


@pytest.mark.parametrize(
    ("topic_name", "payload", "expected_state", "expected_updating"),
    [
        ("device-update-started", {}, "started", True),
        ("device-update-succeeded", {"progress": "100%"}, "succeeded", False),
        ("device-update-failed", {"reason": "checksum"}, "failed", False),
        ("update-event", {"state": "device-update-started"}, "started", True),
        ("update-event", {"state": "device-update-failed"}, "failed", False),
        ("update-event", {"progress": 50}, None, True),
        ("update-event", {"state": "mystery"}, "mystery", None),
    ],
)
async def test_device_update_event_names(
    topic_name: str, payload: dict[str, Any], expected_state: str | None, expected_updating: bool | None
) -> None:
    # SYNTHETIC: event names from the app decompile.
    event = parse_message(_topic(topic_name), payload)
    assert isinstance(event, FirmwareUpdateUpdate)
    assert event.state == expected_state
    assert event.is_updating is expected_updating


async def test_unrecognized_update_state_keeps_is_updating() -> None:
    camera = _create_camera()
    await camera.handle_message(_topic("device-update-started"), {})
    await camera.handle_message(_topic("update-event"), {"state": "mystery"})
    assert camera.state.values["update_state"] == "mystery"
    assert camera.state.values["is_updating"] is True
    await camera.handle_message(_topic("device-update-succeeded"), None)
    assert camera.state.values["is_updating"] is False


def test_normalize_update_state() -> None:
    assert normalize_update_state("Device-Update-Succeeded") == "succeeded"
    assert normalize_update_state("IN PROGRESS") == "in_progress"
    assert normalize_update_state("  ") is None
    assert normalize_update_state(None) is None


async def test_is_updating_from_get_settings_top_level() -> None:
    camera = await _camera_with_baseline()
    assert camera.state.values["is_updating"] is False

    response = copy.deepcopy(REAL_SETTINGS_RESPONSE)
    del response["isUpdating"]
    response["is_updating"] = True  # REAL capture also uses the snake_case key.
    await camera.handle_message(_topic("get-settings", "responses"), response)
    assert camera.state.values["is_updating"] is True


# --- up / down -----------------------------------------------------------------


async def test_up_and_down_drive_online_and_versions() -> None:
    camera = _create_camera()
    up = await camera.handle_message(_topic("up"), SYNTHETIC_UP_PAYLOAD)

    assert isinstance(up, DeviceUpUpdate)
    assert up.event_type is EventType.DEVICE_UP
    values = camera.state.values
    assert values["online"] is True
    assert values["release_version"] == "2.8.0"
    assert values["local_ip_address"] == "192.168.1.50"
    assert values["last_reboot_reason"] == "scheduled"
    assert values["last_reboot_type"] == "soft"
    assert values["last_reboot_timestamp"] == 1795976365
    assert values["is_updating"] is False
    assert values["operating_mode"] == "global"
    assert camera.state.display_name == "Nursery"

    down = await camera.handle_message(_topic("down"), SYNTHETIC_DOWN_PAYLOAD)
    assert isinstance(down, DeviceDownUpdate)
    assert down.event_type is EventType.DEVICE_DOWN
    assert values["online"] is False
    assert values["last_down_reason"] == "unexpected_disconnect"
    # Prior state is preserved across a disconnect.
    assert values["local_ip_address"] == "192.168.1.50"


async def test_any_message_after_down_marks_online() -> None:
    camera = _create_camera()
    await camera.handle_message(_topic("down"), b"")
    assert camera.state.values["online"] is False
    # REAL heartbeat payload, including the unmodelled ``viewers_known`` key.
    await camera.handle_message(_topic("local-livekit-heartbeat"), REAL_LIVEKIT_HEARTBEAT)
    assert camera.state.values["online"] is True
    assert camera.state.values["num_viewers"] == 1


async def test_empty_up_and_down_payloads_still_parse() -> None:
    assert isinstance(parse_message(_topic("up"), ""), DeviceUpUpdate)
    assert isinstance(parse_message(_topic("down"), None), DeviceDownUpdate)


# --- snapshots ---------------------------------------------------------------------


async def test_noise_event_exposes_snapshot_and_volume() -> None:
    camera = _create_camera()
    event = await camera.handle_message(_topic("sound-anomaly-detected"), REAL_NOISE_PAYLOAD)

    assert isinstance(event, NoiseDetectedUpdate)
    assert event.thumbnail == REAL_NOISE_PAYLOAD["thumbnail"]
    assert event.filename == REAL_NOISE_PAYLOAD["filename"]
    assert event.level == "-36.401137dB"
    assert event.volume_decibels == pytest.approx(-36.401137)
    state = camera.state.events["noise_detection"]
    assert state.thumbnail == REAL_NOISE_PAYLOAD["thumbnail"]
    assert state.filename == REAL_NOISE_PAYLOAD["filename"]
    assert state.volume_decibels == pytest.approx(-36.401137)


async def test_noise_volume_decibels_field_wins() -> None:
    # SYNTHETIC: app models LoudNoise(volumeDecibels=).
    event = parse_message(_topic("sound-anomaly-detected"), {"volumeDecibels": -20, "level": "-36dB"})
    assert isinstance(event, NoiseDetectedUpdate)
    assert event.volume_decibels == -20.0


async def test_motion_event_exposes_snapshot() -> None:
    camera = _create_camera()
    event = await camera.handle_message(_topic("motion-detected"), SYNTHETIC_MOTION_PAYLOAD)

    assert isinstance(event, MotionDetectedUpdate)
    assert event.thumbnail == "motion-2026-03-07_16-00-00.jpeg"
    assert event.level == "medium"
    assert event.volume_decibels is None
    state = camera.state.events["motion_detection"]
    assert state.thumbnail == "motion-2026-03-07_16-00-00.jpeg"
    assert state.filename == "motion-2026-03-07_16-00-00.mp4"
    assert state.level == "medium"


async def test_new_detection_without_snapshot_clears_stale_thumbnail() -> None:
    camera = _create_camera()
    await camera.handle_message(_topic("motion-detected"), SYNTHETIC_MOTION_PAYLOAD)
    await camera.handle_message(_topic("motion-detected"), {"level": "low"})
    state = camera.state.events["motion_detection"]
    assert state.thumbnail is None
    assert state.filename is None
    assert state.level == "low"


# --- sleep insights ------------------------------------------------------------------


async def test_sleep_insights_stored_untyped() -> None:
    camera = _create_camera()
    # SYNTHETIC: payload schema unknown.
    payload = {"score": 0.93, "present": True, "timestamp": "2026-11-29T03:00:00Z", "extra": {"a": 1}}
    event = await camera.handle_message(_topic("sleep-insights"), payload)

    assert isinstance(event, SleepInsightsUpdate)
    assert event.event_type is EventType.SLEEP_INSIGHTS
    assert event.payload == payload
    assert event.reported_at == datetime(2026, 11, 29, 3, 0, tzinfo=UTC)
    assert camera.state.sleep_insights == payload
    assert camera.state.sleep_insights_updated == event.reported_at


async def test_sleep_insights_non_object_payload_is_wrapped() -> None:
    received = datetime(2026, 11, 29, tzinfo=UTC)
    event = parse_message(_topic("sleep-insights"), "not json", timestamp=received)
    assert isinstance(event, SleepInsightsUpdate)
    assert event.payload == {"value": "not json"}
    assert event.reported_at == received


# --- operating mode ----------------------------------------------------------------------


async def test_operating_mode_from_settings_then_event() -> None:
    camera = await _camera_with_baseline()
    assert camera.state.values["operating_mode"] == "global"

    # SYNTHETIC: the payload key is unknown; several spellings are accepted.
    event = await camera.handle_message(_topic("operating-mode-changed"), {"operating_mode": "direct"})
    assert isinstance(event, OperatingModeChangedUpdate)
    assert isinstance(event, CameraEventUpdate)  # backward compatible
    assert camera.state.values["operating_mode"] == "direct"
    assert camera.state.settings["preference_operating_mode"] == "direct"

    await camera.handle_message(_topic("operating-mode-changed"), {"mode": "global"})
    assert camera.state.values["operating_mode"] == "global"
    await camera.handle_message(_topic("operating-mode-changed"), '"direct"')
    assert camera.state.values["operating_mode"] == "direct"


async def test_operating_mode_event_without_mode_keeps_state() -> None:
    camera = await _camera_with_baseline()
    event = await camera.handle_message(_topic("operating-mode-changed"), {"something": 1})
    assert isinstance(event, OperatingModeChangedUpdate)
    assert event.operating_mode is None
    assert camera.state.values["operating_mode"] == "global"


# --- settings mapping --------------------------------------------------------------------


async def test_baseline_settings_map_to_state_values() -> None:
    camera = await _camera_with_baseline()
    values = camera.state.values

    assert values["ir_brightness"] == 18
    assert values["low_light_brightness"] == 30
    assert values["temperature_calibration_offset"] == 0.0
    assert values["detection_profile"] == "primary"
    assert values["motion_sensitivity"] == "high"
    assert values["sound_threshold_db"] == -50
    assert values["sound_duration_seconds"] == 10
    assert "silence_alerts_until" in values
    assert values["silence_alerts_until"] is None
    assert values["alert_throttle_seconds"] == 300
    assert values["no_alert_windows"] == []
    assert values["moment_length"] == 10
    assert values["stream_resolution"] == "1728x1080"
    assert values["whip_endpoint"] == ""
    assert values["wake_words_enabled"] is False
    assert values["wake_words"] == []
    assert values["scheduled_reboot"] == ""
    assert values["operating_mode"] == "global"
    # Existing keys are untouched.
    assert values["camera_on"] is True
    assert values["night_mode_preference"] == "auto"
    assert values["temperature_scale"] == "F"
    assert camera.state.settings["preference_stream_config"]["day_fps"] == 20


async def test_partial_nested_update_merges_without_clobbering_siblings() -> None:
    camera = await _camera_with_baseline()
    # SYNTHETIC: update-settings echo carrying only the changed nested keys.
    await camera.handle_message(
        _topic("update-settings", "responses"),
        {
            "status": "OK",
            "settings": {
                "preference_ai": {"wake_words": {"enabled": True}},
                "preference_stream_config": {"resolution": "1920x1080"},
                "preference_anomaly_configs": {"primary": {"motion": [{"motion_level": "low", "strategy": "x"}]}},
            },
        },
    )
    values = camera.state.values
    settings = camera.state.settings
    assert values["wake_words_enabled"] is True
    assert values["wake_words"] == []  # sibling kept
    assert settings["preference_ai"]["sleep_insights"]["enabled"] is True
    assert values["stream_resolution"] == "1920x1080"
    assert values["whip_endpoint"] == ""
    assert settings["preference_stream_config"]["max_bitrate"] == 1500000
    assert values["motion_sensitivity"] == "low"
    assert values["sound_threshold_db"] == -50  # audio sibling kept
    assert values["detection_profile"] == "primary"
    # Untouched flat keys survive the partial echo.
    assert values["ir_brightness"] == 18
    assert values["camera_on"] is True


async def test_partial_flat_update_and_profile_switch() -> None:
    camera = await _camera_with_baseline()
    await camera.handle_message(
        _topic("update-settings", "responses"),
        {
            "status": "OK",
            "settings": {
                "preference_silence_alerting_until": 1795990000,
                "preference_video_ir_brightness": 5,
            },
        },
    )
    assert camera.state.values["silence_alerts_until"] == 1795990000
    assert camera.state.values["ir_brightness"] == 5
    assert camera.state.values["moment_length"] == 10

    await camera.handle_message(
        _topic("update-settings", "responses"),
        {"status": "OK", "settings": {"preference_anomaly_configs": {"active_config": "care"}}},
    )
    # The care profile has no rules, so primary's thresholds must not linger.
    assert camera.state.values["detection_profile"] == "care"
    assert camera.state.values["motion_sensitivity"] is None
    assert camera.state.values["sound_threshold_db"] is None
    assert camera.state.values["sound_duration_seconds"] is None


async def test_settings_event_echo_is_typed_settings_update() -> None:
    event = parse_message(_topic("update-settings", "responses"), {"status": "OK", "settings": {}})
    assert isinstance(event, SettingsUpdate)


# REAL: rejected update-settings reply (baseline_events.jsonl). It echoes the
# CURRENT value (18), not the attempted "__schema_probe__".
REAL_REJECTED_UPDATE_REPLY: dict[str, Any] = {
    "errors": [
        {
            "error_code": "INVALID_TYPE",
            "key": "/preference_video_ir_brightness",
            "schema": {"default": 18, "max": 95, "min": 18, "type": "number"},
            "value": "__schema_probe__",
        }
    ],
    "seq": "865e233e37124be39c3dc4320f57d58e",
    "settings": {"preference_video_ir_brightness": 18},
    "status": "REQUEST_MALFORMED",
}


async def test_rejected_update_settings_echo_is_not_applied() -> None:
    camera = await _camera_with_baseline()
    # The camera's state moved on (a later full snapshot) before the stale
    # rejection arrives; the rejection must not roll anything back.
    newer = copy.deepcopy(REAL_SETTINGS_RESPONSE)
    newer["settings"]["preference_video_ir_brightness"] = 40
    newer["settings"]["preference_stream_paused"] = True
    await camera.handle_message(_topic("get-settings", "responses"), newer)

    reply = copy.deepcopy(REAL_REJECTED_UPDATE_REPLY)
    reply["settings"]["preference_stream_paused"] = False
    event = await camera.handle_message(_topic("update-settings", "responses"), reply)

    assert isinstance(event, SettingsUpdate)
    assert camera.state.values["ir_brightness"] == 40
    assert camera.state.settings["preference_video_ir_brightness"] == 40
    # Controls are not applied from a rejected echo either.
    assert camera.state.values["camera_on"] is False


async def test_unknown_settings_keys_are_kept() -> None:
    camera = await _camera_with_baseline()
    await camera.handle_message(_topic("settings"), {"settings": {"preference_future_thing": {"x": 1}}, "newTop": 1})
    assert camera.state.settings["preference_future_thing"] == {"x": 1}


# --- malformed payloads ----------------------------------------------------------------


@pytest.mark.parametrize(
    ("topic_name", "payload"),
    [
        ("update-event", "garbage"),
        ("update-event", [1, 2]),
        ("update-event", {"state": {"nested": True}, "progress": "lots", "reason": ["x"]}),
        ("up", "not json"),
        ("up", {"settings": "bad", "local_ip_address": 5, "reboot_reason": None}),
        ("down", 123),
        ("sleep-insights", None),
        ("operating-mode-changed", [1]),
        ("motion-detected", "{bad json"),
        ("sound-anomaly-detected", {"level": 5, "thumbnail": {"x": 1}}),
        ("settings-updated", {"settings": {"preference_anomaly_configs": {"active_config": 3}}}),
    ],
)
async def test_malformed_payloads_do_not_crash(topic_name: str, payload: Any) -> None:
    camera = await _camera_with_baseline()
    event = await camera.handle_message(_topic(topic_name), payload)
    assert isinstance(event, HarborEvent)
    assert camera.state.values["ir_brightness"] == 18


async def test_malformed_settings_object_is_ignored() -> None:
    camera = await _camera_with_baseline()
    event = await camera.handle_message(_topic("settings"), {"settings": "nope"})
    assert isinstance(event, SettingsUpdate)
    assert event.payload.settings is None
    assert camera.state.values["detection_profile"] == "primary"


async def test_wrong_typed_setting_does_not_drop_the_rest() -> None:
    camera = await _camera_with_baseline()
    # SYNTHETIC: a field with a type the model rejects alongside a good one.
    event = await camera.handle_message(
        _topic("settings"),
        {"settings": {"preference_stream_paused": "maybe", "preference_moment_length": 20}},
    )
    assert isinstance(event, SettingsUpdate)
    assert camera.state.values["moment_length"] == 20
    assert camera.state.values["camera_on"] is True


async def test_settings_updated_event_feeds_the_merge_path() -> None:
    camera = await _camera_with_baseline()
    # SYNTHETIC: events/settings-updated partial (app-decompile name).
    await camera.handle_message(
        _topic("settings-updated"), {"settings": {"preference_stream_config": {"resolution": "1280x720"}}}
    )
    assert camera.state.values["stream_resolution"] == "1280x720"
    assert camera.state.settings["preference_stream_config"]["day_fps"] == 20


async def test_panic_topic_falls_through_without_crashing() -> None:
    camera = _create_camera()
    # SYNTHETIC: events/panic/<name>, payload unknown.
    event = await camera.handle_message(f"cameras/{SERIAL}/events/panic/watchdog", {"anything": [1]})
    assert isinstance(event, CameraEventUpdate)
    assert not isinstance(event, RawEventUpdate)
    event = await camera.handle_message(f"cameras/{SERIAL}/events/panic/watchdog", b"\xff")
    assert event is not None


async def test_malformed_anomaly_rules_are_tolerated() -> None:
    camera = await _camera_with_baseline()
    await camera.handle_message(
        _topic("update-settings", "responses"),
        {
            "status": "OK",
            "settings": {"preference_anomaly_configs": {"primary": {"audio": "bad", "motion": [None, 3]}}},
        },
    )
    assert camera.state.values["detection_profile"] == "primary"
    assert camera.state.values["motion_sensitivity"] is None
    assert camera.state.values["sound_threshold_db"] is None


# --- review fixes --------------------------------------------------------------------------


def _real_settings_event(**overrides: Any) -> dict[str, Any]:
    """REAL shape of ``events/settings``: full settings, snake_case ``is_updating``."""
    response = copy.deepcopy(REAL_SETTINGS_RESPONSE)
    payload: dict[str, Any] = {
        "client": "harbor-devtest-aec02bab",
        "is_updating": False,
        "seq": "9d868f7223bd42d3bc5815518df1ea59",
        "settings": response["settings"],
        "state": response["state"],
        "triggeredBy": "harbor-python",
        "updated": {"preference_video_brightness_low_light": 31},
    }
    payload["settings"].update(overrides)
    return payload


@pytest.mark.parametrize("huge", [10**400, -(10**400), "1e400", float("inf"), float("nan"), "nan", "inf%"])
def test_lenient_float_rejects_overflow_and_non_finite(huge: Any) -> None:
    progress = parse_message(_topic("update-event"), {"state": "downloading", "progress": huge})
    assert isinstance(progress, FirmwareUpdateUpdate)
    assert progress.payload.progress is None
    noise = parse_message(_topic("sound-anomaly-detected"), {"volumeDecibels": huge, "level": "-36dB"})
    assert isinstance(noise, NoiseDetectedUpdate)
    assert noise.volume_decibels == -36.0


async def test_huge_int_progress_does_not_raise_through_handler() -> None:
    camera = _create_camera()
    event = await camera.handle_message(
        _topic("update-event"), '{"state": "downloading", "progress": 1' + "0" * 400 + "}"
    )
    assert isinstance(event, FirmwareUpdateUpdate)
    assert "update_progress" not in camera.state.values
    assert camera.state.values["is_updating"] is True


def _nested(depth: int) -> dict[str, Any]:
    value: dict[str, Any] = {"leaf": 1}
    for _ in range(depth):
        value = {"n": value}
    return value


@pytest.mark.parametrize("topic_name", ["settings", "settings-updated", "up"])
async def test_deeply_nested_settings_do_not_raise(topic_name: str) -> None:
    camera = await _camera_with_baseline()
    if topic_name == "settings":
        payload = _real_settings_event(preference_future_thing=_nested(600))
    else:
        payload = {"settings": {"preference_future_thing": _nested(600), "preference_moment_length": 20}}
    event = await camera.handle_message(_topic(topic_name), payload)
    assert isinstance(event, HarborEvent)
    # The rest of the payload is still applied; the over-deep value is dropped.
    assert camera.state.values["moment_length"] in (10, 20)
    future = camera.state.settings.get("preference_future_thing")
    depth = 0
    while isinstance(future, dict) and "n" in future:
        future, depth = future["n"], depth + 1
    assert depth < 40


async def test_deeply_nested_list_payload_does_not_raise() -> None:
    camera = await _camera_with_baseline()
    deep: Any = [1]
    for _ in range(600):
        deep = [deep]
    event = await camera.handle_message(
        _topic("update-settings", "responses"),
        {"status": "OK", "settings": {"preference_no_alert_windows": deep, "preference_moment_length": 20}},
    )
    assert isinstance(event, SettingsUpdate)
    assert camera.state.values["moment_length"] == 20


async def test_unexpected_parser_error_falls_back_to_generic_event(monkeypatch: pytest.MonkeyPatch) -> None:
    import harbor.events as events_module

    def boom(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("parser bug")

    monkeypatch.setattr(events_module, "_validate_payload_tolerant", boom)
    camera = _create_camera()
    event = await camera.handle_message(_topic("settings"), _real_settings_event())
    assert type(event) is CameraEventUpdate


async def test_unexpected_state_error_is_contained(monkeypatch: pytest.MonkeyPatch) -> None:
    camera = _create_camera()

    def boom(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("state bug")

    monkeypatch.setattr(camera, "_apply_device_status_event", boom)
    event = await camera.handle_message(_topic("up"), SYNTHETIC_UP_PAYLOAD)
    assert isinstance(event, DeviceUpUpdate)
    assert camera.state.values["online"] is True


async def test_union_typed_field_error_drops_only_that_field() -> None:
    camera = await _camera_with_baseline()
    assert camera.state.values["camera_on"] is True
    event = await camera.handle_message(
        _topic("update-settings", "responses"),
        {
            "status": "OK",
            "settings": {"preference_silence_alerting_until": {"a": 1}, "preference_stream_paused": True},
        },
    )
    assert isinstance(event, SettingsUpdate)
    assert event.payload.settings is not None
    assert event.payload.settings.preference_silence_alerting_until is None
    assert camera.state.values["camera_on"] is False
    # The wrongly typed raw value is not projected.
    assert camera.state.values["silence_alerts_until"] is None
    assert camera.state.values["silence_alerts_until_dt"] is None


@pytest.mark.parametrize("topic_name", ["motion-detected", "sound-anomaly-detected"])
@pytest.mark.parametrize("bad_payload", ["{bad json", [1, 2], None, {"thumbnail": {"x": 1}, "level": ["y"]}])
async def test_unparsed_detection_clears_stale_snapshot(topic_name: str, bad_payload: Any) -> None:
    camera = _create_camera()
    first = REAL_NOISE_PAYLOAD if topic_name == "sound-anomaly-detected" else SYNTHETIC_MOTION_PAYLOAD
    t1 = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
    t2 = datetime(2026, 11, 29, 12, 5, tzinfo=UTC)
    first_event = parse_message(_topic(topic_name), first, timestamp=t1)
    assert first_event is not None
    camera._apply_event(first_event)
    key = first_event.event_key
    assert camera.state.events[key].thumbnail is not None

    second = parse_message(_topic(topic_name), bad_payload, timestamp=t2)
    assert second is not None
    camera._apply_event(second)
    state = camera.state.events[key]
    assert state.last_seen == t2
    assert state.thumbnail is None
    assert state.filename is None
    assert state.level is None
    assert state.volume_decibels is None


async def test_projected_values_are_type_checked() -> None:
    camera = await _camera_with_baseline()
    await camera.handle_message(
        _topic("settings"),
        _real_settings_event(
            preference_video_ir_brightness="18",
            preference_moment_length=True,
            preference_temperature_calibration_offset=float("nan"),
            preference_anomaly_throttle_duration_seconds=10**400,
            preference_scheduled_reboot=5,
            preference_operating_mode=["global"],
            preference_no_alert_windows={"not": "a list"},
            preference_stream_config={"resolution": 1080, "external_whip_endpoint": None},
            preference_ai={"wake_words": {"enabled": "yes", "phrases": "hey"}},
            preference_anomaly_configs={
                "active_config": "primary",
                "primary": {
                    "audio": [{"volume_decibels": "loud", "duration_seconds": float("inf")}],
                    "motion": [{"motion_level": 3}],
                },
            },
        ),
    )
    values = camera.state.values
    for key in (
        "ir_brightness",
        "moment_length",
        "temperature_calibration_offset",
        "alert_throttle_seconds",
        "scheduled_reboot",
        "operating_mode",
        "no_alert_windows",
        "stream_resolution",
        "whip_endpoint",
        "wake_words_enabled",
        "wake_words",
        "motion_sensitivity",
        "sound_threshold_db",
        "sound_duration_seconds",
    ):
        assert values[key] is None, key
    assert values["detection_profile"] == "primary"
    # Well-typed siblings are still projected.
    assert values["low_light_brightness"] == 30


async def test_settings_and_values_do_not_alias_payloads() -> None:
    camera = _create_camera()
    payload = _real_settings_event(
        preference_no_alert_windows=[{"enabled": True, "start": "19:00", "end": "07:00"}],
    )
    payload["settings"]["preference_ai"]["wake_words"]["phrases"] = ["hey harbor"]
    await camera.handle_message(_topic("settings"), payload)

    # Caller mutation does not reach stored state.
    payload["settings"]["preference_no_alert_windows"][0]["enabled"] = False
    payload["settings"]["preference_ai"]["wake_words"]["phrases"].append("x")
    payload["settings"]["preference_stream_config"]["resolution"] = "changed"
    settings = camera.state.settings
    assert settings["preference_no_alert_windows"][0]["enabled"] is True
    assert settings["preference_ai"]["wake_words"]["phrases"] == ["hey harbor"]
    assert settings["preference_stream_config"]["resolution"] == "1728x1080"

    # Mutating a projected value does not reach stored settings, and vice versa.
    values = camera.state.values
    values["no_alert_windows"][0]["enabled"] = False
    values["wake_words"].append("y")
    assert settings["preference_no_alert_windows"][0]["enabled"] is True
    assert settings["preference_ai"]["wake_words"]["phrases"] == ["hey harbor"]
    settings["preference_no_alert_windows"].clear()
    assert len(values["no_alert_windows"]) == 1


async def test_full_snapshot_replaces_stored_settings() -> None:
    camera = await _camera_with_baseline()
    await camera.handle_message(
        _topic("update-settings", "responses"),
        {"status": "OK", "settings": {"preference_stale_key": 1}},
    )
    assert camera.state.settings["preference_stale_key"] == 1

    # REAL shape: events/settings carries the full object.
    snapshot = _real_settings_event()
    del snapshot["settings"]["preference_stream_config"]
    snapshot["settings"]["preference_ai"] = None
    await camera.handle_message(_topic("settings"), snapshot)
    settings = camera.state.settings
    assert "preference_stale_key" not in settings
    assert "preference_stream_config" not in settings
    # A missing path and a null nested object both clear the derived keys.
    values = camera.state.values
    assert values["stream_resolution"] is None
    assert values["whip_endpoint"] is None
    assert values["wake_words_enabled"] is None
    assert values["wake_words"] is None
    assert values["ir_brightness"] == 18

    # get-settings is a full snapshot too.
    response = copy.deepcopy(REAL_SETTINGS_RESPONSE)
    del response["settings"]["preference_anomaly_configs"]
    await camera.handle_message(_topic("get-settings", "responses"), response)
    assert "preference_anomaly_configs" not in camera.state.settings
    assert values["detection_profile"] is None
    assert values["motion_sensitivity"] is None
    assert values["stream_resolution"] == "1728x1080"


async def test_up_settings_replace_stored_settings() -> None:
    camera = await _camera_with_baseline()
    await camera.handle_message(_topic("up"), SYNTHETIC_UP_PAYLOAD)
    assert camera.state.settings == SYNTHETIC_UP_PAYLOAD["settings"]
    assert camera.state.values["ir_brightness"] is None
    assert camera.state.values["operating_mode"] == "global"


async def test_partial_echo_still_merges_after_snapshot() -> None:
    camera = _create_camera()
    await camera.handle_message(_topic("settings"), _real_settings_event())
    # REAL: OK update-settings echo carrying only the changed key.
    await camera.handle_message(
        _topic("update-settings", "responses"),
        {
            "seq": "6a87b7fb9f734a3b89112aec897afb26",
            "settings": {"preference_temperature_calibration_offset": 0.5},
            "status": "OK",
        },
    )
    assert camera.state.values["temperature_calibration_offset"] == 0.5
    assert camera.state.values["ir_brightness"] == 18


async def test_events_settings_reads_snake_case_is_updating() -> None:
    camera = _create_camera()
    payload = _real_settings_event()
    payload["is_updating"] = True
    await camera.handle_message(_topic("settings"), payload)
    assert camera.state.values["is_updating"] is True


async def test_up_resets_is_updating() -> None:
    camera = _create_camera()
    await camera.handle_message(_topic("device-update-started"), {})
    assert camera.state.values["is_updating"] is True
    await camera.handle_message(_topic("up"), {"release_version": "2.8.1"})
    assert camera.state.values["is_updating"] is False


@pytest.mark.parametrize(
    "state",
    ["succeeded", "FAILED", "Finished", "complete", "COMPLETED", "done", "idle", "Error", "device-update-finished"],
)
async def test_terminal_update_states_reset_is_updating(state: str) -> None:
    camera = _create_camera()
    await camera.handle_message(_topic("device-update-started"), {})
    await camera.handle_message(_topic("update-event"), {"state": state})
    assert camera.state.values["is_updating"] is False


@pytest.mark.parametrize("topic_name", ["device-update-succeeded", "device-update-failed"])
@pytest.mark.parametrize("payload", [None, "", "garbage", [1, 2], 7, {"state": "mystery"}, {"state": "downloading"}])
async def test_terminal_update_topics_reset_is_updating_whatever_the_payload(topic_name: str, payload: Any) -> None:
    camera = _create_camera()
    await camera.handle_message(_topic("device-update-started"), {})
    event = await camera.handle_message(_topic(topic_name), payload)
    assert isinstance(event, FirmwareUpdateUpdate)
    assert event.is_updating is False
    assert camera.state.values["is_updating"] is False


async def test_unknown_update_state_leaves_is_updating() -> None:
    camera = _create_camera()
    await camera.handle_message(_topic("update-event"), {"state": "mystery"})
    assert "is_updating" not in camera.state.values
    await camera.handle_message(_topic("update-event"), "garbage")
    assert "is_updating" not in camera.state.values


async def test_connection_loss_marks_offline_until_camera_message() -> None:
    camera = _create_camera()
    updates: list[Any] = []
    camera.subscribe_updates(updates.append)
    await camera.handle_message(_topic("local-livekit-heartbeat"), REAL_LIVEKIT_HEARTBEAT)
    assert camera.state.values["online"] is True

    await camera.async_handle_connection_change(False)
    assert camera.state.values["online"] is False
    count = len(updates)
    # Reconnecting the transport alone does not prove the camera is up.
    await camera.async_handle_connection_change(True)
    assert camera.state.values["online"] is False
    await camera.async_handle_connection_change(False)
    assert len(updates) == count  # no duplicate notification

    await camera.handle_message(_topic("local-livekit-heartbeat"), REAL_LIVEKIT_HEARTBEAT)
    assert camera.state.values["online"] is True


# REAL: replies to commands (device_test_messages.jsonl).
REAL_COMMAND_RESPONSES: dict[str, dict[str, Any]] = {
    "save-moment": {"seq": "221640f53627498f9b85dce302891014", "status": "INTERNAL_FAILURE"},
    "run-sleep-insights": {
        "message": "Sleep insights triggered",
        "seq": "393f944c68d244719cd9ec5af8fb52ad",
        "status": "OK",
    },
    "list-viewers": {"seq": "1795977019062", "status": "OK", "viewers": []},
    "set-night-mode-ir-brightness": {
        "message": "Night mode IR brightness updated successfully",
        "seq": "ebcd164d8dee4ca1add4baecd1b867ad",
        "status": "OK",
    },
}


@pytest.mark.parametrize(("command", "payload"), list(REAL_COMMAND_RESPONSES.items()))
async def test_command_responses_do_not_create_detection_events(command: str, payload: dict[str, Any]) -> None:
    camera = _create_camera()
    event = await camera.handle_message(_topic(command, "responses"), payload)
    # Still delivered to subscribers, with an unchanged event type.
    assert type(event) is CameraEventUpdate
    assert set(camera.state.events) == {"motion_detection", "noise_detection", "audio_classification"}
    assert camera.state.values["online"] is True


async def test_real_viewer_events_keep_existing_handling() -> None:
    camera = _create_camera()
    # REAL: events/viewer-joined / viewer-left.
    viewer = {
        "client": "MONITOR",
        "identity": "monitors/MONITOR0001/users/00000000-0000-4000-8000-000000000001",
        "is_local": True,
        "role": "UNKNOWN",
        "viewer_id": "00000000-0000-4000-8000-000000000001",
    }
    await camera.handle_message(_topic("viewer-joined"), viewer)
    assert camera.state.values["num_viewers"] == 1
    await camera.handle_message(_topic("viewer-left"), viewer)
    assert camera.state.values["num_viewers"] == 0
    assert set(camera.state.events) == {"motion_detection", "noise_detection", "audio_classification"}


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (None, None),
        (0, None),
        (-5, None),
        (True, None),
        ("1795990000", None),
        (float("nan"), None),
        (10**400, None),
        (1795990000, datetime.fromtimestamp(1795990000, UTC)),
        (1795990000.5, datetime.fromtimestamp(1795990000.5, UTC)),
        (1795990000123, datetime.fromtimestamp(1795990000.123, UTC)),
    ],
)
async def test_silence_alerts_until_dt(raw: Any, expected: datetime | None) -> None:
    camera = await _camera_with_baseline()
    assert camera.state.values["silence_alerts_until_dt"] is None
    await camera.handle_message(_topic("settings"), _real_settings_event(preference_silence_alerting_until=raw))
    decoded = camera.state.values["silence_alerts_until_dt"]
    assert decoded == expected
    if decoded is not None:
        assert decoded.tzinfo is not None


async def test_events_settings_placeholder_temperature_is_ignored() -> None:
    """events/settings reports state.temperature 0.0 (firmware 2.8.1); keep the real reading."""
    from harbor import HarborCamera, HarborCameraConfig

    camera = HarborCamera(HarborCameraConfig(serial="2409001608", cert_pem="c", key_pem="k"))
    await camera.handle_message(
        "cameras/2409001608/responses/get-settings",
        {"status": "OK", "settings": {}, "state": {"temperature": 73.48, "network_bars": 2}},
    )
    await camera.handle_message(
        "cameras/2409001608/events/settings",
        {"is_updating": False, "settings": {}, "state": {"temperature": 0.0, "network_bars": 3}},
    )
    assert camera.state.values["temperature"] == 73.48
    assert camera.state.values["wifi_strength"] == 3


async def test_rejected_echo_with_state_changes_nothing() -> None:
    """A REQUEST_MALFORMED reply must not touch temperature, display name or controls."""
    from harbor import HarborCamera, HarborCameraConfig

    camera = HarborCamera(HarborCameraConfig(serial="2409001608", cert_pem="c", key_pem="k"))
    await camera.handle_message(
        "cameras/2409001608/responses/get-settings",
        {"status": "OK", "settings": {"preference_display_name": "Nursery"}, "state": {"temperature": 70.0}},
    )
    before = dict(camera.state.values)
    await camera.handle_message(
        "cameras/2409001608/responses/update-settings",
        {
            "status": "REQUEST_MALFORMED",
            "errors": [{"error_code": "INVALID_TYPE", "key": "/preference_video_ir_brightness"}],
            "settings": {"preference_display_name": "Other", "preference_stream_paused": True},
            "state": {"temperature": 1.0},
        },
    )
    after = {k: v for k, v in camera.state.values.items() if k != "online"}
    assert after == {k: v for k, v in before.items() if k != "online"}
    assert camera.state.display_name != "Other"


async def test_huge_integer_string_payload_does_not_escape() -> None:
    """An int beyond Python's str-conversion limit raises plain ValueError in json.loads."""
    from harbor import HarborCamera, HarborCameraConfig

    camera = HarborCamera(HarborCameraConfig(serial="2409001608", cert_pem="c", key_pem="k"))
    payload = '{"settings":{"preference_moment_length":' + "9" * 5000 + "}}"
    await camera.handle_message("cameras/2409001608/events/settings", payload)


def test_number_helpers_reject_overflowing_ints() -> None:
    import pytest

    from harbor.mqtt import _require_number, decode_silence_until

    assert decode_silence_until(10**400) is None
    with pytest.raises(ValueError):
        _require_number("offset", 10**400, (-60.0, 60.0))


# Real payloads captured from the nursery camera (firmware 2.8.1, 2026-11-29).
REAL_AUDIO_CLASSIFICATION = {
    "active_config": "primary",
    "anomaly": {
        "baseline": "-71.665470dB",
        "baseline_reference": "-71.665470dB",
        "duration": "1s",
        "level": "-23.020616dB",
        "offset_above_baseline": "15.000000dB",
        "threshold": "-50.000000dB",
        "trigger": "classifier_default",
    },
    "classification": "cry",
    "duration": "30.000000s",
    "file_duration": "30.000000s",
    "filename": "audio-class-cry-2026-11-29_18-51-23-473523622.mp4",
    "labels": ["cry"],
    "sensitivity": "0",
    "thumbnail": "audio-class-cry-2026-11-29_18-51-23-473523622.jpeg",
    "timestamp": "2026-11-29T18:51:23.473523622Z",
}
REAL_SOUND_ANOMALY = {
    "active_config": "primary",
    "baseline": "-69.818305dB",
    "baseline_reference": "-69.818305dB",
    "duration": "10s",
    "file_duration": "30.000000s",
    "filename": "sound-anomaly-2026-11-29_18-51-26-113707390.mp4",
    "level": "-49.518697dB",
    "sensitivity": "0",
    "threshold": "-49.000000dB",
    "thumbnail": "sound-anomaly-2026-11-29_18-51-26-113707390.jpeg",
    "timestamp": "2026-11-29T18:51:26.113707390Z",
    "user_offset": "-49.000000dB",
}


async def test_real_cry_classification_event() -> None:
    from harbor import AudioClassificationUpdate, HarborCamera, HarborCameraConfig

    camera = HarborCamera(HarborCameraConfig(serial="2409001608", cert_pem="c", key_pem="k"))
    event = await camera.handle_message("cameras/2409001608/events/audio-classification", REAL_AUDIO_CLASSIFICATION)
    assert isinstance(event, AudioClassificationUpdate)
    assert event.classification == "cry"
    assert event.labels == ("cry",)
    assert event.volume_decibels == -23.020616
    state = camera.state.events["audio_classification"]
    assert state.friendly_name == "Cry detected"
    assert state.classification == "cry"
    assert state.thumbnail == REAL_AUDIO_CLASSIFICATION["thumbnail"]
    assert state.filename == REAL_AUDIO_CLASSIFICATION["filename"]
    assert state.level == "-23.020616dB"
    assert state.last_seen is not None

    # A later malformed classification must not keep the old snapshot or label.
    await camera.handle_message("cameras/2409001608/events/audio-classification", {"labels": "not-a-list"})
    assert state.thumbnail is None
    assert state.classification is None


async def test_real_sound_anomaly_event() -> None:
    from harbor import HarborCamera, HarborCameraConfig, NoiseDetectedUpdate

    camera = HarborCamera(HarborCameraConfig(serial="2409001608", cert_pem="c", key_pem="k"))
    event = await camera.handle_message("cameras/2409001608/events/sound-anomaly-detected", REAL_SOUND_ANOMALY)
    assert isinstance(event, NoiseDetectedUpdate)
    state = camera.state.events["noise_detection"]
    assert state.thumbnail == REAL_SOUND_ANOMALY["thumbnail"]
    assert state.filename == REAL_SOUND_ANOMALY["filename"]
    assert state.volume_decibels == -49.518697
    assert state.classification is None
