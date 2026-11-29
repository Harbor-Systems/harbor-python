from __future__ import annotations

import logging
import math
from collections.abc import Mapping
from datetime import UTC
from typing import Any

from ..config import HarborCameraConfig
from ..data.mqtt_models import SettingsEvent
from ..device import HarborDevice
from ..events import (
    DETECTION_EVENT_KEYS,
    MAX_PAYLOAD_DEPTH,
    AudioClassificationUpdate,
    CameraEventUpdate,
    DeviceDownUpdate,
    DeviceUpUpdate,
    FirmwareUpdateUpdate,
    HarborEvent,
    LocalLivekitHeartbeatUpdate,
    MotionDetectedUpdate,
    NoiseDetectedUpdate,
    OperatingModeChangedUpdate,
    SettingsUpdate,
    SleepInsightsUpdate,
    ViewerInfo,
    ViewerJoinedUpdate,
    ViewerLeftUpdate,
    snapshot_fields,
)
from ..mqtt import decode_silence_until
from ..state import HarborEventState, HarborViewer

_LOGGER = logging.getLogger(__name__)

#: Detection events the camera can report: ``motion-detected``,
#: ``sound-anomaly-detected`` and ``audio-classification`` (cry detection,
#: captured live on firmware 2.8.1). Seeding anything else would create an
#: entity that can never fire.
DEFAULT_CAMERA_EVENT_KEYS = ("motion_detection", "noise_detection", "audio_classification")

# Known values for enumerated state fields. The device reports these in
# mixed/upper case (e.g. "PLAYING", "GOOD"); they are normalized to the
# lowercase values below before being stored in ``HarborDeviceState.values``.
# A value outside these sets is mapped to ``UNKNOWN_ENUM_VALUE`` (and logged
# once), so a stored enum value is always a member of its set. Consumers can
# rely on that guarantee instead of clamping the value themselves.
UNKNOWN_ENUM_VALUE = "unknown"
SPEAKER_STATES = frozenset({"idle", "muted", "off", "paused", "playing", "unknown"})
STREAM_QUALITIES = frozenset({"excellent", "fair", "good", "poor", "unknown"})
# Accepted values for the writable night-mode preference, per the schema the
# firmware returns when it rejects an invalid value.
NIGHT_MODE_PREFERENCES = frozenset({"auto", "on", "off", "unknown"})
# Settings whose value is matched verbatim by the device, so unlike the state
# enums above they are stored with their case intact -- a consumer must be able
# to write back exactly what it read.
TEMPERATURE_SCALE_VALUES = frozenset({"F", "C"})

#: Expected type of each projected settings value. A value of any other type
#: (or a non-finite number) is stored as ``None``.
_NUMBER = "number"
_STRING = "string"
_LIST = "list"
_BOOL = "bool"

#: Preference paths projected from the stored settings into ``state.values``,
#: with the type each must have. Once any settings have been received, every
#: key here is set: to a copy of the device's value when it is present and
#: well typed, otherwise to ``None`` (missing, ``null``, wrong type, or under a
#: nested object that is itself missing or ``null``).
SETTINGS_VALUE_PATHS: dict[tuple[str, ...], tuple[str, str]] = {
    ("preference_video_ir_brightness",): ("ir_brightness", _NUMBER),
    ("preference_video_brightness_low_light",): ("low_light_brightness", _NUMBER),
    ("preference_temperature_calibration_offset",): ("temperature_calibration_offset", _NUMBER),
    ("preference_silence_alerting_until",): ("silence_alerts_until", _NUMBER),
    ("preference_anomaly_throttle_duration_seconds",): ("alert_throttle_seconds", _NUMBER),
    ("preference_no_alert_windows",): ("no_alert_windows", _LIST),
    ("preference_moment_length",): ("moment_length", _NUMBER),
    ("preference_scheduled_reboot",): ("scheduled_reboot", _STRING),
    ("preference_operating_mode",): ("operating_mode", _STRING),
    ("preference_stream_config", "resolution"): ("stream_resolution", _STRING),
    ("preference_stream_config", "external_whip_endpoint"): ("whip_endpoint", _STRING),
    ("preference_ai", "wake_words", "enabled"): ("wake_words_enabled", _BOOL),
    ("preference_ai", "wake_words", "phrases"): ("wake_words", _LIST),
}

#: Backwards-compatible views of :data:`SETTINGS_VALUE_PATHS`.
SETTINGS_VALUE_KEYS: dict[str, str] = {
    path[0]: value_key for path, (value_key, _kind) in SETTINGS_VALUE_PATHS.items() if len(path) == 1
}
SETTINGS_NESTED_VALUE_KEYS: dict[tuple[str, ...], str] = {
    path: value_key for path, (value_key, _kind) in SETTINGS_VALUE_PATHS.items() if len(path) > 1
}

#: Settings events whose ``settings`` object is the device's complete
#: preference set (verified on firmware 2.8.0 for ``get-settings`` and
#: ``events/settings``). They replace the stored settings; the other settings
#: keys (``update-settings`` echoes, ``settings-updated``) carry only the
#: changed subset and are deep-merged.
FULL_SETTINGS_EVENT_KEYS = frozenset({"settings", "get_settings"})

#: Epoch values above this are milliseconds rather than seconds.

_MISSING = object()


class HarborCamera(HarborDevice):
    """Represents a Harbor camera device."""

    def __init__(self, config: HarborCameraConfig) -> None:
        """Initialize the camera device."""
        super().__init__(config.serial, "camera")
        self.config = config
        self._unexpected_enum_values: set[tuple[str, str]] = set()

        for event_key in DEFAULT_CAMERA_EVENT_KEYS:
            self._ensure_camera_event(event_key)

    def get_topics(self) -> list[str]:
        """Return topics that should be subscribed for this device."""

        return [
            f"cameras/{self.serial}/events/#",
            f"cameras/{self.serial}/responses/#",
        ]

    async def async_handle_connection_change(self, connected: bool) -> None:
        """Record a change in the MQTT connection to the camera.

        Matches ``HarborMQTTClient``'s ``on_connection_change`` signature so it
        can be passed straight through. A lost connection sets
        ``values["online"]`` to ``False`` and notifies update subscribers. A
        restored connection does not set it back to ``True``: only a message
        from the camera does that, since the transport being up does not prove
        the camera application is running.

        ``online`` is informational. Home Assistant (and similar consumers)
        should keep deriving availability from the MQTT connection state
        reported by ``on_connection_change``, which is debounced and does not
        depend on this device object being wired to the client.
        """
        if connected or self.state.values.get("online") is False:
            return
        self.state.values["online"] = False
        await self._emit_update()

    def _apply_event(self, event: HarborEvent) -> None:
        """Apply a Harbor event to camera state, including camera-only events."""
        if isinstance(event, SettingsUpdate) and _is_rejected(event.raw_payload):
            # A rejected update-settings reply only echoes current values; it
            # must not touch settings, controls, or shared state such as the
            # temperature or display name.
            self.state.last_seen = event.timestamp.astimezone(UTC)
            self.state.values["online"] = True
            _LOGGER.debug("Camera %s rejected a settings update: %s", self.serial, event.raw_payload)
            return
        super()._apply_event(event)
        try:
            self._apply_camera_specific_event(event)
        except Exception:
            # An exception escaping ``handle_message`` tears down the MQTT
            # connection, so a state bug must only cost this one message.
            _LOGGER.exception("Camera %s failed to apply event from topic %s", self.serial, event.topic)

        # Any message the camera publishes proves it is connected; only the
        # last-will ``down`` message (or a lost connection) marks it offline.
        if not isinstance(event, DeviceDownUpdate):
            self.state.values["online"] = True

    def _apply_camera_specific_event(self, event: HarborEvent) -> None:
        """Dispatch the camera-only handling for an event."""
        match event:
            case LocalLivekitHeartbeatUpdate(payload=payload, viewers=viewers):
                self._apply_local_livekit_heartbeat(payload, viewers)
            case SettingsUpdate(payload=payload):
                if _is_rejected(event.raw_payload):
                    # A rejected update-settings reply echoes the device's
                    # current values (not the attempted ones); treat it as
                    # informational and leave state to the full snapshots.
                    _LOGGER.debug(
                        "Camera %s rejected a settings update: %s",
                        self.serial,
                        event.raw_payload,
                    )
                    return
                self._apply_camera_settings(payload)
                self._apply_raw_settings_payload(
                    event.raw_payload, full_snapshot=event.event_key in FULL_SETTINGS_EVENT_KEYS
                )
            case ViewerJoinedUpdate(viewer=viewer):
                self._apply_viewer_joined(viewer)
            case ViewerLeftUpdate(viewer_id=viewer_id):
                self._apply_viewer_left(viewer_id)
            case CameraEventUpdate():
                # ``responses/<command>`` replies (save-moment, list-viewers,
                # ...) are not detections and must not create event entries.
                if not _is_response_topic(event.topic):
                    self._apply_camera_event(event)
                self._apply_device_status_event(event)

    def _apply_device_status_event(self, event: CameraEventUpdate) -> None:
        """Apply firmware-update, up/down, sleep-insight and mode events.

        All of these payload shapes are unverified (protocol doc / app
        decompile); every field is optional and a wrong type is dropped.
        """
        match event:
            case FirmwareUpdateUpdate(payload=payload, state=update_state, is_updating=is_updating):
                self._set_state_value("update_state", update_state)
                self._set_state_value("update_progress", payload.progress)
                self._set_state_value("update_reason", payload.reason)
                self._set_state_value("is_updating", is_updating)
            case DeviceUpUpdate(payload=payload):
                self._set_state_value("release_version", payload.release_version)
                self._set_state_value("local_ip_address", payload.local_ip_address)
                self._set_state_value("last_reboot_reason", payload.reboot_reason)
                self._set_state_value("last_reboot_type", payload.reboot_type)
                self._set_state_value("last_reboot_timestamp", payload.reboot_timestamp)
                # A reboot ends any update in progress unless the camera says
                # otherwise.
                raw_updating = _raw_is_updating(event.raw_payload)
                self.state.values["is_updating"] = raw_updating if raw_updating is not None else False
                if isinstance(payload.settings, Mapping):
                    self._replace_settings(payload.settings)
            case DeviceDownUpdate(payload=payload):
                self.state.values["online"] = False
                self._set_state_value("release_version", payload.release_version)
                self._set_state_value("last_down_reason", payload.reason)
            case SleepInsightsUpdate(payload=payload, reported_at=reported_at):
                self.state.sleep_insights = payload
                self.state.sleep_insights_updated = reported_at
            case OperatingModeChangedUpdate(operating_mode=operating_mode):
                if operating_mode is not None:
                    self._merge_settings({"preference_operating_mode": operating_mode})

    def _apply_raw_settings_payload(self, raw_payload: Any, *, full_snapshot: bool) -> None:
        """Store the raw ``settings`` object of an accepted settings payload.

        Reads the raw payload rather than the model so a partial echo (only
        the changed keys, possibly a nested fragment) is distinguishable from
        a key the model merely defaulted. A full snapshot replaces the stored
        settings; a partial echo is deep-merged into them.
        """
        if not isinstance(raw_payload, Mapping):
            return
        self._set_state_value("is_updating", _raw_is_updating(raw_payload))
        settings = raw_payload.get("settings")
        if not isinstance(settings, Mapping):
            return
        if full_snapshot:
            self._replace_settings(settings)
        else:
            self._merge_settings(settings)

    def _replace_settings(self, settings: Mapping[str, Any]) -> None:
        """Replace the stored settings with a full snapshot and refresh values."""
        fresh: dict[str, Any] = {}
        _deep_merge(fresh, settings)
        self.state.settings = fresh
        self._derive_settings_values()

    def _merge_settings(self, settings: Mapping[str, Any]) -> None:
        """Deep-merge a partial settings object and refresh values."""
        _deep_merge(self.state.settings, settings)
        self._derive_settings_values()

    def _derive_settings_values(self) -> None:
        """Project the stored settings into ``state.values``.

        Every projected key is written on each call, so a value removed by a
        full snapshot, set to ``null`` or sent with the wrong type reads as
        ``None`` instead of keeping a stale value. Lists are copied, so
        mutating ``state.values`` never changes ``state.settings``.
        """
        stored = self.state.settings
        for path, (value_key, kind) in SETTINGS_VALUE_PATHS.items():
            self.state.values[value_key] = _typed_value(_get_path(stored, path), kind)
        self.state.values["silence_alerts_until_dt"] = decode_silence_until(self.state.values["silence_alerts_until"])
        self._derive_detection_profile(stored.get("preference_anomaly_configs"))

    def _derive_detection_profile(self, anomaly_configs: Any) -> None:
        """Expose the active detection profile and its thresholds.

        Values come from the first rule of each kind in the active profile.
        A profile with no rule of a kind (the ``care`` profile ships empty)
        stores ``None`` rather than leaving the previous profile's value, and
        a missing or malformed ``preference_anomaly_configs`` clears them all.
        """
        active = anomaly_configs.get("active_config") if isinstance(anomaly_configs, Mapping) else None
        if not isinstance(anomaly_configs, Mapping) or not isinstance(active, str):
            for key in ("detection_profile", "motion_sensitivity", "sound_threshold_db", "sound_duration_seconds"):
                self.state.values[key] = None
            return
        self.state.values["detection_profile"] = active
        profile = anomaly_configs.get(active)
        profile = profile if isinstance(profile, Mapping) else {}
        motion_rule = _first_rule(profile.get("motion"), "motion_level")
        audio_rule = _first_rule(profile.get("audio"), "volume_decibels", "duration_seconds")
        self.state.values["motion_sensitivity"] = _typed_value(motion_rule.get("motion_level"), _STRING)
        self.state.values["sound_threshold_db"] = _typed_value(audio_rule.get("volume_decibels"), _NUMBER)
        self.state.values["sound_duration_seconds"] = _typed_value(audio_rule.get("duration_seconds"), _NUMBER)

    def _apply_camera_settings(self, payload: SettingsEvent) -> None:
        """Apply camera controls exposed by a settings payload.

        Night mode is two distinct values and both are surfaced:
        ``night_mode_preference`` is the ``auto``/``on``/``off`` setting a
        command writes and reads back, while ``night_mode`` is the runtime
        observation of whether IR is engaged right now — which the device
        flips on its own under the ``auto`` preference.
        """
        if payload.settings is not None:
            if payload.settings.preference_stream_paused is not None:
                self.state.values["camera_on"] = not payload.settings.preference_stream_paused
            if payload.settings.preference_video_flip is not None:
                self.state.values["video_flip"] = payload.settings.preference_video_flip
            if payload.settings.preference_video_has_clock_display is not None:
                self.state.values["clock_display"] = payload.settings.preference_video_has_clock_display
            if payload.settings.preference_video_night_mode is not None:
                self.state.values["night_mode_preference"] = self._normalize_enum_value(
                    "night_mode_preference",
                    payload.settings.preference_video_night_mode,
                    NIGHT_MODE_PREFERENCES,
                )
            if payload.settings.preference_temperature_scale is not None:
                self.state.values["temperature_scale"] = self._normalize_choice_value(
                    "temperature_scale",
                    payload.settings.preference_temperature_scale,
                    TEMPERATURE_SCALE_VALUES,
                )
        if payload.state is not None and payload.state.video_night_mode is not None:
            self.state.values["night_mode"] = payload.state.video_night_mode

    def _normalize_choice_value(
        self,
        field_name: str,
        value: str | None,
        known_values: frozenset[str],
    ) -> str | None:
        """Clamp a settings value to a known member, preserving its case.

        Used for preferences the device matches verbatim (``"F"``, not
        ``"f"``), so what a consumer reads back is exactly what it can write.
        Unlike :meth:`_normalize_enum_value` this never lowercases.
        """
        if value is None:
            return None
        if not value.strip():
            return None
        if value not in known_values:
            if (field_name, value) not in self._unexpected_enum_values:
                self._unexpected_enum_values.add((field_name, value))
                _LOGGER.warning(
                    "Camera %s reported unexpected %s value %r (known values: %s)",
                    self.serial,
                    field_name,
                    value,
                    sorted(known_values),
                )
            return UNKNOWN_ENUM_VALUE
        return value

    def _apply_local_livekit_heartbeat(
        self,
        payload,
        viewers: tuple[ViewerInfo, ...],
    ) -> None:
        """Apply a local LiveKit heartbeat payload."""
        self._set_state_value("bitrate", payload.bitrate)
        self._set_state_value("wifi_strength", payload.network_bars)
        self._set_state_value("camera_present", payload.camera_present)
        self._set_state_value(
            "speaker_state",
            self._normalize_enum_value("speaker_state", payload.speaker_state, SPEAKER_STATES),
        )
        self._set_state_value(
            "stream_quality",
            self._normalize_enum_value("stream_quality", payload.stream_quality, STREAM_QUALITIES),
        )
        self._set_state_value("app_start_time", payload.app_start_time)
        self._set_state_value("stream_start_time", payload.stream_start_time)

        self.state.viewers = {
            viewer.viewer_id: HarborViewer(
                viewer_id=viewer.viewer_id,
                identity=viewer.identity,
                client=viewer.client,
                is_local=viewer.is_local,
                role=viewer.role,
            )
            for viewer in viewers
        }
        self.state.values["num_viewers"] = len(self.state.viewers)

    def _normalize_enum_value(
        self,
        field_name: str,
        value: str | None,
        known_values: frozenset[str],
    ) -> str | None:
        """Normalize an enumerated device value to a known lowercase member.

        Returns ``None`` only when the device omitted the field. A value that
        does not match ``known_values`` is mapped to ``UNKNOWN_ENUM_VALUE`` so
        callers can rely on the result always being a member of the set.
        """
        if value is None:
            return None
        normalized = value.strip().lower()
        if not normalized:
            return None
        if normalized not in known_values:
            if (field_name, normalized) not in self._unexpected_enum_values:
                self._unexpected_enum_values.add((field_name, normalized))
                _LOGGER.warning(
                    "Camera %s reported unexpected %s value %r (known values: %s)",
                    self.serial,
                    field_name,
                    normalized,
                    sorted(known_values),
                )
            return UNKNOWN_ENUM_VALUE
        return normalized

    def _apply_viewer_joined(self, viewer: ViewerInfo | None) -> None:
        """Apply a viewer joined update."""
        if viewer is None:
            return

        self.state.viewers[viewer.viewer_id] = HarborViewer(
            viewer_id=viewer.viewer_id,
            identity=viewer.identity,
            client=viewer.client,
            is_local=viewer.is_local,
            role=viewer.role,
        )
        self.state.values["num_viewers"] = len(self.state.viewers)

    def _apply_viewer_left(self, viewer_id: str | None) -> None:
        """Apply a viewer left update."""
        if viewer_id is None:
            return

        self.state.viewers.pop(viewer_id, None)
        self.state.values["num_viewers"] = len(self.state.viewers)

    def _apply_camera_event(self, event: CameraEventUpdate) -> None:
        """Record a camera detection event.

        Detections are edge triggers with no cleared counterpart, so this only
        stamps when the event last fired.

        Earlier versions synthesized an ``is_on`` flag and held it open for a
        duration parsed from the payload. That never worked: the firmware
        reports ``"10s"``, which failed to parse and silently fell back to a
        fixed 5s, so a 10-second detection was reported as a 5-second one and
        every event looked identical. Holding the real value would not have
        helped either -- the window has already closed by the time the message
        is published.
        """
        event_state = self._ensure_camera_event(event.event_key, topic=event.topic)
        event_state.topic = event.topic
        event_state.last_seen = event.timestamp
        event_state.last_payload = event.raw_payload
        if event.event_key in DETECTION_EVENT_KEYS:
            # Overwrite even with None -- including for a payload that failed
            # to parse into the typed event -- so a stale snapshot is never
            # paired with a newer ``last_seen``.
            if isinstance(event, (MotionDetectedUpdate, NoiseDetectedUpdate, AudioClassificationUpdate)):
                fields: dict[str, Any] = {
                    "thumbnail": event.thumbnail,
                    "filename": event.filename,
                    "level": event.level,
                    "volume_decibels": event.volume_decibels,
                }
            else:
                fields = snapshot_fields(event.raw_payload)
            event_state.thumbnail = fields["thumbnail"]
            event_state.filename = fields["filename"]
            event_state.level = fields["level"]
            event_state.volume_decibels = fields["volume_decibels"]
            event_state.classification = (
                event.classification
                if isinstance(event, AudioClassificationUpdate)
                else (_classification_from(event.raw_payload) if event.event_key == "audio_classification" else None)
            )

        _LOGGER.debug(
            "Camera %s received event on topic %s: %s",
            self.serial,
            event.topic,
            event.raw_payload,
        )

    def _ensure_camera_event(
        self,
        event_key: str,
        *,
        topic: str | None = None,
    ) -> HarborEventState:
        """Ensure an event state exists for the camera."""
        if existing := self.state.events.get(event_key):
            if topic is not None:
                existing.topic = topic
            return existing

        event_state = HarborEventState(
            key=event_key,
            topic=topic or event_key.replace("_", "-"),
            friendly_name=_event_name_from_key(event_key),
        )
        self.state.events[event_key] = event_state
        return event_state


def _deep_merge(target: dict[str, Any], update: Mapping[str, Any], depth: int = 0) -> None:
    """Merge ``update`` into ``target`` in place, recursing into mappings.

    Mirrors the device: nested objects merge key by key, while lists and
    scalars replace the stored value wholesale. Everything stored is a copy,
    so neither the caller's payload nor ``target`` aliases the other. Values
    nested deeper than :data:`~harbor.events.MAX_PAYLOAD_DEPTH` are dropped.
    """
    for key, value in update.items():
        if isinstance(value, Mapping):
            if depth + 1 >= MAX_PAYLOAD_DEPTH:
                _LOGGER.debug("Dropping settings value %r nested too deeply", key)
                continue
            existing = target.get(key)
            if not isinstance(existing, dict):
                existing = {}
                target[key] = existing
            _deep_merge(existing, value, depth + 1)
        elif isinstance(value, list):
            copied = _copy_json(value, depth + 1)
            if copied is _MISSING:
                _LOGGER.debug("Dropping settings value %r nested too deeply", key)
                continue
            target[key] = copied
        else:
            target[key] = value


def _copy_json(value: Any, depth: int = 0) -> Any:
    """Deep-copy JSON-like containers, or ``_MISSING`` if nested too deeply."""
    if isinstance(value, (Mapping, list)) and depth >= MAX_PAYLOAD_DEPTH:
        return _MISSING
    if isinstance(value, Mapping):
        copied_map: dict[Any, Any] = {}
        for key, item in value.items():
            copied = _copy_json(item, depth + 1)
            if copied is _MISSING:
                return _MISSING
            copied_map[key] = copied
        return copied_map
    if isinstance(value, list):
        copied_list: list[Any] = []
        for item in value:
            copied = _copy_json(item, depth + 1)
            if copied is _MISSING:
                return _MISSING
            copied_list.append(copied)
        return copied_list
    return value


def _typed_value(value: Any, kind: str) -> Any:
    """Return ``value`` (copied, for lists) if it has the expected type, else ``None``."""
    if kind == _NUMBER:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
        try:
            return value if math.isfinite(value) else None
        except OverflowError:
            return None
    if kind == _STRING:
        return value if isinstance(value, str) else None
    if kind == _BOOL:
        return value if isinstance(value, bool) else None
    if kind == _LIST:
        if not isinstance(value, list):
            return None
        copied = _copy_json(value)
        return None if copied is _MISSING else copied
    return None


def _is_rejected(raw_payload: Any) -> bool:
    """Return whether a settings payload carries a non-``OK`` status."""
    if not isinstance(raw_payload, Mapping):
        return False
    status = raw_payload.get("status")
    return status is not None and str(status).strip().upper() != "OK"


def _is_response_topic(topic: str) -> bool:
    """Return whether ``topic`` is a ``<root>/<serial>/responses/...`` reply."""
    parts = topic.split("/")
    return len(parts) >= 3 and parts[2] == "responses"


def _get_path(data: Mapping[str, Any], path: tuple[str, ...]) -> Any:
    """Return a nested value, or ``_MISSING`` when any step is absent."""
    current: Any = data
    for key in path:
        if not isinstance(current, Mapping) or key not in current:
            return _MISSING
        current = current[key]
    return current


def _first_rule(rules: Any, *keys: str) -> Mapping[str, Any]:
    """Return the first rule mapping carrying any of ``keys``, else ``{}``."""
    if not isinstance(rules, list):
        return {}
    for rule in rules:
        if isinstance(rule, Mapping) and any(key in rule for key in keys):
            return rule
    return {}


def _raw_is_updating(raw_payload: Any) -> bool | None:
    """Read the top-level ``isUpdating`` / ``is_updating`` flag."""
    if not isinstance(raw_payload, Mapping):
        return None
    for key in ("isUpdating", "is_updating"):
        value = raw_payload.get(key)
        if isinstance(value, bool):
            return value
    return None


def _event_name_from_key(event_key: str) -> str:
    """Return a user-facing event name for an event key."""
    if event_key == "motion_detection":
        return "Motion detected"
    if event_key == "noise_detection":
        return "Noise detected"
    if event_key == "audio_classification":
        return "Cry detected"

    words = event_key.replace("_", " ").strip()
    return words[:1].upper() + words[1:] if words else event_key


def _classification_from(payload: Any) -> str | None:
    """Return a string ``classification`` from a raw payload, if present."""
    if isinstance(payload, Mapping):
        value = payload.get("classification")
        if isinstance(value, str):
            return value
    return None
