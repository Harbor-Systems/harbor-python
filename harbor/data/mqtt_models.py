from __future__ import annotations

import copy
import logging
import re
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

_LOGGER = logging.getLogger(__name__)


class HarborMQTTPayload(BaseModel):
    """Base model for Harbor MQTT payloads."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)


class LocalLivekitHeartbeatEvent(HarborMQTTPayload):
    """Payload for a local LiveKit heartbeat."""

    app_start_time: str | None = None
    app_version: str | None = None
    bitrate: float | None = None
    camera_present: bool | None = None
    camera_state: str | None = None
    is_healthy: dict[str, Any] = Field(default_factory=dict)
    network_bars: int | None = None
    os_version: str | None = None
    receiver_present: bool | None = None
    speaker_state: str | None = None
    stream_quality: str | None = None
    stream_start_time: str | None = None
    viewers_by_identity: dict[str, Any] = Field(default_factory=dict)
    viewers_by_identity_full: dict[str, Any] = Field(default_factory=dict)


class HeartbeatEvent(HarborMQTTPayload):
    """Payload for a device heartbeat."""

    app_version: str | None = None
    efuse_voltage: int | None = None
    image_sensor_temperature: float | None = None
    ntc_adc_voltage: int | None = None
    ntc_temperature: float | None = None
    os_version: str | None = None
    raw_temperature: float | None = None
    sensor_temperature: float | None = None
    temperature: float | None = None


class Settings(HarborMQTTPayload):
    """Camera settings included with a settings event.

    These are the writable *preferences*. Send changes with the
    ``update-settings`` command; do not confuse them with the device-driven
    runtime values in :class:`SettingsState`.
    """

    log_level: str | None = None
    preference_ai: dict[str, Any] = Field(default_factory=dict)
    preference_anomaly_configs: dict[str, Any] = Field(default_factory=dict)
    #: Firmware type ``number``: an integral float must still parse.
    preference_anomaly_throttle_duration_seconds: int | float | None = None
    preference_auto_pinning: bool | None = None
    preference_connection_band: str | None = None
    preference_connection_bssid: str | None = None
    preference_display_name: str | None = None
    #: Firmware type ``number``: an integral float must still parse.
    preference_moment_length: int | float | None = None
    preference_no_alert_windows: list[Any] = Field(default_factory=list)
    preference_operating_mode: str | None = None
    preference_scheduled_reboot: str | None = None
    #: Nullable number per the firmware schema (epoch timestamp; seconds vs
    #: milliseconds unverified). Typed as a number so a set value still parses.
    preference_silence_alerting_until: int | float | None = None
    preference_stream_config: dict[str, Any] = Field(default_factory=dict)
    preference_stream_paused: bool | None = None
    preference_temperature_calibration_offset: float | None = None
    preference_temperature_scale: str | None = None
    #: Firmware type ``number``: an integral float must still parse.
    preference_video_brightness_low_light: int | float | None = None
    preference_video_clock_display_tz_abbrev: str | None = None
    preference_video_clock_display_tz_offset: int | None = None
    preference_video_flip: bool | None = None
    preference_video_has_clock_display: bool | None = None
    #: Firmware type ``number``: an integral float must still parse.
    preference_video_ir_brightness: int | float | None = None
    #: Night-mode *preference*: one of ``"auto"``, ``"on"`` or ``"off"``
    #: (default ``"auto"``). This is what ``update-settings`` writes.
    preference_video_night_mode: str | None = None


class SettingsState(HarborMQTTPayload):
    """Runtime state attached to a settings event.

    Read-only observations owned by the device. Nothing here can be written;
    use :class:`Settings` for that.
    """

    application_state: int | None = None
    network_bars: int | None = None
    stream_state: int | None = None
    temperature: float | None = None
    #: Whether IR night vision is engaged *right now*. Device-driven: under
    #: the ``"auto"`` preference it flips on its own as light levels change,
    #: so it reflects the camera, not the last command sent.
    video_night_mode: bool | None = None
    volume_baseline_current: float | None = None
    volume_baseline_reference: float | None = None
    volume_threshold_effective: float | None = None


class SettingsEvent(HarborMQTTPayload):
    """Payload for a settings event."""

    client: str | None = None
    errors: list[Any] = Field(default_factory=list)
    is_updating: bool | None = Field(default=None, alias="isUpdating")
    seq: str | None = None
    settings: Settings | None = None
    state: SettingsState | None = None
    status: str | None = None
    triggered_by: str | None = Field(default=None, alias="triggeredBy")
    updated: dict[str, Any] = Field(default_factory=dict)


class GetCameraSettingsRequest(HarborMQTTPayload):
    """Payload for the get-settings camera command."""

    seq: str
    client: str
    triggered_by: str = Field(alias="triggeredBy")


class UpdateCameraSettingsRequest(HarborMQTTPayload):
    """Payload for the update-settings camera command.

    ``settings`` carries only the preference keys being changed; the camera
    merges them into its existing configuration and echoes back the applied
    subset.
    """

    seq: str
    settings: dict[str, Any]
    client: str
    triggered_by: str = Field(alias="triggeredBy")


class ViewerJoinedEvent(HarborMQTTPayload):
    """Payload for a viewer joined event."""

    client: str | None = None
    identity: str | None = None
    is_local: bool | None = None
    role: str | None = None
    viewer_id: str | None = None


class ViewerLeftEvent(HarborMQTTPayload):
    """Payload for a viewer left event."""

    client: str | None = None
    identity: str | None = None
    is_local: bool | None = None
    role: str | None = None
    viewer_id: str | None = None


class MotionDetectedEvent(HarborMQTTPayload):
    """Payload for a ``motion-detected`` event.

    Keys arrive in snake_case. ``duration`` is a unit-suffixed string such as
    ``"10s"`` -- never parse it as a bare number, and never treat it as a hold
    time; see :class:`NoiseDetectedEvent` for why.
    """

    active_config: str | None = None
    duration: str | None = None
    file_duration: str | None = None
    filename: str | None = None
    level: str | None = None
    sensitivity: str | None = None
    threshold: str | None = None
    thumbnail: str | None = None
    timestamp: str | None = None


class NoiseDetectedEvent(HarborMQTTPayload):
    """Payload for a ``sound-anomaly-detected`` event.

    The firmware topic calls this a sound anomaly; the app presents it as an
    alert for "sudden, loud sounds" and "sustained noises", hence the noise
    naming used here.

    Field set verified against a live camera. The audio fields are dB strings
    (``"-36.401137dB"``) and pair with the ``volume_baseline_current`` /
    ``volume_baseline_reference`` / ``volume_threshold_effective`` values on
    :class:`SettingsState`.

    ``duration`` is a unit-suffixed string (``"10s"``) that matches
    ``file_duration``, the length of the recorded clip named by ``filename``.
    It describes a detection window that has already closed by the time this
    message is published, so it must not be used to decide how long the
    detection "stays on" -- the camera never publishes a cleared counterpart at
    all.
    """

    active_config: str | None = None
    baseline: str | None = None
    baseline_reference: str | None = None
    duration: str | None = None
    file_duration: str | None = None
    filename: str | None = None
    level: str | None = None
    sensitivity: str | None = None
    threshold: str | None = None
    thumbnail: str | None = None
    timestamp: str | None = None
    user_offset: str | None = None


class AudioClassificationEvent(HarborMQTTPayload):
    """Payload for an ``audio-classification`` event (cry detection).

    Captured from a live camera (firmware 2.8.1) when the on-device audio
    classifier recognised crying::

        {"active_config": "primary", "classification": "cry", "labels": ["cry"],
         "anomaly": {"level": "-23.02dB", "threshold": "-50.0dB", "duration": "1s", ...},
         "duration": "30.000000s", "file_duration": "30.000000s",
         "filename": "audio-class-cry-<ts>.mp4", "thumbnail": "audio-class-cry-<ts>.jpeg",
         "sensitivity": "0", "timestamp": "2026-11-29T18:51:23.473523622Z"}

    Like the other detections it is an edge trigger with no cleared
    counterpart. The ``labels`` the classifier listens for come from
    ``preference_ai.audio_classification.labels``.
    """

    active_config: str | None = None
    anomaly: dict[str, Any] | None = None
    classification: str | None = None
    duration: str | None = None
    file_duration: str | None = None
    filename: str | None = None
    labels: list[str] | None = None
    sensitivity: str | None = None
    thumbnail: str | None = None
    timestamp: str | None = None


#: ``HH:MM`` in 24-hour time, e.g. ``"07:30"`` or ``"22:00"``.
_HH_MM_PATTERN = re.compile(r"^(?:[01]\d|2[0-3]):[0-5]\d$")


class AlertWindow(HarborMQTTPayload):
    """One entry of ``preference_no_alert_windows``: a daily no-alert period.

    The firmware schema requires all three of ``enabled`` (bool), ``start``
    and ``end`` (strings), with defaults ``"22:00"``/``"07:00"``. The firmware
    does not validate the string format itself; ``"HH:MM"`` 24-hour is
    enforced here, inferred from those defaults. Whether the times are local
    is unverified. A window whose ``end`` is earlier than its ``start``
    crosses midnight and is accepted.

    Unknown keys are refused (``extra="forbid"``): the firmware schema lists
    exactly these three, so a typo such as ``"stop"`` is an error rather than
    a silently ignored key. ``start == end`` is refused as ambiguous (empty
    or all-day).
    """

    model_config = ConfigDict(extra="forbid")

    #: Strict so ``1``/``"true"`` are refused rather than coerced; the
    #: firmware types booleans strictly.
    enabled: bool = Field(strict=True)
    start: str
    end: str

    @field_validator("start", "end")
    @classmethod
    def _validate_hh_mm(cls, value: str) -> str:
        if not _HH_MM_PATTERN.match(value):
            raise ValueError(f"must be 24-hour 'HH:MM', got {value!r}")
        return value

    @model_validator(mode="after")
    def _validate_non_empty(self) -> AlertWindow:
        if self.start == self.end:
            raise ValueError(f"start and end must differ, got {self.start!r} for both")
        return self


#: Top-level :class:`SettingsEvent` fields whose values are nested models; a
#: bad value inside them is dropped one level down rather than wholesale.
_NESTED_SETTINGS_FIELDS = ("settings", "state")
#: Upper bound on drop-and-retry rounds, so a pathological payload terminates.
_MAX_LENIENT_RETRIES = 32


def validate_settings_event(payload: Any) -> SettingsEvent:
    """Validate a settings payload, dropping fields of an unexpected type.

    Firmware updates can change a field's type; one mistyped field must not
    make the whole payload unreadable. Each field named by a
    :class:`~pydantic.ValidationError` is removed (inside ``settings`` or
    ``state`` when the error is there) and validation is retried. Dropped
    fields are logged as warnings and read back as their defaults.

    Raises :class:`~pydantic.ValidationError` only if ``payload`` cannot be
    repaired this way, e.g. it is not an object at all.
    """
    try:
        return SettingsEvent.model_validate(payload)
    except ValidationError as err:
        if not isinstance(payload, dict):
            raise
        last_error = err

    data = copy.deepcopy(payload)
    for _ in range(_MAX_LENIENT_RETRIES):
        dropped = False
        for error in last_error.errors():
            dropped |= _drop_error_location(data, error["loc"])
        if not dropped:
            break
        try:
            return SettingsEvent.model_validate(data)
        except ValidationError as err:
            last_error = err
    raise last_error


def _drop_error_location(data: dict[str, Any], loc: tuple[int | str, ...]) -> bool:
    """Remove the field a validation error points at; return whether one was removed."""
    if not loc:
        return False
    container: Any = data
    key: int | str = loc[0]
    if isinstance(key, str) and key in _NESTED_SETTINGS_FIELDS and len(loc) > 1 and isinstance(data.get(key), dict):
        container = data[key]
        key = loc[1]
    if not isinstance(container, dict) or key not in container:
        return False
    _LOGGER.warning(
        "Harbor: dropping settings field %s with unexpected value %r",
        f"{loc[0]}.{key}" if container is not data else key,
        container[key],
    )
    del container[key]
    return True
