from __future__ import annotations

import asyncio
import json
import logging
import math
from collections import defaultdict
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Literal, TypeVar, cast, overload

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, ValidationError, field_validator

from .data.mqtt_models import (
    AudioClassificationEvent,
    HeartbeatEvent,
    LocalLivekitHeartbeatEvent,
    MotionDetectedEvent,
    NoiseDetectedEvent,
    SettingsEvent,
    ViewerJoinedEvent,
    ViewerLeftEvent,
)

_LOGGER = logging.getLogger(__name__)

HarborSourceType = Literal["camera", "monitor"]


class EventType(StrEnum):
    """Normalized Harbor event types."""

    HEARTBEAT = "heartbeat"
    LOCAL_LIVEKIT_HEARTBEAT = "local_livekit_heartbeat"
    VIEWER_JOINED = "viewer_joined"
    VIEWER_LEFT = "viewer_left"
    SETTINGS = "settings"
    MOTION_DETECTION = "motion_detection"
    NOISE_DETECTION = "noise_detection"
    AUDIO_CLASSIFICATION = "audio_classification"
    CAMERA_EVENT = "camera_event"
    FIRMWARE_UPDATE = "firmware_update"
    DEVICE_UP = "device_up"
    DEVICE_DOWN = "device_down"
    SLEEP_INSIGHTS = "sleep_insights"
    OPERATING_MODE_CHANGED = "operating_mode_changed"
    RAW = "raw"


class _LenientPayload(BaseModel):
    """Base for event payloads whose schema is only partly known.

    Every field is optional and unknown fields are kept (``model_extra``), so a
    firmware that adds or drops keys still validates.
    """

    model_config = ConfigDict(extra="allow", populate_by_name=True)


def _lenient_str(value: Any) -> str | None:
    """Coerce a scalar into a string, dropping containers and blanks."""

    if value is None or isinstance(value, (dict, list, tuple, set)):
        return None
    if isinstance(value, bool):
        return str(value).lower()
    text = str(value).strip()
    return text or None


def _lenient_float(value: Any) -> float | None:
    """Coerce a number or numeric string (``"45"``, ``"45%"``, ``"-36.4dB"``).

    Returns ``None`` for anything that is not a finite number: ``nan``/``inf``
    (as floats or strings) and ints too large for a float are all dropped.
    """

    if value is None or isinstance(value, bool):
        return None
    try:
        if isinstance(value, (int, float)):
            result = float(value)
        elif isinstance(value, str):
            text = value.strip().lower().removesuffix("%").removesuffix("db").strip()
            result = float(text)
        else:
            return None
    except (ValueError, OverflowError):
        return None
    return result if math.isfinite(result) else None


class FirmwareUpdateEvent(_LenientPayload):
    """Payload for ``events/update-event`` and ``events/device-update-*``.

    Unverified: the shape ``{state, progress, reason}`` comes from the
    protocol doc and the ``device-update-*`` names from the app decompile;
    neither has been captured from a device. The value set of ``state`` is not
    known, so it is kept as a free-form string.
    """

    state: str | None = None
    progress: float | None = None
    reason: str | None = None

    @field_validator("state", "reason", mode="before")
    @classmethod
    def _coerce_str(cls, value: Any) -> str | None:
        return _lenient_str(value)

    @field_validator("progress", mode="before")
    @classmethod
    def _coerce_progress(cls, value: Any) -> float | None:
        return _lenient_float(value)


class DeviceUpEvent(_LenientPayload):
    """Payload for ``events/up``, published when the camera comes online.

    Unverified: field set taken from the protocol doc, not a capture.
    """

    os_version: str | None = None
    app_version: str | None = None
    release_version: str | None = None
    golden_image_crc32: str | None = None
    local_ip_address: str | None = None
    reboot_type: str | None = None
    reboot_reason: str | None = None
    reboot_timestamp: Any = None
    settings: dict[str, Any] | None = None
    state: dict[str, Any] | None = None

    @field_validator(
        "os_version",
        "app_version",
        "release_version",
        "golden_image_crc32",
        "local_ip_address",
        "reboot_type",
        "reboot_reason",
        mode="before",
    )
    @classmethod
    def _coerce_str(cls, value: Any) -> str | None:
        return _lenient_str(value)

    @field_validator("settings", "state", mode="before")
    @classmethod
    def _coerce_mapping(cls, value: Any) -> dict[str, Any] | None:
        return dict(value) if isinstance(value, Mapping) else None


class DeviceDownEvent(_LenientPayload):
    """Payload for ``events/down``: the MQTT last will / graceful shutdown.

    Unverified: field set taken from the protocol doc, not a capture.
    """

    reason: str | None = None
    os_version: str | None = None
    app_version: str | None = None
    release_version: str | None = None

    @field_validator("reason", "os_version", "app_version", "release_version", mode="before")
    @classmethod
    def _coerce_str(cls, value: Any) -> str | None:
        return _lenient_str(value)


class OperatingModeChangedEvent(_LenientPayload):
    """Payload for ``events/operating-mode-changed``.

    Unverified: the payload shape has never been captured, so the mode is read
    from whichever of the plausible keys is present (or a bare string).
    """

    operating_mode: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "operating_mode",
            "preference_operating_mode",
            "mode",
            "new_mode",
            "operatingMode",
        ),
    )

    @field_validator("operating_mode", mode="before")
    @classmethod
    def _coerce_str(cls, value: Any) -> str | None:
        return _lenient_str(value)


@dataclass(slots=True, frozen=True, kw_only=True)
class ViewerInfo:
    """Normalized viewer data derived from Harbor payloads."""

    viewer_id: str
    identity: str | None = None
    client: str | None = None
    is_local: bool | None = None
    role: str | None = None


@dataclass(slots=True, frozen=True, kw_only=True)
class HarborEvent:
    """Base Harbor event emitted to subscribers."""

    source_sn: str
    source_type: HarborSourceType
    topic: str
    event_key: str
    timestamp: datetime
    raw_payload: Any
    app_version: str | None = None
    os_version: str | None = None
    display_name: str | None = None
    event_type: EventType = field(init=False, default=EventType.RAW)


@dataclass(slots=True, frozen=True, kw_only=True)
class RawEventUpdate(HarborEvent):
    """A topic that could be parsed but did not match a typed payload."""

    payload: Any


@dataclass(slots=True, frozen=True, kw_only=True)
class HeartbeatUpdate(HarborEvent):
    """A typed heartbeat update."""

    payload: HeartbeatEvent
    event_type: EventType = field(init=False, default=EventType.HEARTBEAT)


@dataclass(slots=True, frozen=True, kw_only=True)
class LocalLivekitHeartbeatUpdate(HarborEvent):
    """A typed local LiveKit heartbeat update."""

    payload: LocalLivekitHeartbeatEvent
    viewers: tuple[ViewerInfo, ...]
    event_type: EventType = field(init=False, default=EventType.LOCAL_LIVEKIT_HEARTBEAT)


@dataclass(slots=True, frozen=True, kw_only=True)
class ViewerJoinedUpdate(HarborEvent):
    """A typed viewer joined update."""

    payload: ViewerJoinedEvent
    viewer: ViewerInfo | None
    event_type: EventType = field(init=False, default=EventType.VIEWER_JOINED)


@dataclass(slots=True, frozen=True, kw_only=True)
class ViewerLeftUpdate(HarborEvent):
    """A typed viewer left update."""

    payload: ViewerLeftEvent
    viewer_id: str | None
    event_type: EventType = field(init=False, default=EventType.VIEWER_LEFT)


@dataclass(slots=True, frozen=True, kw_only=True)
class SettingsUpdate(HarborEvent):
    """A typed settings update."""

    payload: SettingsEvent
    event_type: EventType = field(init=False, default=EventType.SETTINGS)


@dataclass(slots=True, frozen=True, kw_only=True)
class CameraEventUpdate(HarborEvent):
    """A camera detection event.

    These are edge triggers. The camera never publishes a matching "cleared"
    message, so this update carries no duration or on/off state -- ``timestamp``
    is the whole signal.
    """

    payload: Any
    event_type: EventType = field(init=False, default=EventType.CAMERA_EVENT)


@dataclass(slots=True, frozen=True, kw_only=True)
class MotionDetectedUpdate(CameraEventUpdate):
    """A typed ``motion-detected`` update.

    ``thumbnail`` and ``filename`` name the snapshot and clip the camera
    recorded. How to fetch them is not known; they are surfaced verbatim.
    The motion field set is unverified (only the noise payload was captured).
    """

    payload: MotionDetectedEvent
    thumbnail: str | None = None
    filename: str | None = None
    level: str | None = None
    volume_decibels: float | None = None
    event_type: EventType = field(init=False, default=EventType.MOTION_DETECTION)


@dataclass(slots=True, frozen=True, kw_only=True)
class NoiseDetectedUpdate(CameraEventUpdate):
    """A typed ``sound-anomaly-detected`` update.

    ``volume_decibels`` is the measured level as a float, taken from a
    ``volumeDecibels``/``volume_decibels`` field when present, otherwise parsed
    from the ``level`` dB string (``"-36.401137dB"``). ``volumeDecibels`` is
    unverified (app decompile); the ``level`` string is from a real capture.
    """

    payload: NoiseDetectedEvent
    thumbnail: str | None = None
    filename: str | None = None
    level: str | None = None
    volume_decibels: float | None = None
    event_type: EventType = field(init=False, default=EventType.NOISE_DETECTION)


@dataclass(slots=True, frozen=True, kw_only=True)
class AudioClassificationUpdate(CameraEventUpdate):
    """A typed ``audio-classification`` update: the classifier heard e.g. crying.

    ``classification`` is the recognised label (``"cry"`` in the real
    capture). ``level`` and ``volume_decibels`` come from the nested
    ``anomaly`` object that triggered the classifier.

    .. note::
       Cry detection needs a Harbor subscription. Without one the camera does not
       emit these events, even when ``preference_ai`` shows the feature enabled.
    """

    payload: AudioClassificationEvent
    classification: str | None = None
    labels: tuple[str, ...] = ()
    thumbnail: str | None = None
    filename: str | None = None
    level: str | None = None
    volume_decibels: float | None = None
    event_type: EventType = field(init=False, default=EventType.AUDIO_CLASSIFICATION)


@dataclass(slots=True, frozen=True, kw_only=True)
class FirmwareUpdateUpdate(CameraEventUpdate):
    """A firmware update status event (``update-event`` / ``device-update-*``).

    ``state`` is normalized: lowercased, ``-`` folded to ``_`` and a
    ``device_update_`` prefix stripped, so ``device-update-started`` becomes
    ``started``. ``is_updating`` is ``None`` when the state is not recognized.
    """

    payload: FirmwareUpdateEvent
    state: str | None = None
    is_updating: bool | None = None
    event_type: EventType = field(init=False, default=EventType.FIRMWARE_UPDATE)


@dataclass(slots=True, frozen=True, kw_only=True)
class DeviceUpUpdate(CameraEventUpdate):
    """The camera came online (``events/up``)."""

    payload: DeviceUpEvent
    event_type: EventType = field(init=False, default=EventType.DEVICE_UP)


@dataclass(slots=True, frozen=True, kw_only=True)
class DeviceDownUpdate(CameraEventUpdate):
    """The camera went offline (``events/down``, the MQTT last will)."""

    payload: DeviceDownEvent
    event_type: EventType = field(init=False, default=EventType.DEVICE_DOWN)


@dataclass(slots=True, frozen=True, kw_only=True)
class SleepInsightsUpdate(CameraEventUpdate):
    """A completed sleep-insights inference (``events/sleep-insights``).

    Unverified: the payload schema is unknown, so it is kept as an untyped
    mapping. A
    non-object payload is wrapped as ``{"value": payload}``. ``reported_at`` is
    the payload's own ``timestamp`` when it parses, else the receive time.

    .. note::
       Sleep insights need a Harbor subscription. Without one the camera does not
       emit these events, even when ``preference_ai`` shows the feature enabled.
    """

    payload: dict[str, Any]
    reported_at: datetime
    event_type: EventType = field(init=False, default=EventType.SLEEP_INSIGHTS)


@dataclass(slots=True, frozen=True, kw_only=True)
class OperatingModeChangedUpdate(CameraEventUpdate):
    """The camera's operating mode changed (``events/operating-mode-changed``)."""

    payload: OperatingModeChangedEvent
    operating_mode: str | None = None
    event_type: EventType = field(init=False, default=EventType.OPERATING_MODE_CHANGED)


EVENT_MESSAGE_MAP: dict[type[BaseModel], type[HarborEvent]] = {
    HeartbeatEvent: HeartbeatUpdate,
    LocalLivekitHeartbeatEvent: LocalLivekitHeartbeatUpdate,
    ViewerJoinedEvent: ViewerJoinedUpdate,
    ViewerLeftEvent: ViewerLeftUpdate,
    SettingsEvent: SettingsUpdate,
    MotionDetectedEvent: MotionDetectedUpdate,
    NoiseDetectedEvent: NoiseDetectedUpdate,
    AudioClassificationEvent: AudioClassificationUpdate,
    FirmwareUpdateEvent: FirmwareUpdateUpdate,
    DeviceUpEvent: DeviceUpUpdate,
    DeviceDownEvent: DeviceDownUpdate,
    OperatingModeChangedEvent: OperatingModeChangedUpdate,
}


CallbackType = Callable[[HarborEvent], Any]
EventT = TypeVar("EventT", bound=HarborEvent)


#: Detection topics the camera actually publishes, mapped to their event key.
#: ``sound-anomaly-detected`` is the volume-based noise detector (the app calls
#: it "sudden, loud sounds" / "sustained noises", hence ``noise_detection``).
#: ``audio-classification`` is the separate on-device classifier; on firmware
#: 2.8.1 it fires with ``classification: "cry"`` (captured live). There is no
#: ``cry-detected`` topic.
DETECTION_TOPIC_EVENT_KEYS = {
    "motion_detected": "motion_detection",
    "sound_anomaly_detected": "noise_detection",
    "audio_classification": "audio_classification",
}


#: Event keys that carry a settings payload. ``update_settings`` is the
#: ``responses/update-settings`` echo, which holds only the applied subset;
#: ``settings_updated`` is an app-decompile name. Both shapes are unverified.
SETTINGS_EVENT_KEYS = frozenset({"settings", "get_settings", "update_settings", "settings_updated"})

#: Firmware update event keys. ``update_event`` is the documented
#: ``events/update-event`` topic; the ``device_update_*`` names come from the app
#: and imply a state when the payload has none.
FIRMWARE_UPDATE_EVENT_KEYS: dict[str, str | None] = {
    "update_event": None,
    "device_update_started": "started",
    "device_update_succeeded": "succeeded",
    "device_update_failed": "failed",
}

#: Firmware update topics that end an update whatever their payload says.
FIRMWARE_UPDATE_TERMINAL_EVENT_KEYS = frozenset({"device_update_succeeded", "device_update_failed"})

#: Detection event keys whose state carries snapshot fields.
DETECTION_EVENT_KEYS = frozenset(DETECTION_TOPIC_EVENT_KEYS.values())

#: Nesting depth beyond which payload containers are not walked. Real
#: settings objects are about five levels deep; the cap keeps a hostile or
#: corrupt payload from exhausting the stack.
MAX_PAYLOAD_DEPTH = 32

#: Normalized firmware update states, split by whether an update is running.
FIRMWARE_UPDATE_ACTIVE_STATES = frozenset(
    {
        "started",
        "start",
        "in_progress",
        "progress",
        "updating",
        "downloading",
        "downloaded",
        "installing",
        "applying",
        "verifying",
        "rebooting",
        "pending",
    }
)
FIRMWARE_UPDATE_IDLE_STATES = frozenset(
    {
        "succeeded",
        "success",
        "successful",
        "finished",
        "completed",
        "complete",
        "done",
        "failed",
        "failure",
        "error",
        "cancelled",
        "canceled",
        "aborted",
        "idle",
        "none",
    }
)

#: Camera ``events/...`` topic segments this library understands. The camera
#: subscribes with ``events/#`` so all of these are covered; the list documents
#: (and tests pin) the set.
CAMERA_EVENT_TOPICS = (
    "heartbeat",
    "local-livekit-heartbeat",
    "up",
    "down",
    "settings",
    "motion-detected",
    "sound-anomaly-detected",
    "audio-classification",
    "operating-mode-changed",
    "stream-status-updated",
    "sleep-insights",
    "update-event",
    "device-update-started",
    "device-update-succeeded",
    "device-update-failed",
    "viewer-joined",
    "viewer-left",
)


def normalize_update_state(state: str | None) -> str | None:
    """Normalize a firmware update state (``device-update-started`` -> ``started``)."""

    if state is None:
        return None
    normalized = state.strip().lower().replace("-", "_").replace(" ", "_")
    for prefix in ("device_update_", "update_"):
        if normalized.startswith(prefix) and len(normalized) > len(prefix):
            normalized = normalized[len(prefix) :]
            break
    return normalized or None


def update_state_is_active(state: str | None, progress: float | None = None) -> bool | None:
    """Return whether an update is running, or ``None`` if it cannot be told."""

    if state in FIRMWARE_UPDATE_ACTIVE_STATES:
        return True
    if state in FIRMWARE_UPDATE_IDLE_STATES:
        return False
    if state is None and progress is not None and 0 < progress < 100:
        return True
    return None


def event_key_from_topic(event_name: str) -> str:
    """Normalize an event topic segment into a stable key."""

    event_key = event_name.strip().replace("-", "_")
    return DETECTION_TOPIC_EVENT_KEYS.get(event_key, event_key)


def parse_payload(payload: Any) -> Any:
    """Decode JSON payloads when they arrive as strings."""

    if isinstance(payload, str):
        try:
            return json.loads(payload)
        except (ValueError, RecursionError):
            # JSONDecodeError is a ValueError; a plain ValueError also comes
            # from integers longer than Python's int-string limit.
            return payload
    return payload


def parse_topic(
    topic: str,
) -> tuple[HarborSourceType | None, str | None, str | None]:
    """Parse a Harbor MQTT topic into source type, serial, and event key."""

    parts = topic.split("/")
    if len(parts) < 4:
        return None, None, None

    root, serial, event_root, *rest = parts
    if event_root not in {"events", "responses"} or not rest:
        return None, None, None

    if root == "cameras":
        return "camera", serial, event_key_from_topic(rest[-1])

    if root == "monitors":
        return "monitor", serial, event_key_from_topic(rest[-1])

    return None, None, None


def parse_message(
    topic: str,
    payload: Any,
    *,
    timestamp: datetime | None = None,
) -> HarborEvent | None:
    """Parse a raw Harbor MQTT message into a typed Harbor event."""

    source_type, serial, event_key = parse_topic(topic)
    if source_type is None or serial is None or event_key is None:
        return None

    raw_payload = parse_payload(payload)
    event_timestamp = timestamp or datetime.now(UTC)
    app_version, os_version, display_name = _extract_metadata(raw_payload)
    base_kwargs: dict[str, Any] = {
        "source_sn": serial,
        "source_type": source_type,
        "topic": topic,
        "event_key": event_key,
        "timestamp": event_timestamp,
        "raw_payload": raw_payload,
        "app_version": app_version,
        "os_version": os_version,
        "display_name": display_name,
    }

    try:
        return _parse_typed_message(source_type, event_key, raw_payload, topic, base_kwargs)
    except Exception:
        # A parser bug must never reach the MQTT loop: an exception escaping
        # the message handler tears the connection down.
        _LOGGER.exception("Unexpected error parsing payload for topic %s", topic)
    if source_type == "camera":
        return CameraEventUpdate(payload=raw_payload, **base_kwargs)
    return RawEventUpdate(payload=raw_payload, **base_kwargs)


def _parse_typed_message(
    source_type: HarborSourceType,
    event_key: str,
    raw_payload: Any,
    topic: str,
    base_kwargs: dict[str, Any],
) -> HarborEvent:
    """Build the typed event for a parsed topic, falling back to a generic one."""

    if event_key == "heartbeat":
        if heartbeat_payload := _validate_payload(HeartbeatEvent, raw_payload, topic):
            return HeartbeatUpdate(payload=heartbeat_payload, **base_kwargs)
        return RawEventUpdate(payload=raw_payload, **base_kwargs)

    if event_key == "local_livekit_heartbeat":
        if livekit_payload := _validate_payload(LocalLivekitHeartbeatEvent, raw_payload, topic):
            return LocalLivekitHeartbeatUpdate(
                payload=livekit_payload,
                viewers=_extract_viewers_from_local_livekit(livekit_payload),
                **base_kwargs,
            )
        return RawEventUpdate(payload=raw_payload, **base_kwargs)

    if event_key == "viewer_joined":
        if viewer_joined_payload := _validate_payload(ViewerJoinedEvent, raw_payload, topic):
            return ViewerJoinedUpdate(
                payload=viewer_joined_payload,
                viewer=_extract_viewer_info_from_payload(raw_payload)
                or _extract_viewer_info(
                    viewer_joined_payload.viewer_id,
                    viewer_joined_payload.identity,
                    viewer_joined_payload.client,
                    viewer_joined_payload.is_local,
                    viewer_joined_payload.role,
                ),
                **base_kwargs,
            )
        return RawEventUpdate(payload=raw_payload, **base_kwargs)

    if event_key == "viewer_left":
        if viewer_left_payload := _validate_payload(ViewerLeftEvent, raw_payload, topic):
            return ViewerLeftUpdate(
                payload=viewer_left_payload,
                viewer_id=_extract_viewer_id_from_payload(raw_payload)
                or _coalesce_string(
                    viewer_left_payload.viewer_id,
                    viewer_left_payload.identity,
                    viewer_left_payload.client,
                ),
                **base_kwargs,
            )
        return RawEventUpdate(payload=raw_payload, **base_kwargs)

    if event_key in SETTINGS_EVENT_KEYS:
        if settings_payload := _validate_payload_tolerant(SettingsEvent, raw_payload, topic):
            return SettingsUpdate(payload=settings_payload, **base_kwargs)
        return RawEventUpdate(payload=raw_payload, **base_kwargs)

    if source_type == "camera":
        if typed_event := _parse_camera_event(event_key, raw_payload, topic, base_kwargs):
            return typed_event
        return CameraEventUpdate(payload=raw_payload, **base_kwargs)

    return RawEventUpdate(payload=raw_payload, **base_kwargs)


def _parse_camera_event(
    event_key: str,
    raw_payload: Any,
    topic: str,
    base_kwargs: dict[str, Any],
) -> CameraEventUpdate | None:
    """Parse a camera-only topic into its typed event, or ``None``."""

    if event_key == "motion_detection":
        if motion_payload := _validate_payload(MotionDetectedEvent, raw_payload, topic):
            return MotionDetectedUpdate(payload=motion_payload, **snapshot_fields(raw_payload), **base_kwargs)
        return None

    if event_key == "noise_detection":
        if noise_payload := _validate_payload(NoiseDetectedEvent, raw_payload, topic):
            return NoiseDetectedUpdate(payload=noise_payload, **snapshot_fields(raw_payload), **base_kwargs)
        return None

    if event_key == "audio_classification":
        if class_payload := _validate_payload(AudioClassificationEvent, raw_payload, topic):
            labels = tuple(label for label in class_payload.labels or () if isinstance(label, str))
            return AudioClassificationUpdate(
                payload=class_payload,
                classification=_lenient_str(class_payload.classification),
                labels=labels,
                **snapshot_fields(raw_payload),
                **base_kwargs,
            )
        return None

    if event_key in FIRMWARE_UPDATE_EVENT_KEYS:
        # The topic name alone is meaningful, so a missing or unparsable
        # payload still yields the typed event with empty fields.
        update_payload_source = raw_payload if isinstance(raw_payload, Mapping) else {}
        update_payload = _validate_payload(FirmwareUpdateEvent, update_payload_source, topic) or FirmwareUpdateEvent()
        state = normalize_update_state(update_payload.state or FIRMWARE_UPDATE_EVENT_KEYS[event_key])
        is_updating = (
            False
            if event_key in FIRMWARE_UPDATE_TERMINAL_EVENT_KEYS
            else update_state_is_active(state, update_payload.progress)
        )
        return FirmwareUpdateUpdate(
            payload=update_payload,
            state=state,
            is_updating=is_updating,
            **base_kwargs,
        )

    # up/down are meaningful on their own (availability), so a missing or
    # non-object payload still yields the typed event with empty fields.
    if event_key == "up":
        up_source = raw_payload if isinstance(raw_payload, Mapping) else {}
        if up_payload := _validate_payload(DeviceUpEvent, up_source, topic):
            return DeviceUpUpdate(payload=up_payload, **base_kwargs)
        return None

    if event_key == "down":
        down_source = raw_payload if isinstance(raw_payload, Mapping) else {}
        if down_payload := _validate_payload(DeviceDownEvent, down_source, topic):
            return DeviceDownUpdate(payload=down_payload, **base_kwargs)
        return None

    if event_key == "sleep_insights":
        insights = dict(raw_payload) if isinstance(raw_payload, Mapping) else {"value": raw_payload}
        return SleepInsightsUpdate(
            payload=insights,
            reported_at=_parse_timestamp(insights.get("timestamp")) or base_kwargs["timestamp"],
            **base_kwargs,
        )

    if event_key == "operating_mode_changed":
        mode_source = {"operating_mode": raw_payload} if isinstance(raw_payload, str) else raw_payload
        if mode_payload := _validate_payload(OperatingModeChangedEvent, mode_source, topic):
            return OperatingModeChangedUpdate(
                payload=mode_payload,
                operating_mode=mode_payload.operating_mode,
                **base_kwargs,
            )
        return None

    return None


def snapshot_fields(payload: Any) -> dict[str, Any]:
    """Extract snapshot and level fields from a detection payload.

    Always returns all four keys (``thumbnail``, ``filename``, ``level``,
    ``volume_decibels``), with ``None`` for anything absent or malformed, so a
    caller can overwrite stored values without keeping a stale snapshot.
    """

    if not isinstance(payload, Mapping):
        return {"thumbnail": None, "filename": None, "level": None, "volume_decibels": None}
    level = _lenient_str(payload.get("level"))
    anomaly = payload.get("anomaly")
    if level is None and isinstance(anomaly, Mapping):
        # audio-classification nests the triggering level under ``anomaly``.
        level = _lenient_str(anomaly.get("level"))
    volume = payload.get("volumeDecibels", payload.get("volume_decibels"))
    volume_decibels = _lenient_float(volume)
    if volume_decibels is None and level is not None and level.lower().endswith("db"):
        volume_decibels = _lenient_float(level)
    return {
        "thumbnail": _lenient_str(payload.get("thumbnail")),
        "filename": _lenient_str(payload.get("filename")),
        "level": level,
        "volume_decibels": volume_decibels,
    }


def _parse_timestamp(value: Any) -> datetime | None:
    """Parse an ISO-8601 string or epoch seconds into an aware datetime."""

    try:
        if isinstance(value, bool):
            return None
        if isinstance(value, (int, float)):
            return datetime.fromtimestamp(value, UTC)
        if isinstance(value, str) and value.strip():
            parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
            return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    except (ValueError, OverflowError, OSError):
        return None
    return None


class SubscriptionManager:
    """Manage event subscriptions for typed Harbor events."""

    def __init__(self) -> None:
        """Initialize the subscription manager."""

        self._subscribers: dict[type[HarborEvent], list[CallbackType]] = defaultdict(list)
        self._all_subscribers: list[CallbackType] = []

    @overload
    def subscribe(
        self,
        event_type: type[EventT],
        callback: Callable[[EventT], Any],
    ) -> Callable[[], None]: ...

    @overload
    def subscribe(
        self,
        event_type: type[BaseModel],
        callback: CallbackType,
    ) -> Callable[[], None]: ...

    @overload
    def subscribe(
        self,
        event_type: None,
        callback: CallbackType,
    ) -> Callable[[], None]: ...

    def subscribe(
        self,
        event_type: type[HarborEvent] | type[BaseModel] | None,
        callback: Callable[[Any], Any],
    ) -> Callable[[], None]:
        """Subscribe to a Harbor event type or to all events."""

        typed_callback = cast(CallbackType, callback)
        if event_type is None:
            self._all_subscribers.append(typed_callback)

            def unsubscribe_all() -> None:
                if typed_callback in self._all_subscribers:
                    self._all_subscribers.remove(typed_callback)

            return unsubscribe_all

        resolved_type = _resolve_event_type(event_type)
        self._subscribers[resolved_type].append(typed_callback)

        def unsubscribe_event() -> None:
            if typed_callback in self._subscribers[resolved_type]:
                self._subscribers[resolved_type].remove(typed_callback)

        return unsubscribe_event

    async def emit(self, event: HarborEvent) -> None:
        """Emit an event to all matching subscribers."""

        seen_callbacks: set[int] = set()
        callbacks: list[CallbackType] = []

        for base_type in type(event).__mro__:
            if not isinstance(base_type, type) or not issubclass(base_type, HarborEvent):
                continue
            for callback in self._subscribers.get(cast(type[HarborEvent], base_type), []):
                callback_id = id(callback)
                if callback_id in seen_callbacks:
                    continue
                seen_callbacks.add(callback_id)
                callbacks.append(callback)

        for callback in self._all_subscribers:
            callback_id = id(callback)
            if callback_id in seen_callbacks:
                continue
            seen_callbacks.add(callback_id)
            callbacks.append(callback)

        for callback in callbacks:
            try:
                result = callback(event)
                if asyncio.iscoroutine(result):
                    await result
            except Exception:
                _LOGGER.exception(
                    "Error in event callback %s for %s",
                    getattr(callback, "__qualname__", repr(callback)),
                    event.event_key,
                )


class HarborEventBus:
    """Parse raw MQTT messages and emit typed Harbor events."""

    def __init__(self) -> None:
        """Initialize the Harbor event bus."""

        self._subscriptions = SubscriptionManager()

    @overload
    def subscribe(
        self,
        event_type: type[EventT],
        callback: Callable[[EventT], Any],
    ) -> Callable[[], None]: ...

    @overload
    def subscribe(
        self,
        event_type: type[BaseModel],
        callback: CallbackType,
    ) -> Callable[[], None]: ...

    @overload
    def subscribe(
        self,
        event_type: None,
        callback: CallbackType,
    ) -> Callable[[], None]: ...

    def subscribe(
        self,
        event_type: type[HarborEvent] | type[BaseModel] | None,
        callback: Callable[[Any], Any],
    ) -> Callable[[], None]:
        """Subscribe to typed Harbor events."""

        return self._subscriptions.subscribe(event_type, callback)

    async def async_process_message(self, topic: str, payload: Any) -> HarborEvent | None:
        """Parse a raw MQTT message and emit a typed event when possible."""

        if event := parse_message(topic, payload):
            await self._subscriptions.emit(event)
            return event
        return None


def _resolve_event_type(event_type: type[HarborEvent] | type[BaseModel]) -> type[HarborEvent]:
    """Resolve a subscription type into a Harbor event class."""

    if issubclass(event_type, HarborEvent):
        return event_type

    if event_type in EVENT_MESSAGE_MAP:
        return EVENT_MESSAGE_MAP[event_type]

    raise ValueError(f"Unknown event type: {event_type}")


PayloadT = TypeVar("PayloadT", bound=BaseModel)


def _validate_payload(payload_type: type[PayloadT], payload: Any, topic: str) -> PayloadT | None:
    """Validate a payload with a Harbor payload model."""

    try:
        return payload_type.model_validate(payload)
    except ValidationError:
        _LOGGER.debug("Unable to validate payload for topic %s", topic, exc_info=True)
        return None


def _validate_payload_tolerant(
    payload_type: type[PayloadT],
    payload: Any,
    topic: str,
    *,
    max_attempts: int = 8,
) -> PayloadT | None:
    """Validate a mapping payload, dropping fields whose type is wrong.

    One badly typed preference (a firmware that changes a field's type, say)
    must not discard the whole settings update. Offending fields are removed
    from a copy and validation retried; the untouched raw payload stays on the
    event for consumers that read it directly.
    """

    if not isinstance(payload, Mapping):
        return _validate_payload(payload_type, payload, topic)

    try:
        candidate: Any = _copy_mapping(payload)
    except RecursionError:
        _LOGGER.debug("Payload for topic %s is too deeply nested to validate", topic)
        return None
    for _ in range(max_attempts):
        try:
            return payload_type.model_validate(candidate)
        except ValidationError as err:
            removed: list[tuple[Any, ...]] = []
            for error in err.errors():
                loc = tuple(error.get("loc", ()))
                # Union members report one error each for the same field;
                # once it is gone, skip the rest rather than walking a path
                # that no longer exists.
                if any(loc[: len(prefix)] == prefix for prefix in removed):
                    continue
                if (removed_path := _remove_path(candidate, loc)) is not None:
                    removed.append(removed_path)
            if not removed:
                break
            _LOGGER.debug("Dropped invalid fields from payload for topic %s: %s", topic, err)
    _LOGGER.debug("Unable to validate payload for topic %s", topic)
    return None


def _copy_mapping(value: Any, depth: int = 0) -> Any:
    """Copy nested mappings/lists so fields can be removed safely.

    Containers deeper than :data:`MAX_PAYLOAD_DEPTH` are shared rather than
    copied. Validation error paths never reach that deep (the models are a few
    levels deep at most), so nothing below the cap is ever removed.
    """

    if depth >= MAX_PAYLOAD_DEPTH:
        return value
    if isinstance(value, Mapping):
        return {key: _copy_mapping(item, depth + 1) for key, item in value.items()}
    if isinstance(value, list):
        return [_copy_mapping(item, depth + 1) for item in value]
    return value


def _remove_path(data: Any, loc: tuple[Any, ...]) -> tuple[Any, ...] | None:
    """Remove the key named by a validation error ``loc``.

    Walks ``loc`` and deletes the first scalar (or the final step) it reaches.
    Pydantic appends union-member tags to ``loc`` -- a bad
    ``int | float | None`` field reports
    ``('settings', 'preference_silence_alerting_until', 'int')`` -- so when a
    step is not found inside a container, the deepest key that does exist is
    deleted instead.

    Returns the ``loc`` prefix that was removed, or ``None`` if nothing was.
    """

    current = data
    parent: Any = None
    parent_key: Any = None
    for index, key in enumerate(loc[:MAX_PAYLOAD_DEPTH]):
        is_last = index == len(loc) - 1
        if isinstance(current, dict) and key in current:
            found = True
        elif isinstance(current, list) and isinstance(key, int) and 0 <= key < len(current):
            found = True
        else:
            found = False
        if not found:
            if parent is None:
                return None
            del parent[parent_key]
            return tuple(loc[:index])
        if is_last or not isinstance(current[key], (dict, list)):
            del current[key]
            return tuple(loc[: index + 1])
        parent, parent_key = current, key
        current = current[key]
    return None


def _extract_metadata(payload: Any) -> tuple[str | None, str | None, str | None]:
    """Extract metadata shared across Harbor messages."""

    if not isinstance(payload, Mapping):
        return None, None, None

    app_version = _coerce_string(payload.get("app_version"))
    os_version = _coerce_string(payload.get("os_version"))

    display_name = None
    settings = payload.get("settings")
    if isinstance(settings, Mapping):
        display_name = _coerce_string(settings.get("preference_display_name"))

    return app_version, os_version, display_name


def _extract_viewers_from_local_livekit(
    payload: LocalLivekitHeartbeatEvent,
) -> tuple[ViewerInfo, ...]:
    """Normalize viewer data from a local LiveKit heartbeat."""

    viewers: list[ViewerInfo] = []

    for viewer_key, viewer_payload in payload.viewers_by_identity_full.items():
        if not isinstance(viewer_payload, Mapping):
            continue
        viewer_id = _coalesce_string(
            viewer_payload.get("identity"),
            viewer_payload.get("viewer_id"),
            viewer_payload.get("client"),
            str(viewer_key),
        )
        if viewer_id is None:
            continue
        viewers.append(
            ViewerInfo(
                viewer_id=viewer_id,
                identity=_coalesce_string(viewer_payload.get("identity"), viewer_id),
                client=_coerce_string(viewer_payload.get("client")),
                is_local=_coerce_bool(viewer_payload.get("is_local")),
                role=_coerce_string(viewer_payload.get("role")),
            )
        )

    if viewers:
        return tuple(viewers)

    for viewer_key in payload.viewers_by_identity:
        viewer_id = str(viewer_key)
        viewers.append(ViewerInfo(viewer_id=viewer_id, identity=viewer_id))

    return tuple(viewers)


def _extract_viewer_info(
    viewer_id: Any,
    identity: Any,
    client: Any,
    is_local: Any,
    role: Any,
) -> ViewerInfo | None:
    """Normalize a single viewer event payload."""

    normalized_viewer_id = _coalesce_string(identity, viewer_id, client)
    if normalized_viewer_id is None:
        return None

    return ViewerInfo(
        viewer_id=normalized_viewer_id,
        identity=_coalesce_string(identity, normalized_viewer_id),
        client=_coerce_string(client),
        is_local=_coerce_bool(is_local),
        role=_coerce_string(role),
    )


def _extract_viewer_info_from_payload(payload: Any) -> ViewerInfo | None:
    """Normalize viewer data from top-level or nested viewer payloads."""

    if not isinstance(payload, Mapping):
        return None

    viewer_payload: Mapping[str, Any] = payload
    for key in ("viewer", "participant", "viewer_info", "data"):
        nested = payload.get(key)
        if isinstance(nested, Mapping):
            viewer_payload = nested
            break

    return _extract_viewer_info(
        _coalesce_string(viewer_payload.get("viewer_id"), viewer_payload.get("id")),
        viewer_payload.get("identity"),
        viewer_payload.get("client"),
        viewer_payload.get("is_local"),
        viewer_payload.get("role"),
    )


def _extract_viewer_id_from_payload(payload: Any) -> str | None:
    """Extract a viewer id from top-level or nested viewer payloads."""

    if viewer := _extract_viewer_info_from_payload(payload):
        return viewer.viewer_id
    return None


def _coerce_bool(value: Any) -> bool | None:
    """Convert a value to bool when possible."""

    if isinstance(value, bool):
        return value
    return None


def _coerce_string(value: Any) -> str | None:
    """Convert a value to a non-empty string when possible."""

    if not isinstance(value, str):
        return None
    stripped = value.strip()
    return stripped or None


def _coalesce_string(*values: Any) -> str | None:
    """Return the first non-empty string-like value."""

    for value in values:
        if value is None:
            continue
        if isinstance(value, str):
            stripped = value.strip()
            if stripped:
                return stripped
            continue
        return str(value)
    return None
