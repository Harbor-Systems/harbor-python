from __future__ import annotations

import asyncio
import contextlib
import copy
import json
import logging
import math
import re
import ssl
import sys
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import urlparse
from uuid import uuid4

from aiomqtt import Client, MqttError
from aiomqtt.exceptions import MqttConnectError
from pydantic import ValidationError

from .config import HarborCameraConfig
from .data.mqtt_models import (
    AlertWindow,
    GetCameraSettingsRequest,
    SettingsEvent,
    UpdateCameraSettingsRequest,
    validate_settings_event,
)
from .exceptions import (
    RESOURCE_NOT_FOUND_STATUS,
    HarborAuthError,
    HarborCommandError,
    HarborUnsupportedCommandError,
)
from .utils import get_camera_host, get_ssl_cache_key, get_ssl_context

if TYPE_CHECKING:
    from .events import HarborEvent

_LOGGER = logging.getLogger(__name__)

#: Night mode is a three-way preference on the device, not an on/off switch.
NightMode = Literal["auto", "on", "off"]

#: Unit the camera reports temperatures in. Case-sensitive on the wire.
TemperatureScale = Literal["F", "C"]

MQTT_PORT = 8884
INITIAL_RECONNECT_DELAY = 2
DEFAULT_CONNECTION_GRACE_PERIOD = 90.0
#: Consecutive rejected connection attempts before the client stops
#: reconnecting. More than one, so a camera that briefly misjudges a valid
#: certificate (for example, before its clock is set after boot) does not
#: force a reauthentication.
AUTH_FAILURE_THRESHOLD = 3
#: How long the TLS probe waits for the camera to accept or reject the client
#: certificate. See :func:`_probe_tls_rejection`.
TLS_PROBE_TIMEOUT = 5.0
DEFAULT_COMMAND_QOS = 2
DEFAULT_REQUEST_TIMEOUT = 10.0
#: ``save-moment`` and ``run-sleep-insights`` were observed to answer after
#: ~26 s and ~16 s on firmware 2.8.0, well past the default timeout.
LONG_COMMAND_TIMEOUT = 45.0
GET_SETTINGS_COMMAND = "get-settings"
UPDATE_SETTINGS_COMMAND = "update-settings"
PAUSE_STREAM_COMMAND = "pause-stream"
UNPAUSE_STREAM_COMMAND = "unpause-stream"
SAVE_MOMENT_COMMAND = "save-moment"
RUN_SLEEP_INSIGHTS_COMMAND = "run-sleep-insights"
DEFAULT_INITIAL_COMMANDS = (GET_SETTINGS_COMMAND,)

#: Settings key holding the writable night-mode preference.
NIGHT_MODE_PREFERENCE_KEY = "preference_video_night_mode"

#: Accepted night-mode values, as reported by the firmware itself: rejecting an
#: invalid value returns ``{"options": ["auto", "on", "off"], "default": "auto"}``.
#: Night mode is a three-way preference, not a boolean.
NIGHT_MODE_MODES: tuple[NightMode, ...] = ("auto", "on", "off")
DEFAULT_NIGHT_MODE: NightMode = "auto"

#: Settings key for rotating the video image 180 degrees. Genuinely a boolean:
#: the firmware reports ``{"default": false, "type": "boolean"}``.
VIDEO_FLIP_PREFERENCE_KEY = "preference_video_flip"

#: Settings key for the on-video clock overlay. Genuinely a boolean:
#: the firmware reports ``{"default": true, "type": "boolean"}``.
CLOCK_DISPLAY_PREFERENCE_KEY = "preference_video_has_clock_display"

#: Settings key for the temperature unit. Firmware schema:
#: ``{"default": "F", "options": ["F", "C"], "type": "string"}``.
TEMPERATURE_SCALE_PREFERENCE_KEY = "preference_temperature_scale"
TEMPERATURE_SCALES: tuple[TemperatureScale, ...] = ("F", "C")
DEFAULT_TEMPERATURE_SCALE: TemperatureScale = "F"

#: Which anomaly-detection profile is in force. Firmware options.
DetectionProfile = Literal["primary", "care"]
#: Motion-rule sensitivity. Firmware options.
MotionSensitivity = Literal["low", "medium", "high"]
#: Stream resolutions the firmware accepts for ``preference_stream_config``.
StreamResolution = Literal["2688x1520", "2432x1520", "1920x1080", "1728x1080", "1280x720", "1152x720"]

#: There is deliberately no IR-brightness setter. On firmware 2.8.1 the
#: ``set-night-mode-ir-brightness`` command was followed ~22 s later by a restart
#: of the camera application each time it was sent (three of three), which also
#: drops every live viewer. ``preference_video_ir_brightness`` stays readable
#: through settings/state.

#: Low-light video brightness. Firmware schema: min -128, max 60, default 30.
LOW_LIGHT_BRIGHTNESS_PREFERENCE_KEY = "preference_video_brightness_low_light"
LOW_LIGHT_BRIGHTNESS_RANGE = (-128, 60)

#: Temperature calibration offset. Firmware schema: number, min -60.0, max 60.0.
TEMPERATURE_CALIBRATION_PREFERENCE_KEY = "preference_temperature_calibration_offset"
TEMPERATURE_CALIBRATION_RANGE = (-60.0, 60.0)

#: Length of a saved moment in seconds. Firmware schema: min 10, max 60 (the
#: app only offers 10, 20 and 30).
MOMENT_LENGTH_PREFERENCE_KEY = "preference_moment_length"
MOMENT_LENGTH_RANGE = (10, 60)

ANOMALY_CONFIGS_PREFERENCE_KEY = "preference_anomaly_configs"
ANOMALY_ACTIVE_CONFIG_KEY = "active_config"
DETECTION_PROFILES: tuple[DetectionProfile, ...] = ("primary", "care")
MOTION_SENSITIVITIES: tuple[MotionSensitivity, ...] = ("low", "medium", "high")
MOTION_RULES_KEY = "motion"
AUDIO_RULES_KEY = "audio"
MOTION_LEVEL_STRATEGY = "motion_level"
VOLUME_AND_DURATION_STRATEGY = "volume_and_duration"
#: Audio strategy with no duration: firmware forbids ``duration_seconds`` on it.
VOLUME_STRATEGY = "volume"
SOUND_STRATEGIES = (VOLUME_AND_DURATION_STRATEGY, VOLUME_STRATEGY)
#: Sound-rule loudness in dBFS (0 is full scale, so levels are negative;
#: observed -50). The firmware gives no range; this is a sanity bound.
SOUND_VOLUME_RANGE = (-100, 0)
#: Sound-rule duration in seconds. The firmware gives no range; sanity bound.
SOUND_DURATION_RANGE = (1, 60)

SILENCE_ALERTING_UNTIL_PREFERENCE_KEY = "preference_silence_alerting_until"
#: Furthest ahead :meth:`HarborMQTTClient.silence_alerts_until` may silence.
MAX_SILENCE_DURATION = timedelta(hours=24)
#: Device values above this are taken to be epoch milliseconds, not seconds
#: (1e11 seconds is the year 5138; 1e11 milliseconds is 1973).
_EPOCH_MS_THRESHOLD = 1e11
#: Firmware schema: number, min 30, max 1800 (observed 300).
ALERT_THROTTLE_PREFERENCE_KEY = "preference_anomaly_throttle_duration_seconds"
ALERT_THROTTLE_RANGE = (30, 1800)
NO_ALERT_WINDOWS_PREFERENCE_KEY = "preference_no_alert_windows"

STREAM_CONFIG_PREFERENCE_KEY = "preference_stream_config"
STREAM_RESOLUTIONS: tuple[StreamResolution, ...] = (
    "2688x1520",
    "2432x1520",
    "1920x1080",
    "1728x1080",
    "1280x720",
    "1152x720",
)
#: Firmware schema: string, nullable, default null.
WHIP_ENDPOINT_KEY = "external_whip_endpoint"
#: ``save-moment`` timestamp format, from the app (``yyyy-MM-dd HH:mm:ss``, UTC).
MOMENT_TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S"

AI_PREFERENCE_KEY = "preference_ai"
WAKE_WORDS_KEY = "wake_words"


#: TLS alerts a server sends when it refuses the client certificate. The client
#: does not verify the camera's certificate, so every alert it receives comes
#: from the camera.
_TLS_REJECTION_ALERTS = frozenset(
    {
        "ACCESS_DENIED",
        "BAD_CERTIFICATE",
        "CERTIFICATE_EXPIRED",
        "CERTIFICATE_REQUIRED",
        "CERTIFICATE_REVOKED",
        "CERTIFICATE_UNKNOWN",
        "UNKNOWN_CA",
        "UNSUPPORTED_CERTIFICATE",
    }
)
_TLS_ALERT_PATTERN = re.compile(r"\b(?:SSLV3|TLSV1|TLSV13)_ALERT_([A-Z_]+)")

#: MQTT 5 CONNACK reason codes that refuse the client itself: bad user name or
#: password, not authorized, banned, bad authentication method. paho maps the
#: MQTT 3.1.1 return codes 4 and 5 onto the first two.
_CONNACK_REJECTION_CODES = frozenset({134, 135, 138, 140})
_CONNACK_V3_REJECTIONS = {4: "Bad user name or password", 5: "Not authorized"}

#: aiomqtt's message when the broker accepted the TLS connection but sent no
#: CONNACK in time. That is also how a TLS 1.3 certificate rejection looks.
_CONNACK_TIMEOUT_MESSAGE = "Operation timed out"


def _tls_rejection_reason(error: BaseException) -> str | None:
    """Return the TLS alert name if ``error`` is a client-certificate rejection.

    aiomqtt re-raises TLS failures as a plain :class:`MqttError` carrying only
    the message, so this matches on the alert name in the text.
    """
    match = _TLS_ALERT_PATTERN.search(str(error).upper())
    if match is None or match.group(1) not in _TLS_REJECTION_ALERTS:
        return None
    return match.group(0)


def _auth_failure_reason(error: BaseException) -> str | None:
    """Return why the camera refused this client, or ``None`` for other errors."""
    if isinstance(error, MqttConnectError):
        rc = error.rc
        if isinstance(rc, int):
            return _CONNACK_V3_REJECTIONS.get(rc)
        if rc is not None and rc.value in _CONNACK_REJECTION_CODES:
            return str(rc)
        return None
    return _tls_rejection_reason(error)


async def _probe_tls_rejection(
    host: str,
    port: int,
    ssl_context: ssl.SSLContext,
    timeout: float = TLS_PROBE_TIMEOUT,
) -> str | None:
    """Open a bare TLS connection to learn whether the camera rejects the certificate.

    With TLS 1.3 the server checks the client certificate after the client has
    finished its side of the handshake, so the rejection alert arrives on the
    first read. paho treats that as a lost connection before CONNACK and
    aiomqtt only reports a timeout. Reading from a bare TLS connection, with no
    MQTT data sent, surfaces the alert as an :class:`ssl.SSLError`.
    """
    writer: asyncio.StreamWriter | None = None
    try:
        async with asyncio.timeout(timeout):
            reader, writer = await asyncio.open_connection(host, port, ssl=ssl_context)
            await reader.read(1)
    except ssl.SSLError as err:
        return _tls_rejection_reason(err)
    except (OSError, TimeoutError):
        return None
    finally:
        if writer is not None:
            writer.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(writer.wait_closed(), timeout=1)
    return None


class HarborMQTTClient:
    """MQTT connection to one Harbor camera, plus typed command helpers.

    Exceptions raised by the setters and command helpers (``set_*``,
    ``update_settings``, ``silence_alerts_until``, ``save_moment``,
    ``run_sleep_insights``, ...):

    * :class:`ValueError`: bad input, raised before anything is sent.
    * :class:`~harbor.exceptions.HarborCommandError`: the camera answered
      with an error (``error``/``errors`` or a non-``OK`` ``status``);
      :class:`~harbor.exceptions.HarborUnsupportedCommandError` when the
      firmware lacks the command.
    * :class:`TimeoutError`: no reply within ``timeout``.
    * :class:`ConnectionError`: not connected, or disconnected mid-request.

    A failed settings refresh after a successful write is logged, never
    raised: the write itself succeeded.
    """

    def __init__(
        self,
        config: HarborCameraConfig,
        topics: list[str],
        message_handler: Callable[[str, Any], Awaitable[HarborEvent | None]],
        client_id: str | None = None,
        ssl_context_cache: dict | None = None,
        on_connection_change: Callable[[bool], Awaitable[None]] | None = None,
        connection_grace_period: float = DEFAULT_CONNECTION_GRACE_PERIOD,
        initial_commands: list[str] | tuple[str, ...] | None = None,
        on_auth_failure: Callable[[HarborAuthError], Awaitable[None]] | None = None,
    ) -> None:
        """Initialize the MQTT client.

        ``on_connection_change`` fires only on stable connection-state
        transitions: a disconnect is reported only if the client stays
        disconnected for ``connection_grace_period`` seconds, so routine
        TCP flapping never reaches the listener. Set the grace period to 0
        to report every raw transition. ``connected`` always reflects the
        raw transport state.

        ``on_auth_failure`` fires when the camera refuses the client
        credentials (see :class:`~harbor.exceptions.HarborAuthError`) on
        ``AUTH_FAILURE_THRESHOLD`` consecutive attempts, or when the
        certificate material cannot be loaded. The client then stops
        reconnecting, reports the disconnect without waiting for the grace
        period, and keeps the error in ``auth_error`` until the next
        :meth:`start`.
        """
        self.config = config
        self.topics = topics
        self.message_handler = message_handler
        self.client_id = client_id
        self.ssl_context_cache = ssl_context_cache or {}
        self.on_connection_change = on_connection_change
        self.connection_grace_period = connection_grace_period
        self.initial_commands = tuple(initial_commands or ())
        self.on_auth_failure = on_auth_failure
        self.auth_error: HarborAuthError | None = None
        self.connected: bool = False
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task | None = None
        self._client: Client | None = None
        self._pending_responses: dict[str, asyncio.Future[Any]] = {}
        self._reported_connected: bool | None = None
        self._disconnect_grace_task: asyncio.Task | None = None

    async def _handle_message(self, topic: str, payload_raw: str) -> None:
        try:
            payload = json.loads(payload_raw)
        except Exception:
            payload = payload_raw

        await self.message_handler(topic, payload)
        self._resolve_pending_response(topic, payload)

    def _resolve_pending_response(self, topic: str, payload: Any) -> None:
        """Resolve a pending request when a camera response echoes its seq."""
        if not topic.startswith(f"cameras/{self.config.serial}/responses/"):
            return
        if not isinstance(payload, dict):
            return

        seq = payload.get("seq")
        if not isinstance(seq, str):
            return

        future = self._pending_responses.pop(seq, None)
        if future is None or future.done():
            return
        future.set_result(payload)

    async def _set_connected(self, connected: bool) -> None:
        """Update the raw connection flag and debounce listener notifications."""
        if self.connected == connected:
            return
        self.connected = connected

        if connected:
            self._cancel_disconnect_grace()
            if self._reported_connected is not True:
                await self._notify_connection_change(True)
            return

        if self._reported_connected is not True:
            return
        if self.connection_grace_period <= 0:
            await self._notify_connection_change(False)
            return
        if self._disconnect_grace_task is None or self._disconnect_grace_task.done():
            self._disconnect_grace_task = asyncio.create_task(self._disconnect_after_grace())

    async def _disconnect_after_grace(self) -> None:
        """Report a disconnect only if it survives the grace period."""
        await asyncio.sleep(self.connection_grace_period)
        self._disconnect_grace_task = None
        if not self.connected:
            _LOGGER.info(
                "Harbor: camera %s still disconnected after %s second grace period",
                self.config.serial,
                self.connection_grace_period,
            )
            await self._notify_connection_change(False)

    def _cancel_disconnect_grace(self) -> None:
        if self._disconnect_grace_task is not None:
            self._disconnect_grace_task.cancel()
            self._disconnect_grace_task = None

    async def _notify_connection_change(self, connected: bool) -> None:
        self._reported_connected = connected
        if self.on_connection_change is None:
            return
        try:
            await self.on_connection_change(connected)
        except Exception:
            _LOGGER.exception(
                "Harbor: connection-change listener raised for camera %s",
                self.config.serial,
            )

    def _invalidate_ssl_cache(self) -> None:
        self.ssl_context_cache.pop(get_ssl_cache_key(self.config), None)

    def _fail_pending_responses(self, exc: Exception) -> None:
        for future in self._pending_responses.values():
            if not future.done():
                future.set_exception(exc)
        self._pending_responses.clear()

    async def _handle_auth_failure(self, reason: str) -> None:
        """Record a credential rejection, report it, and let the run loop stop."""
        error = HarborAuthError(self.config.serial, reason)
        self.auth_error = error
        _LOGGER.error(
            "Harbor: camera %s rejected the client credentials (%s); not reconnecting",
            self.config.serial,
            reason,
        )
        # The connection cannot come back without new credentials, so report
        # it now rather than after the grace period.
        self._cancel_disconnect_grace()
        if self._reported_connected:
            await self._notify_connection_change(False)
        if self.on_auth_failure is None:
            return
        try:
            await self.on_auth_failure(error)
        except Exception:
            _LOGGER.exception(
                "Harbor: auth-failure listener raised for camera %s",
                self.config.serial,
            )

    async def _connect_failure_reason(self, error: Exception, host: str, ssl_ctx: ssl.SSLContext) -> str | None:
        """Return why the camera refused a connection attempt, if it did."""
        reason = _auth_failure_reason(error)
        if reason is None and isinstance(error, MqttError) and str(error) == _CONNACK_TIMEOUT_MESSAGE:
            reason = await _probe_tls_rejection(host, MQTT_PORT, ssl_ctx)
        return reason

    def _log_connection_error(self, error: Exception) -> None:
        serial = self.config.serial
        if isinstance(error, TimeoutError):
            _LOGGER.warning("Harbor: MQTT connection timeout for %s: %s (reconnecting)", serial, error)
        elif isinstance(error, MqttError):
            _LOGGER.warning("Harbor: MQTT error for %s: %s (reconnecting)", serial, error)
            _LOGGER.info("Harbor: MQTT disconnected from camera %s", serial)
        elif isinstance(error, OSError):
            _LOGGER.warning("Harbor: MQTT OS error for %s: %s (reconnecting)", serial, error)
        else:
            _LOGGER.error(
                "Harbor: MQTT unexpected error for %s: %s (reconnecting)",
                serial,
                error,
                exc_info=error,
            )

    async def run(self) -> None:
        reconnect_delay = INITIAL_RECONNECT_DELAY
        auth_failures = 0

        _LOGGER.info("Harbor: MQTT client starting for camera %s", self.config.serial)

        try:
            while not self._stop_event.is_set():
                # Fetch the SSL context each attempt so invalidations in the
                # error handlers below take effect on the next reconnect;
                # unchanged material is a cheap cache hit.
                try:
                    loop = asyncio.get_running_loop()
                    ssl_ctx = await loop.run_in_executor(None, get_ssl_context, self.config, self.ssl_context_cache)
                except (OSError, ValueError) as e:
                    # Missing, unreadable or mismatched certificate material
                    # (ssl.SSLError is an OSError): retrying cannot fix it.
                    self._invalidate_ssl_cache()
                    await self._handle_auth_failure(f"certificate could not be loaded: {e}")
                    return
                except Exception as e:
                    _LOGGER.error("Harbor: Failed to create SSL context for camera %s: %s", self.config.serial, e)
                    # Ensure we clear any partial state
                    self._invalidate_ssl_cache()
                    return

                host = get_camera_host(self.config)
                connected = False
                try:
                    _LOGGER.info(
                        "Harbor: MQTT attempting connection to %s:%s for camera %s",
                        host,
                        MQTT_PORT,
                        self.config.serial,
                    )

                    async with Client(
                        hostname=host,
                        port=MQTT_PORT,
                        tls_context=ssl_ctx,
                        timeout=10,
                        identifier=self.client_id,
                    ) as client:
                        connected = True
                        auth_failures = 0
                        self._client = client
                        _LOGGER.info(
                            "Harbor: MQTT connected to %s:%s for camera %s",
                            host,
                            MQTT_PORT,
                            self.config.serial,
                        )
                        await self._set_connected(True)
                        try:
                            if self.topics:
                                await client.subscribe([(t, 0) for t in self.topics])
                                _LOGGER.info(
                                    "Harbor: MQTT subscribed to topics: %s for camera %s",
                                    self.topics,
                                    self.config.serial,
                                )

                            await self._publish_initial_commands()

                            async for message in client.messages:
                                if self._stop_event.is_set():
                                    break

                                payload_raw = message.payload.decode("utf-8", errors="replace")
                                topic = str(message.topic)

                                _LOGGER.debug(
                                    "Harbor: MQTT message received on topic '%s' from camera %s: %s",
                                    topic,
                                    self.config.serial,
                                    payload_raw,
                                )

                                await self._handle_message(topic, payload_raw)

                            reconnect_delay = INITIAL_RECONNECT_DELAY
                        finally:
                            self._client = None
                            self._fail_pending_responses(ConnectionError("Harbor MQTT client disconnected"))
                            await self._set_connected(False)

                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    # A stale SSL session can cause any of these, so rebuild
                    # the context on the next attempt.
                    self._invalidate_ssl_cache()
                    # Only a failure before CONNACK can be a credential
                    # rejection; anything later is a dropped connection.
                    reason = None if connected else await self._connect_failure_reason(e, host, ssl_ctx)
                    if reason is None:
                        auth_failures = 0
                        self._log_connection_error(e)
                    else:
                        auth_failures += 1
                        if auth_failures >= AUTH_FAILURE_THRESHOLD:
                            await self._handle_auth_failure(reason)
                            return
                        _LOGGER.warning(
                            "Harbor: camera %s rejected the client credentials (%s), attempt %s of %s (reconnecting)",
                            self.config.serial,
                            reason,
                            auth_failures,
                            AUTH_FAILURE_THRESHOLD,
                        )

                try:
                    _LOGGER.info(
                        "Harbor: MQTT waiting %s seconds before reconnecting to camera %s",
                        reconnect_delay,
                        self.config.serial,
                    )
                    await asyncio.wait_for(self._stop_event.wait(), timeout=reconnect_delay)
                except TimeoutError:
                    pass
                reconnect_delay = min(reconnect_delay * 2, 30)

        except asyncio.CancelledError:
            _LOGGER.info("Harbor: MQTT task cancelled for camera %s", self.config.serial)
            raise

    async def start(self) -> None:
        if sys.platform == "win32" and isinstance(asyncio.get_running_loop(), asyncio.ProactorEventLoop):
            _LOGGER.warning(
                "Harbor: You are running on Windows with the default ProactorEventLoop. "
                "This is known to cause issues with aiomqtt. "
                "Please use WindowsSelectorEventLoopPolicy instead: "
                "asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())"
            )

        if self._task and not self._task.done():
            _LOGGER.info("Harbor: MQTT client already running for camera %s", self.config.serial)
            return
        _LOGGER.info("Harbor: MQTT client starting for camera %s", self.config.serial)
        self._stop_event.clear()
        self.auth_error = None
        self._task = asyncio.create_task(self.run())

    async def stop(self) -> None:
        _LOGGER.info("Harbor: MQTT client stopping for camera %s", self.config.serial)
        self._stop_event.set()
        # An on_auth_failure listener may call stop() from inside the run
        # task, which is about to return on its own and cannot await itself.
        if self._task and self._task is not asyncio.current_task():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            _LOGGER.info("Harbor: MQTT client stopped for camera %s", self.config.serial)
        # An intentional stop is a stable disconnect: skip the grace period.
        self._cancel_disconnect_grace()
        self._client = None
        self._fail_pending_responses(ConnectionError("Harbor MQTT client stopped"))
        if self._reported_connected:
            await self._notify_connection_change(False)

    async def publish(
        self,
        topic: str,
        payload: Any,
        *,
        qos: int = DEFAULT_COMMAND_QOS,
        retain: bool = False,
    ) -> None:
        """Publish a JSON-compatible payload to a Harbor MQTT topic."""
        client = self._client
        if client is None or not self.connected:
            raise ConnectionError(f"Harbor MQTT client is not connected for camera {self.config.serial}")

        if isinstance(payload, str):
            payload_raw = payload
        else:
            payload_raw = json.dumps(payload, separators=(",", ":"))

        _LOGGER.debug(
            "Harbor: MQTT publishing to topic '%s' for camera %s: %s",
            topic,
            self.config.serial,
            payload_raw,
        )
        await client.publish(topic, payload_raw, qos=qos, retain=retain)

    async def publish_command(
        self,
        command: str,
        payload: Any,
        *,
        qos: int = DEFAULT_COMMAND_QOS,
    ) -> None:
        """Publish a camera command using the app's command topic layout."""
        await self.publish(f"cameras/{self.config.serial}/{command}", payload, qos=qos)

    async def _publish_initial_commands(self) -> None:
        """Publish configured one-shot state population commands after connect."""
        for command in self.initial_commands:
            try:
                if command == GET_SETTINGS_COMMAND:
                    await self.publish_command(command, self._build_get_settings_payload())
                else:
                    _LOGGER.warning(
                        "Harbor: skipping unsupported initial command %s for camera %s",
                        command,
                        self.config.serial,
                    )
            except Exception:
                _LOGGER.exception(
                    "Harbor: failed to publish initial command %s for camera %s",
                    command,
                    self.config.serial,
                )

    def _build_get_settings_payload(
        self,
        *,
        client: str | None = None,
        triggered_by: str | None = None,
        seq: str | None = None,
    ) -> dict[str, Any]:
        request = GetCameraSettingsRequest(
            seq=seq or _generate_seq(),
            client=client or self.client_id or f"harbor-client-{self.config.serial}",
            triggeredBy=triggered_by or "harbor-python",
        )
        return request.model_dump(by_alias=True)

    async def request_command(
        self,
        command: str,
        payload: dict[str, Any],
        *,
        seq: str | None = None,
        timeout: float = DEFAULT_REQUEST_TIMEOUT,
        qos: int = DEFAULT_COMMAND_QOS,
    ) -> Any:
        """Publish a command and wait for a response carrying the same seq."""
        request_seq = seq or _generate_seq()
        payload = {**payload, "seq": request_seq}
        loop = asyncio.get_running_loop()
        future: asyncio.Future[Any] = loop.create_future()
        self._pending_responses[request_seq] = future

        try:
            await self.publish_command(command, payload, qos=qos)
            return await asyncio.wait_for(future, timeout=timeout)
        finally:
            # Runs on success, error *and* cancellation, so no entry leaks.
            if self._pending_responses.get(request_seq) is future:
                del self._pending_responses[request_seq]
            if not future.done():
                future.cancel()

    async def get_settings(
        self,
        *,
        client: str | None = None,
        triggered_by: str | None = None,
        timeout: float = DEFAULT_REQUEST_TIMEOUT,
    ) -> SettingsEvent:
        """Request camera settings via the get-settings command.

        Parsed leniently (:func:`~harbor.data.mqtt_models.validate_settings_event`):
        a field whose type the firmware changed is dropped with a warning
        instead of failing the whole read. A reply that cannot be parsed at
        all raises :class:`HarborCommandError`.
        """
        seq = _generate_seq()
        response = await self.request_command(
            GET_SETTINGS_COMMAND,
            self._build_get_settings_payload(
                seq=seq,
                client=client,
                triggered_by=triggered_by,
            ),
            seq=seq,
            timeout=timeout,
        )
        try:
            return validate_settings_event(response)
        except ValidationError as err:
            raise HarborCommandError(GET_SETTINGS_COMMAND, response) from err

    async def set_camera_on(
        self,
        camera_on: bool,
        *,
        viewer_id: str | None = None,
        timeout: float = DEFAULT_REQUEST_TIMEOUT,
    ) -> None:
        """Turn the camera stream on or off and refresh its settings."""
        command = UNPAUSE_STREAM_COMMAND if camera_on else PAUSE_STREAM_COMMAND
        await self._request_camera_control(
            command,
            {"viewer_id": viewer_id or self.client_id or f"harbor-client-{self.config.serial}"},
            timeout=timeout,
        )
        await self._refresh_settings_after_command(command, timeout=timeout)

    async def set_night_mode(
        self,
        night_mode: NightMode,
        *,
        timeout: float = DEFAULT_REQUEST_TIMEOUT,
    ) -> None:
        """Set the camera night-mode preference and refresh its settings.

        ``night_mode`` is one of ``"auto"``, ``"on"`` or ``"off"`` — the
        device models night mode as a three-way preference, so booleans are
        rejected rather than guessed at. ``"auto"`` lets the camera engage IR
        on its own in low light; the resulting runtime state is reported
        separately as ``SettingsState.video_night_mode``.
        """
        _require_choice(
            "night_mode",
            night_mode,
            NIGHT_MODE_MODES,
            "Night mode is a three-way preference, not a boolean.",
        )
        await self.update_settings({NIGHT_MODE_PREFERENCE_KEY: night_mode}, timeout=timeout)

    async def set_temperature_scale(
        self,
        temperature_scale: TemperatureScale,
        *,
        timeout: float = DEFAULT_REQUEST_TIMEOUT,
    ) -> None:
        """Set the unit the camera reports temperatures in.

        ``temperature_scale`` is ``"F"`` or ``"C"``, upper case — the device
        matches the value exactly.
        """
        _require_choice("temperature_scale", temperature_scale, TEMPERATURE_SCALES)
        await self.update_settings(
            {TEMPERATURE_SCALE_PREFERENCE_KEY: temperature_scale},
            timeout=timeout,
        )

    async def set_video_flip(
        self,
        video_flip: bool,
        *,
        timeout: float = DEFAULT_REQUEST_TIMEOUT,
    ) -> None:
        """Rotate the camera image 180 degrees, or restore it upright."""
        await self.update_settings(
            {VIDEO_FLIP_PREFERENCE_KEY: _require_bool("video_flip", video_flip)},
            timeout=timeout,
        )

    async def set_clock_display(
        self,
        clock_display: bool,
        *,
        timeout: float = DEFAULT_REQUEST_TIMEOUT,
    ) -> None:
        """Show or hide the clock overlay burned into the video."""
        await self.update_settings(
            {CLOCK_DISPLAY_PREFERENCE_KEY: _require_bool("clock_display", clock_display)},
            timeout=timeout,
        )

    async def set_low_light_brightness(
        self,
        level: int,
        *,
        timeout: float = DEFAULT_REQUEST_TIMEOUT,
    ) -> None:
        """Set the low-light video brightness (-128 to 60, firmware range)."""
        value = _require_int("level", level, *LOW_LIGHT_BRIGHTNESS_RANGE)
        await self.update_settings({LOW_LIGHT_BRIGHTNESS_PREFERENCE_KEY: value}, timeout=timeout)

    async def set_temperature_calibration_offset(
        self,
        offset: float,
        *,
        timeout: float = DEFAULT_REQUEST_TIMEOUT,
    ) -> None:
        """Set the offset added to the temperature reading (-60.0 to 60.0).

        Sent as a float, in the camera's configured temperature unit
        (unverified: the firmware does not say which unit applies).
        """
        value = _require_number("offset", offset, *TEMPERATURE_CALIBRATION_RANGE)
        await self.update_settings({TEMPERATURE_CALIBRATION_PREFERENCE_KEY: float(value)}, timeout=timeout)

    async def set_moment_length(
        self,
        seconds: int,
        *,
        timeout: float = DEFAULT_REQUEST_TIMEOUT,
    ) -> None:
        """Set the length of saved moments, 10-60 seconds (firmware range).

        The app only offers 10, 20 and 30, but the firmware accepts the full
        range.
        """
        value = _require_int("seconds", seconds, *MOMENT_LENGTH_RANGE)
        await self.update_settings({MOMENT_LENGTH_PREFERENCE_KEY: value}, timeout=timeout)

    async def set_active_detection_profile(
        self,
        profile: DetectionProfile,
        *,
        allow_empty: bool = False,
        timeout: float = DEFAULT_REQUEST_TIMEOUT,
    ) -> None:
        """Switch the anomaly-detection profile in force (``primary``/``care``).

        Settings are read first. A profile whose ``motion`` and ``audio``
        lists are both empty would silently **disable all motion and sound
        alerts** (the ``care`` profile ships empty), so switching to one
        raises :class:`ValueError` unless ``allow_empty=True``. Switching to
        a profile with fewer rules than the active one logs a warning.

        Only ``active_config`` is sent; ``update-settings`` deep-merges
        nested objects (verified on firmware 2.8.0), so the profiles
        themselves are left untouched.
        """
        _require_choice("profile", profile, DETECTION_PROFILES)
        _require_bool("allow_empty", allow_empty)
        configs = await self._read_anomaly_configs(timeout=timeout)
        target_count = _count_anomaly_rules(configs.get(profile))
        if target_count == 0 and not allow_empty:
            raise ValueError(
                f"detection profile {profile!r} has no motion or audio rules; switching to it "
                "would disable motion and sound alerts. Pass allow_empty=True to do it anyway."
            )
        current = configs.get(ANOMALY_ACTIVE_CONFIG_KEY)
        current_count = _count_anomaly_rules(configs.get(current)) if isinstance(current, str) else 0
        if target_count < current_count:
            _LOGGER.warning(
                "Harbor: camera %s switching detection profile %r (%d rules) to %r (%d rules)",
                self.config.serial,
                current,
                current_count,
                profile,
                target_count,
            )
        await self.update_settings(
            {ANOMALY_CONFIGS_PREFERENCE_KEY: {ANOMALY_ACTIVE_CONFIG_KEY: profile}},
            timeout=timeout,
        )

    async def set_motion_sensitivity(
        self,
        level: MotionSensitivity,
        *,
        profile: DetectionProfile | None = None,
        timeout: float = DEFAULT_REQUEST_TIMEOUT,
    ) -> None:
        """Set ``motion_level`` on a profile's motion rule.

        ``profile=None`` (default) targets the currently **active** profile,
        the one state reports thresholds from. Arrays are replaced wholesale
        by ``update-settings`` (verified), so the rule list is read with
        ``get-settings``, modified, and sent back whole. Only the **first**
        rule with ``strategy == "motion_level"`` is changed; every other
        entry, including non-object ones, is sent back exactly as read. If
        the profile has no such rule, one is appended:
        ``{"strategy": "motion_level", "motion_level": level}``. Note that
        this enables motion alerts for that profile.
        """
        _require_choice("level", level, MOTION_SENSITIVITIES)
        if profile is not None:
            _require_choice("profile", profile, DETECTION_PROFILES)
        configs = await self._read_anomaly_configs(timeout=timeout)
        target = _resolve_profile(configs, profile)
        rules = _profile_rules(configs, target, MOTION_RULES_KEY)
        rule = _first_rule_with_strategy(rules, (MOTION_LEVEL_STRATEGY,))
        if rule is None:
            rules.append({"strategy": MOTION_LEVEL_STRATEGY, "motion_level": level})
        else:
            rule["motion_level"] = level
        await self._write_anomaly_rules(target, MOTION_RULES_KEY, rules, timeout=timeout)

    async def set_sound_threshold(
        self,
        volume_decibels: float,
        duration_seconds: int | float | None = None,
        *,
        profile: DetectionProfile | None = None,
        timeout: float = DEFAULT_REQUEST_TIMEOUT,
    ) -> None:
        """Set the loudness (and optionally duration) that triggers a sound alert.

        ``volume_decibels`` is in **dBFS** (decibels relative to full scale):
        0 is the loudest the microphone can record, so useful values are
        negative (observed ``-50``; a lower number is more sensitive). It
        must be within -100..0. ``duration_seconds`` must be 1-60. The
        firmware schema ties the strategy to the duration, and this mirrors
        it:

        * ``duration_seconds`` given: strategy ``"volume_and_duration"``
          with ``duration_seconds``.
        * ``duration_seconds=None``: strategy ``"volume"`` and
          ``duration_seconds`` removed (the firmware forbids it there).

        ``profile=None`` targets the active profile. Read-modify-write like
        :meth:`set_motion_sensitivity`: only the **first** audio rule whose
        strategy is ``volume_and_duration`` or ``volume`` is rewritten (its
        other keys kept); everything else is sent back as read. If there is
        no sound rule, one is appended, which enables sound alerts for that
        profile.
        """
        volume = _require_number("volume_decibels", volume_decibels, *SOUND_VOLUME_RANGE)
        duration = (
            None
            if duration_seconds is None
            else _require_int("duration_seconds", duration_seconds, *SOUND_DURATION_RANGE)
        )
        if profile is not None:
            _require_choice("profile", profile, DETECTION_PROFILES)
        configs = await self._read_anomaly_configs(timeout=timeout)
        target = _resolve_profile(configs, profile)
        rules = _profile_rules(configs, target, AUDIO_RULES_KEY)
        rule = _first_rule_with_strategy(rules, SOUND_STRATEGIES)
        if rule is None:
            rule = {}
            rules.append(rule)
        _apply_sound_threshold(rule, volume, duration)
        await self._write_anomaly_rules(target, AUDIO_RULES_KEY, rules, timeout=timeout)

    async def _read_anomaly_configs(self, *, timeout: float) -> dict[str, Any]:
        """Return a deep copy of ``preference_anomaly_configs`` from fresh settings."""
        event = await self.get_settings(timeout=timeout)
        if event.settings is None:
            raise HarborCommandError(GET_SETTINGS_COMMAND, event.model_dump(by_alias=True))
        return copy.deepcopy(event.settings.preference_anomaly_configs)

    async def _write_anomaly_rules(
        self,
        profile: str,
        rules_key: str,
        rules: list[Any],
        *,
        timeout: float,
    ) -> None:
        """Send one profile's full rule list; sibling keys rely on deep merge."""
        await self.update_settings(
            {ANOMALY_CONFIGS_PREFERENCE_KEY: {profile: {rules_key: rules}}},
            timeout=timeout,
        )

    async def silence_alerts_until(
        self,
        until: datetime | None,
        *,
        timeout: float = DEFAULT_REQUEST_TIMEOUT,
    ) -> None:
        """Silence alerts until ``until``; ``None`` clears the silence.

        ``until`` must be timezone-aware, in the future, and at most 24 hours
        ahead (``now < until <= now + 24h``), else :class:`ValueError`. The
        firmware types the field as a nullable number and stores exactly
        what is sent. Whether it reads that as epoch seconds or milliseconds
        is **unverified**; integer epoch seconds are sent (see
        :func:`_serialize_silence_until`, the single place to change it).
        Read values back with :func:`decode_silence_until`.
        """
        if until is not None:
            _require_aware("until", until)
            now = datetime.now(UTC)
            if not now < until <= now + MAX_SILENCE_DURATION:
                raise ValueError(f"until must be in the future and at most 24 hours ahead, got {until.isoformat()}")
        await self.update_settings(
            {SILENCE_ALERTING_UNTIL_PREFERENCE_KEY: _serialize_silence_until(until)},
            timeout=timeout,
        )

    async def set_alert_throttle(
        self,
        seconds: int,
        *,
        timeout: float = DEFAULT_REQUEST_TIMEOUT,
    ) -> None:
        """Set the minimum gap between repeated anomaly alerts, 30-1800 s (firmware range)."""
        value = _require_int("seconds", seconds, *ALERT_THROTTLE_RANGE)
        await self.update_settings({ALERT_THROTTLE_PREFERENCE_KEY: value}, timeout=timeout)

    async def set_no_alert_windows(
        self,
        windows: list[AlertWindow],
        *,
        timeout: float = DEFAULT_REQUEST_TIMEOUT,
    ) -> None:
        """Replace the daily no-alert windows with ``windows``.

        The list is sent whole (arrays are assumed not to merge); pass an
        empty list to clear. Times are ``"HH:MM"`` strings (firmware defaults
        are ``"22:00"``/``"07:00"``, so windows may cross midnight).
        """
        if not isinstance(windows, list) or not all(isinstance(w, AlertWindow) for w in windows):
            raise ValueError("windows must be a list of AlertWindow")
        await self.update_settings(
            {NO_ALERT_WINDOWS_PREFERENCE_KEY: [w.model_dump() for w in windows]},
            timeout=timeout,
        )

    async def save_moment(
        self,
        start: datetime,
        end: datetime,
        name: str | None = None,
        *,
        client: str | None = None,
        triggered_by: str | None = None,
        user_id: str | None = None,
        timeout: float = LONG_COMMAND_TIMEOUT,
    ) -> Any:
        """Save a recorded clip covering ``start``..``end``.

        Both must be timezone-aware and ``end`` must be after ``start`` at
        whole-second resolution. They are sent as UTC ``"yyyy-MM-dd
        HH:mm:ss"`` strings, the format the app uses (see
        :func:`_moment_timestamp`). ``name`` is sent as ``momentName`` only
        when given. ``user_id``, when given, is sent as ``userId`` and makes
        ``triggeredBy`` default to ``"users/<user_id>"``, as the app does.
        The raw response is returned; a non-``OK`` ``status`` raises
        :class:`HarborCommandError`. Settings are not refreshed.

        .. warning::
           Experimental. On firmware 2.8.1 (app 2.8.1-rc1) this always
           answered ``INTERNAL_FAILURE`` after 16-26 s, with the app's exact
           payload format and with or without ``userId``. The first attempt
           coincided with a restart of the camera application (a live viewer
           dropped and rejoined). Do not expose it as a user-facing control
           until the failure is understood; hence the 45 s default timeout.
        """
        start_ts = _moment_timestamp("start", start)
        end_ts = _moment_timestamp("end", end)
        # The fixed-width format sorts lexically in time order.
        if end_ts <= start_ts:
            raise ValueError("end must be after start")
        if user_id is not None:
            if not isinstance(user_id, str) or not user_id.strip():
                raise ValueError(f"user_id must be a non-empty string, got {user_id!r}")
            triggered_by = triggered_by or f"users/{user_id}"
        payload: dict[str, Any] = {
            "start": start_ts,
            "end": end_ts,
            **self._command_identity(client=client, triggered_by=triggered_by),
        }
        if user_id is not None:
            payload["userId"] = user_id
        if name is not None:
            if not isinstance(name, str) or not name.strip():
                raise ValueError(f"name must be a non-empty string, got {name!r}")
            payload["momentName"] = name
        return await self._request_camera_control(SAVE_MOMENT_COMMAND, payload, timeout=timeout)

    async def set_stream_resolution(
        self,
        resolution: StreamResolution,
        *,
        timeout: float = DEFAULT_REQUEST_TIMEOUT,
    ) -> None:
        """Set the stream resolution, e.g. ``"1728x1080"``.

        Changing it **restarts the video stream**, so live viewers will drop
        briefly. Other ``preference_stream_config`` keys are kept by deep merge.
        """
        _require_choice("resolution", resolution, STREAM_RESOLUTIONS)
        await self.update_settings(
            {STREAM_CONFIG_PREFERENCE_KEY: {"resolution": resolution}},
            timeout=timeout,
        )

    async def set_whip_endpoint(
        self,
        url: str | None,
        *,
        timeout: float = DEFAULT_REQUEST_TIMEOUT,
    ) -> None:
        """Set the external WHIP endpoint the camera publishes its stream to.

        .. warning::
           This **redirects the nursery camera's live video to an arbitrary
           host**. Anyone controlling ``url`` receives the stream.
           Integrations should not expose this as a casual entity (e.g. a
           text field on a dashboard); gate it behind explicit,
           admin-level configuration.

        ``url`` must be an ``http``/``https`` URL with a host. ``None`` or
        ``""`` clears it, written as ``null`` (the firmware default; the
        field is nullable).
        """
        value = None if url is None or url == "" else _require_http_url("url", url)
        await self.update_settings(
            {STREAM_CONFIG_PREFERENCE_KEY: {WHIP_ENDPOINT_KEY: value}},
            timeout=timeout,
        )

    async def run_sleep_insights(
        self,
        *,
        client: str | None = None,
        triggered_by: str | None = None,
        timeout: float = LONG_COMMAND_TIMEOUT,
    ) -> Any:
        """Trigger a sleep-insights run and return the camera's raw response.

        The payload carries no arguments, only ``seq``/``client``/
        ``triggeredBy``. Firmware 2.8.0 answered after ~16 s with
        ``{"message": "Sleep insights triggered", "status": "OK"}``, hence
        the 45 s default timeout. An explicit error (``error``/``errors``/
        non-``OK`` ``status``) raises :class:`HarborCommandError`.

        .. warning::
           While this ran the camera appeared to stall briefly (a live viewer
           dropped and rejoined). Avoid calling it casually or repeatedly.

        .. note::
           Sleep insights need a Harbor subscription. Without one the camera
           still accepts the command and replies ``OK``, but no insights are
           produced. The camera's local MQTT interface does not say whether
           the account is subscribed, so this library cannot check it.
        """
        return await self._request_camera_control(
            RUN_SLEEP_INSIGHTS_COMMAND,
            self._command_identity(client=client, triggered_by=triggered_by),
            timeout=timeout,
        )

    async def set_wake_words(
        self,
        enabled: bool,
        phrases: list[str] | None = None,
        *,
        timeout: float = DEFAULT_REQUEST_TIMEOUT,
    ) -> None:
        """Enable or disable wake words, optionally replacing the phrases.

        ``phrases=None`` omits the key, so the camera keeps its current list
        (object deep merge, verified). A list replaces the whole list; each
        phrase must be a non-empty string and is stripped.

        .. note::
           Wake words need a Harbor subscription. Without one the camera still
           accepts the setting and replies ``OK``, but does not act on it. The
           camera's local MQTT interface does not say whether the account is
           subscribed, so this library cannot check it.
        """
        wake_words: dict[str, Any] = {"enabled": _require_bool("enabled", enabled)}
        if phrases is not None:
            if not isinstance(phrases, list):
                raise ValueError(f"phrases must be a list of strings, got {phrases!r}")
            cleaned: list[str] = []
            for phrase in phrases:
                if not isinstance(phrase, str) or not phrase.strip():
                    raise ValueError(f"each phrase must be a non-empty string, got {phrase!r}")
                cleaned.append(phrase.strip())
            wake_words["phrases"] = cleaned
        await self.update_settings({AI_PREFERENCE_KEY: {WAKE_WORDS_KEY: wake_words}}, timeout=timeout)

    def _command_identity(
        self,
        *,
        client: str | None = None,
        triggered_by: str | None = None,
    ) -> dict[str, str]:
        """Return the ``client``/``triggeredBy`` fields the app attaches to commands."""
        return {
            "client": client or self.client_id or f"harbor-client-{self.config.serial}",
            "triggeredBy": triggered_by or "harbor-python",
        }

    async def update_settings(
        self,
        settings: dict[str, Any],
        *,
        client: str | None = None,
        triggered_by: str | None = None,
        timeout: float = DEFAULT_REQUEST_TIMEOUT,
    ) -> None:
        """Write camera preferences via the update-settings command.

        ``settings`` maps preference keys (as they appear under ``settings``
        in a ``get-settings`` response) to their new values. The camera
        validates each key and returns a per-field ``errors`` array when a
        value is out of range, which is surfaced on
        :class:`~harbor.exceptions.HarborCommandError`.
        """
        request = UpdateCameraSettingsRequest(
            seq=_generate_seq(),
            settings=settings,
            client=client or self.client_id or f"harbor-client-{self.config.serial}",
            triggeredBy=triggered_by or "harbor-python",
        )
        payload = request.model_dump(by_alias=True)
        await self._request_camera_control(
            UPDATE_SETTINGS_COMMAND,
            payload,
            seq=payload["seq"],
            timeout=timeout,
        )
        await self._refresh_settings_after_command(
            UPDATE_SETTINGS_COMMAND,
            timeout=timeout,
        )

    async def _request_camera_control(
        self,
        command: str,
        payload: dict[str, Any],
        *,
        seq: str | None = None,
        timeout: float,
    ) -> Any:
        """Run a camera control command and reject error responses.

        A ``RESOURCE_NOT_FOUND`` status means this firmware build has no
        handler for the command, which no amount of retrying will fix, so it
        is raised as :class:`HarborUnsupportedCommandError` to let consumers
        skip the feature instead of failing on every use.
        """
        response = await self.request_command(command, payload, seq=seq, timeout=timeout)
        if not isinstance(response, dict):
            return response

        status = response.get("status")
        status_text = None if status is None else str(status).upper()
        if not (response.get("error") or response.get("errors") or (status_text is not None and status_text != "OK")):
            return response

        if status_text == RESOURCE_NOT_FOUND_STATUS:
            _LOGGER.warning(
                "Harbor: camera %s firmware does not support command %s",
                self.config.serial,
                command,
            )
            raise HarborUnsupportedCommandError(command, response)
        raise HarborCommandError(command, response)

    async def _refresh_settings_after_command(
        self,
        command: str,
        *,
        timeout: float,
    ) -> None:
        """Refresh settings without turning a successful command into a failure."""
        try:
            await self.get_settings(timeout=timeout)
        except (ConnectionError, MqttError, TimeoutError):
            _LOGGER.debug(
                "Unable to refresh settings after Harbor command %s for camera %s",
                command,
                self.config.serial,
                exc_info=True,
            )
        except Exception:
            _LOGGER.warning(
                "Harbor: settings refresh after successful command %s failed for camera %s",
                command,
                self.config.serial,
                exc_info=True,
            )

    def __del__(self) -> None:
        if self._stop_event and not self._stop_event.is_set():
            self._stop_event.set()


def _generate_seq() -> str:
    """Generate a request sequence string echoed by Harbor responses."""
    return uuid4().hex


def _require_choice(name: str, value: Any, choices: tuple[str, ...], hint: str = "") -> str:
    """Reject a value outside the set the firmware accepts for a setting.

    Matching is exact: the device compares the string verbatim, so a
    differently-cased value would be rejected on the wire anyway.
    """
    if not isinstance(value, str) or value not in choices:
        message = f"{name} must be one of {choices!r}, got {value!r}"
        raise ValueError(f"{message}. {hint}" if hint else message)
    return value


def _require_bool(name: str, value: Any) -> bool:
    """Reject non-boolean input for a setting the device types as a boolean.

    ``1``/``0`` are ``int`` and would serialize as numbers, which the firmware
    rejects, so they are refused here with a clearer message.
    """
    if not isinstance(value, bool):
        raise ValueError(f"{name} must be a bool, got {value!r}")
    return value


def _require_int(name: str, value: Any, minimum: int | None = None, maximum: int | None = None) -> int:
    """Return ``value`` as an int, rejecting bools, non-integers and out-of-range values.

    Integral floats such as ``50.0`` are accepted (Home Assistant number
    entities pass floats); ``50.5``, NaN and infinities are not.
    """
    result: int
    if isinstance(value, bool):
        raise ValueError(f"{name} must be an int, got {value!r}")
    if isinstance(value, int):
        result = value
    elif isinstance(value, float) and math.isfinite(value) and value.is_integer():
        result = int(value)
    else:
        raise ValueError(f"{name} must be an int, got {value!r}")
    if (minimum is not None and result < minimum) or (maximum is not None and result > maximum):
        raise ValueError(f"{name} must be in range [{minimum}, {maximum}], got {value!r}")
    return result


def _require_number(
    name: str,
    value: Any,
    minimum: float | None = None,
    maximum: float | None = None,
) -> float | int:
    """Reject non-numbers (including bools), non-finite values and out-of-range ones."""
    result: float | int
    if isinstance(value, bool) or not isinstance(value, int | float) or not _is_finite_number(value):
        raise ValueError(f"{name} must be a finite number, got {value!r}")
    result = value
    if (minimum is not None and result < minimum) or (maximum is not None and result > maximum):
        raise ValueError(f"{name} must be in range [{minimum}, {maximum}], got {value!r}")
    return result


def _resolve_profile(configs: dict[str, Any], profile: str | None) -> str:
    """Return ``profile``, or the active profile when it is ``None``.

    Falls back to ``"primary"`` (the firmware default) if the camera
    reports no usable ``active_config``.
    """
    if profile is not None:
        return profile
    active = configs.get(ANOMALY_ACTIVE_CONFIG_KEY)
    return active if isinstance(active, str) and active else DETECTION_PROFILES[0]


def _profile_rules(configs: dict[str, Any], profile: str, rules_key: str) -> list[Any]:
    """Return one profile's rule list from (already copied) configs, or ``[]``."""
    profile_config = configs.get(profile)
    rules = profile_config.get(rules_key) if isinstance(profile_config, dict) else None
    return rules if isinstance(rules, list) else []


def _first_rule_with_strategy(rules: list[Any], strategies: tuple[str, ...]) -> dict[str, Any] | None:
    """Return the first object rule whose ``strategy`` is one of ``strategies``."""
    for rule in rules:
        if isinstance(rule, dict) and rule.get("strategy") in strategies:
            return rule
    return None


def _count_anomaly_rules(profile_config: Any) -> int:
    """Count a profile's motion plus audio rules (0 for a missing profile)."""
    if not isinstance(profile_config, dict):
        return 0
    return sum(
        len(rules) for key in (MOTION_RULES_KEY, AUDIO_RULES_KEY) if isinstance(rules := profile_config.get(key), list)
    )


def _apply_sound_threshold(rule: dict[str, Any], volume: float | int, duration: int | None) -> None:
    """Rewrite an audio rule in place to satisfy the firmware's strategy schema."""
    rule["volume_decibels"] = volume
    if duration is None:
        rule["strategy"] = VOLUME_STRATEGY
        rule.pop("duration_seconds", None)
    else:
        rule["strategy"] = VOLUME_AND_DURATION_STRATEGY
        rule["duration_seconds"] = duration


def _require_http_url(name: str, value: Any) -> str:
    """Reject anything but an absolute http(s) URL with a host."""
    if not isinstance(value, str):
        raise ValueError(f"{name} must be a string, got {value!r}")
    parsed = urlparse(value)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(f"{name} must be an http:// or https:// URL, got {value!r}")
    return value


def _require_aware(name: str, value: Any) -> datetime:
    """Reject naive datetimes, whose instant depends on the host's timezone."""
    if not isinstance(value, datetime):
        raise ValueError(f"{name} must be a datetime, got {value!r}")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value


def _serialize_silence_until(until: datetime | None) -> int | None:
    """Encode ``preference_silence_alerting_until`` for the wire.

    The firmware types it as a nullable number; ``None`` clears it. The
    device stores exactly the number sent (verified), but how it interprets
    it is UNVERIFIED: integer epoch **seconds** are sent (it may turn out to
    be milliseconds). Change this one function if the device disagrees;
    :func:`decode_silence_until` reads either back.
    """
    if until is None:
        return None
    return int(_require_aware("until", until).timestamp())


def _moment_timestamp(name: str, value: datetime) -> str:
    """Encode a ``save-moment`` ``start``/``end`` for the wire.

    The app formats these with ``yyyy-MM-dd HH:mm:ss`` in UTC, e.g.
    ``"2026-11-29 22:00:00"``; sub-second precision is dropped.
    """
    return _require_aware(name, value).astimezone(UTC).strftime(MOMENT_TIMESTAMP_FORMAT)


def _is_finite_number(value: int | float) -> bool:
    """Return whether ``value`` is finite, treating ints too large for a float as non-finite."""
    try:
        return math.isfinite(value)
    except OverflowError:
        return False


def decode_silence_until(value: Any) -> datetime | None:
    """Decode a device ``preference_silence_alerting_until`` value.

    Returns an aware UTC :class:`~datetime.datetime`, or ``None`` when alerts
    are not silenced: ``None``, a value ``<= 0``, or anything that is not a
    finite number. Values above ``1e11`` are treated as epoch milliseconds,
    smaller ones as epoch seconds, since the unit the firmware uses is
    unverified (see :func:`_serialize_silence_until`).
    """
    if isinstance(value, bool) or not isinstance(value, int | float) or not _is_finite_number(value):
        return None
    if value <= 0:
        return None
    seconds = value / 1000 if value > _EPOCH_MS_THRESHOLD else value
    try:
        return datetime.fromtimestamp(seconds, UTC)
    except (OverflowError, OSError, ValueError):
        return None
