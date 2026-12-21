"""
Created by Szymon Gesicki on 09.05.2020.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
import struct
from collections import deque
from contextlib import asynccontextmanager, suppress
from ctypes import (
    CDLL,
    CFUNCTYPE,
    POINTER,
    Structure,
    byref,
    c_bool,
    c_char_p,
    c_float,
    c_int,
    c_int8,
    c_int32,
    c_size_t,
    c_uint8,
    c_uint16,
    c_uint32,
    c_uint64,
    c_void_p,
    cdll,
    string_at,
)
from dataclasses import dataclass
from functools import lru_cache
from time import time
from typing import TYPE_CHECKING, Any, AsyncIterator, Callable, Dict, Iterable, List, Optional, cast

from ._activity_type import ActivityType
from ._aidlab_error import (
    AidlabError,
    AidlabTimeoutError,
    AlreadyConnectedError,
    DisconnectedError,
    FrameRejectedError,
    InvalidArgumentError,
    InvalidDataError,
    NotConnectedError,
    PayloadTooLargeError,
    ProtocolViolationError,
    TimeoutStage,
    TransportError,
    UnsupportedError,
    UnsupportedFirmwareError,
)
from ._body_position import BodyPosition
from ._data_type import DataType
from ._device_event import (
    ActivityEvent,
    DeviceEvent,
    ECGEvent,
    ExerciseEvent,
    PressureWearStateEvent,
    SleepEvent,
    UserEvent,
    WearStateEvent,
)
from ._disconnect_reason import DisconnectReason
from ._ecg_rhythm import ECGRhythm
from ._event_type import EventType
from ._exercise import Exercise
from ._native import native_library_name
from ._readings import (
    EDA,
    Acceleration,
    Acquisition,
    AidlabMeasurements,
    BodyPositionSample,
    ECGSample,
    GPSFix,
    Gyroscope,
    HeartRate,
    Magnetometer,
    NasalPressure,
    Orientation,
    Quaternion,
    Respiration,
    RespirationRate,
    RRInterval,
    SignalQuality,
    SkinTemperature,
    SoundVolume,
    Steps,
    TimeOrigin,
)
from ._rejection_reason import CommandRejectedError, RejectionReason
from ._sleep_period import SleepPeriod
from ._sync_state import SyncState
from ._transport import AidlabTransport
from ._wear_state import WearState

if TYPE_CHECKING:
    from ._device_delegate import DeviceDelegate

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _SystemProcessResult:
    status: int
    pid: int
    process_id: int | None
    detail: int | None
    """The reason of `rejected` or the exit status of `exited`."""

    @property
    def accepted(self) -> bool:
        return self.status == 0

    @property
    def rejection_reason(self) -> RejectionReason:
        # Aidlab 1 keeps kill_failure (status 3) for released SDKs; it is `rejected` with ESRCH.
        if self.status == Device._SYSTEM_KILL_FAILURE:
            return RejectionReason.NO_SUCH_PROCESS
        return RejectionReason.UNKNOWN if self.detail is None else RejectionReason(self.detail)


@dataclass(frozen=True)
class _PayloadWaiter:
    process_id: int
    payload: bytes
    future: asyncio.Future[None]


@dataclass(frozen=True)
class _LifecycleWaiter:
    pid: int
    future: asyncio.Future[_SystemProcessResult]


@dataclass
class _PendingProcessCommand:
    response_future: asyncio.Future[_SystemProcessResult]
    started_process_id: int | None = None
    spawned_process_id: int | None = None
    spawned_process_future: asyncio.Future[_SystemProcessResult] | None = None
    # Set when the command ends only once the process it names exits, as `sync stop` does.
    exit_future: asyncio.Future[_SystemProcessResult] | None = None
    exit_deadline: float | None = None
    response_received: bool = False
    starts_sync: bool = False

    def answers(self, result: _SystemProcessResult) -> bool:
        """Whether an `accepted` or `rejected` result answers this command rather than a raw payload sent before it.

        A command of a process type takes only a result naming that type, so the rejection of an unknown raw command,
        which names none (0xFF or the one-byte form), does not answer it.
        """
        # Older A1 firmware omits the process ID when its process table is full.
        return (
            self.started_process_id is None
            or result.process_id == self.started_process_id
            or (result.status == Device._SYSTEM_REJECTED and result.pid == 0 and result.process_id == 0)
        )


class AidlabSDKPointer(Structure):
    """AidlabSDK pointer"""


class _AidlabEvent(Structure):
    """AidlabEvent of the core. Later versions may append fields, so it is read only through the core's pointer."""

    _fields_ = [
        ("type", c_uint32),
        ("code", c_int32),
        ("timestamp", c_uint64),
        ("end_timestamp", c_uint64),
        ("confidence", c_float),
        ("model_version", c_uint32),
        ("aux", c_char_p),
        ("subtyp", c_int8),
    ]


def _analysis_event(native: _AidlabEvent, common: dict[str, Any]) -> DeviceEvent | None:
    """An event of on-device analysis, or None for an event type this SDK does not know."""
    common = {**common, "model_version": _model_version(native.model_version)}
    aux = native.aux.decode("ascii", "replace") if native.aux is not None else None
    if native.type == 5:  # eventTypeEcg
        rhythm = _ecg_rhythm(native.code, aux, native.subtyp)
        return ECGEvent(**common, anntyp=native.code, subtyp=native.subtyp, aux=aux, rhythm=rhythm)
    if native.type == 6:  # eventTypeSleep
        return SleepEvent(**common, period=SleepPeriod(native.code))
    return None


def _model_version(version: int) -> str | None:
    """The version "major.minor.revision" packed as major << 24 | minor << 16 | revision, or None for 0."""
    return f"{version >> 24}.{version >> 16 & 0xFF}.{version & 0xFFFF}" if version else None


@lru_cache(maxsize=16)
def _version(revision: str) -> tuple[int, ...]:
    """The parts of an X.Y.Z firmware revision; cached because the transport path checks it per frame."""
    return tuple(int(part) for part in revision.partition("-")[0].split("."))


def _fail_waiter(future: asyncio.Future[Any], message: str) -> None:
    """Fails a waiter of a session that ended. Its command may have failed before awaiting it, so a failure that no one
    awaits is not reported as never retrieved."""
    if not future.done():
        future.set_exception(DisconnectedError(message))
        future.exception()


def _native_bytes(data: bytes | bytearray | memoryview) -> Any:
    """A ctypes copy of `data` for a `const uint8_t*` argument, copied in C rather than byte by byte."""
    return (c_uint8 * len(data)).from_buffer_copy(data)


_SYNC = (Acquisition.SYNC, TimeOrigin.DEVICE)
_EXERCISES = frozenset(Exercise)
# Error categories of the native core.
_NATIVE_TRANSPORT_ERROR = 1000
_NATIVE_PROTOCOL_ERROR = 2000

_ECG_RHYTHMS = {
    "(AFIB": ECGRhythm.ATRIAL_FIBRILLATION,
    "(SBR": ECGRhythm.SINUS_BRADYCARDIA,
    "(N": ECGRhythm.NORMAL_SINUS,
}


def _ecg_rhythm(anntyp: int, aux: str | None, subtyp: int) -> ECGRhythm | None:
    """The rhythm of a rhythm (anntyp 28) or noise (anntyp 14) annotation, or None for any other annotation."""
    if anntyp == 28:
        return _ECG_RHYTHMS.get(aux or "", ECGRhythm.UNKNOWN)
    if anntyp == 14:
        return ECGRhythm.NOISE if subtyp != 0 else ECGRhythm.UNKNOWN
    return None


class Device:
    """One connection to the native core, from transport setup through final delivery."""

    name: str | None = None
    _SESSION_FORMATS = "a3f05cb2-9a8c-4d26-85c1-e5d38c16dab5"
    _session_formats: tuple[int, int] | None = None
    firmware_revision: str | None = None
    hardware_revision: str | None = None
    serial_number: str | None = None
    address: str

    _aidlab_sdk_ptr: Any = None

    _delegate: DeviceDelegate | None = None

    _COMMAND_CHARACTERISTIC = "51366e80-cf3a-11e1-9ab4-0002a5d5c51b"
    _CURRENT_TIME_CHARACTERISTIC = "00002a2b-0000-1000-8000-00805f9b34fb"
    _FRAME_ACK_TIMEOUT = 3.0
    # Separate drain budget for synchronization exit.
    _SYNC_EXIT_TIMEOUT = 90.0

    # Data callbacks take `past` after the context: False for live data, True for synchronized data.
    _sample_time_callback_type = CFUNCTYPE(None, c_void_p, c_bool, c_uint64, c_float)
    _respiration_rate_callback_type = CFUNCTYPE(None, c_void_p, c_bool, c_uint64, c_uint32)
    _accelerometer_callback_type = CFUNCTYPE(None, c_void_p, c_bool, c_uint64, c_float, c_float, c_float)
    _gyroscope_callback_type = CFUNCTYPE(None, c_void_p, c_bool, c_uint64, c_float, c_float, c_float)
    _magnetometer_callback_type = CFUNCTYPE(None, c_void_p, c_bool, c_uint64, c_float, c_float, c_float)
    _battery_callback_type = CFUNCTYPE(None, c_void_p, c_uint8)
    _steps_callback_type = CFUNCTYPE(None, c_void_p, c_bool, c_uint64, c_uint64)
    _orientation_callback_type = CFUNCTYPE(None, c_void_p, c_bool, c_uint64, c_float, c_float, c_float)
    _body_position_callback_type = CFUNCTYPE(None, c_void_p, c_bool, c_uint64, c_int)
    _quaternion_callback_type = CFUNCTYPE(None, c_void_p, c_bool, c_uint64, c_float, c_float, c_float, c_float)
    _heart_rate_callback_type = CFUNCTYPE(None, c_void_p, c_bool, c_uint64, c_int)
    _rr_callback_type = CFUNCTYPE(None, c_void_p, c_bool, c_uint64, c_int)
    _pressure_callback_type = CFUNCTYPE(None, c_void_p, c_bool, c_uint64, c_int)
    _sound_volume_callback_type = CFUNCTYPE(None, c_void_p, c_bool, c_uint64, c_uint16)
    _message_callback_type = CFUNCTYPE(None, c_void_p, c_uint16, POINTER(c_uint8), c_size_t, c_uint64)
    _process_error_callback_type = CFUNCTYPE(None, c_void_p, c_uint16, POINTER(c_uint8), c_size_t, c_uint64)
    _sync_state_callback_type = CFUNCTYPE(None, c_void_p, c_int)
    _unsynchronized_size_callback_type = CFUNCTYPE(None, c_void_p, c_uint32, c_float)
    _event_callback_type = CFUNCTYPE(None, c_void_p, c_bool, POINTER(_AidlabEvent))
    _error_callback_type = CFUNCTYPE(None, c_void_p, c_int, c_char_p)
    # callbackSignalQuality(void*, bool, uint64_t, uint8_t)
    _signal_quality_callback_type = CFUNCTYPE(None, c_void_p, c_bool, c_uint64, c_uint8)
    # callbackEda(void*, bool, uint64_t, float)
    _eda_callback_type = CFUNCTYPE(None, c_void_p, c_bool, c_uint64, c_float)
    # callbackGps(void*, bool, uint64_t, float, float, float, float, float, float)
    # lat/lon/alt/speed/heading/hdop are float (m/s for speed).
    _gps_callback_type = CFUNCTYPE(
        None, c_void_p, c_bool, c_uint64, c_float, c_float, c_float, c_float, c_float, c_float
    )

    # BLE Communication callbacks (unified for all protocols)
    _ble_send_callback_type = CFUNCTYPE(None, c_void_p, POINTER(c_uint8), c_int)
    _ble_ready_callback_type = CFUNCTYPE(None, c_void_p)
    _ble_frame_result_callback_type = CFUNCTYPE(None, c_void_p, c_uint8)

    _is_connected = False

    _SYSTEM_ACCEPTED = 0
    _SYSTEM_REJECTED = 1
    _SYSTEM_EXITED = 2
    _SYSTEM_KILL_FAILURE = 3
    _PROCESS_SYNC = 7
    _PROCESS_COLLECT = 8

    lib: CDLL

    _transport: AidlabTransport | None
    _uuid_function_map: Dict[str, Callable[..., Any]] = {}
    # Two Device objects on one address would share the link and both acknowledge every device frame.
    _connected_addresses: set[str] = set()

    def __init__(
        self,
        address: str,
        name: str | None = None,
        transport: AidlabTransport | None = None,
        measurements: AidlabMeasurements | None = None,
    ):
        if not address:
            raise ValueError("address cannot be empty")

        self.address = address
        self.name = name
        self._transport = transport
        # Each native callback emits its typed reading here. Aidlab passes streams that outlive this connection.
        self.measurements = measurements if measurements is not None else AidlabMeasurements()
        self._live = (Acquisition.LIVE, TimeOrigin.DEVICE)
        self._owns_address = False

        # Commands and raw sends: one at a time, in call order, each resolved before the next.
        self._command_lock = asyncio.Lock()
        # The collect or stop_collect in flight.
        self._collection_changes = 0
        # From the start of disconnect() to the end of the session: commands not yet sent fail unsent.
        self._closing = False
        # ATT writes: the chunks of one frame never interleave with another frame.
        self._send_lock = asyncio.Lock()
        self._frame_confirmation: asyncio.Future[None] | None = None
        # True while _send_payload's native call runs: the frame the core emits then belongs to it.
        self._command_frame_requested = False
        self._command_frame: asyncio.Future[None] | None = None
        self._unobserved_ble_send_tasks: set[asyncio.Task] = set()
        self._pending_process_command: _PendingProcessCommand | None = None
        self._payload_waiters: deque[_PayloadWaiter] = deque()
        self._lifecycle_waiters: deque[_LifecycleWaiter] = deque()
        self._active_process_pids: dict[int, int] = {}
        self._notify_tasks: list[asyncio.Task] = []
        self._legacy_notify_tasks: dict[str, asyncio.Task] = {}
        self._manual_disconnect_requested = False
        self._disconnecting = False
        # Whether this connection's last collect streams live data that stop_collect has not ended.
        self._streams_live = False
        self._connect_attempt_started = False
        # Reason for a disconnect that the SDK started; transports report it as an ordinary disconnect.
        self._reset_reason: DisconnectReason | None = None
        self._reset_task: asyncio.Task | None = None

        self._ecg_c_callback = self._sample_time_callback_type(self._ecg_callback)
        self._respiration_c_callback = self._sample_time_callback_type(self._respiration_callback)
        self._temperature_c_callback = self._sample_time_callback_type(self._temperature_callback)
        self._steps_c_callback = self._steps_callback_type(self._steps_callback)
        self._accelerometer_c_callback = self._accelerometer_callback_type(self._accelerometer_callback)
        self._gyroscope_c_callback = self._gyroscope_callback_type(self._gyroscope_callback)
        self._magnetometer_c_callback = self._magnetometer_callback_type(self._magnetometer_callback)
        self._quaternion_c_callback = self._quaternion_callback_type(self._quaternion_callback)
        self._orientation_c_callback = self._orientation_callback_type(self._orientation_callback)
        self._body_position_c_callback = self._body_position_callback_type(self._body_position_callback)
        self._heart_rate_c_callback = self._heart_rate_callback_type(self._heart_rate_callback)
        self._rr_c_callback = self._rr_callback_type(self._rr_callback)
        self._respiration_rate_c_callback = self._respiration_rate_callback_type(self._respiration_rate_callback)
        self._sound_volume_c_callback = self._sound_volume_callback_type(self._sound_volume_callback)
        self._received_message_c_callback = self._message_callback_type(self._received_message_callback)
        self._process_error_c_callback = self._process_error_callback_type(self._process_error_callback)
        self._pressure_c_callback = self._pressure_callback_type(self._pressure_callback)
        self._error_c_callback = self._error_callback_type(self._error_callback)
        self._battery_c_callback = self._battery_callback_type(self._battery_callback)
        self._signal_quality_c_callback = self._signal_quality_callback_type(self._signal_quality_callback)
        self._eda_c_callback = self._eda_callback_type(self._eda_callback)
        self._gps_c_callback = self._gps_callback_type(self._gps_callback)
        self._event_c_callback = self._event_callback_type(self._event_callback)

        self._sync_state_c_callback = self._sync_state_callback_type(self._sync_state_did_change)
        self._unsynchronized_size_c_callback = self._unsynchronized_size_callback_type(
            self._did_receive_unsynchronized_size
        )

    @property
    def is_connected(self) -> bool:
        """Whether the device is connected: True from did_connect until did_disconnect."""
        return self._is_connected

    def set_delegate(self, delegate: "DeviceDelegate") -> None:
        """Set the receiver for subsequent device callbacks.

        This is primarily useful when ownership of an already connected Device
        moves between application components. It does not reconnect the
        transport or replay connection callbacks.
        """
        self._delegate = delegate
        if self.is_connected and self._aidlab_sdk_ptr is not None:
            self._configure_data_callbacks()

    async def connect(self, delegate: "DeviceDelegate", *, set_time_on_connect: bool = True) -> None:
        """Connects to the device and returns after did_connect.

        Raises when the connection cannot be established; did_disconnect follows only a successful connection.
        """
        if delegate is None:
            raise TypeError("connect() requires a DeviceDelegate")
        if self._connect_attempt_started:
            raise AlreadyConnectedError("Device instances are single-use. Create a new Device for each connection.")
        if self.address.casefold() in Device._connected_addresses:
            raise AlreadyConnectedError(f"Another Device is connected to {self.address}")

        transport = self._require_transport()
        self._connect_attempt_started = True
        Device._connected_addresses.add(self.address.casefold())
        self._owns_address = True
        self.set_delegate(delegate)

        try:
            await transport.connect()
            await self._read_device_information(transport)

            firmware_revision = self._require_firmware_revision()
            self._create(firmware_revision)
            # Firmware before 3.6.0 streams live data without device timestamps.
            self._live = (Acquisition.LIVE, TimeOrigin.HOST if self._uses_legacy_collection() else TimeOrigin.DEVICE)
            self._init_uuid_function_map()
            self._setup_unified_ble_callbacks()

            # Firmware before 2.2.2 has no clock service.
            if set_time_on_connect and self._firmware >= (2, 2, 2):
                await self.set_time(int(time()))

            battery_level: bytes | None = None
            if self._uses_v4_protocol():
                try:
                    battery_level = await asyncio.wait_for(
                        transport.read_char("00002a19-0000-1000-8000-00805f9b34fb"), timeout=10.0
                    )
                except Exception as error:
                    # The battery level is optional; the session works without it.
                    self._notify_error(TransportError(f"Battery read failed: {error}"))

            await self._setup_notifications(transport)
        except BaseException:
            # The link may be up after a failed or cancelled attempt; close it and release the core.
            await self._teardown_failed_connection()
            raise

        self._is_connected = True
        # The app's own failures leave the session up.
        await self._notify_did_connect()
        if battery_level is not None and self.is_connected:
            self._did_receive_state_of_charge(battery_level)

    async def _read_text(self, transport: AidlabTransport, uuid: str, *, timeout: float = 10.0) -> str:
        data = await asyncio.wait_for(transport.read_char(uuid), timeout)
        try:
            return data.split(b"\0", 1)[0].decode("utf-8").strip()
        except UnicodeDecodeError as error:
            raise InvalidDataError(f"Invalid UTF-8 metadata for {uuid}") from error

    async def _read_device_information(self, transport: AidlabTransport) -> None:
        self.firmware_revision = await self._read_text(transport, "00002a26-0000-1000-8000-00805f9b34fb", timeout=10.0)
        self.hardware_revision = await self._read_text(transport, "00002a27-0000-1000-8000-00805f9b34fb", timeout=10.0)
        self.serial_number = await self._read_text(transport, "00002a25-0000-1000-8000-00805f9b34fb", timeout=10.0)

        self._session_formats = None
        has_characteristic = getattr(transport, "has_characteristic", None)
        if self._uses_v4_protocol() and has_characteristic and has_characteristic(self._SESSION_FORMATS):
            data = await asyncio.wait_for(transport.read_char(self._SESSION_FORMATS), 10.0)
            if not data or (data[0] == 2 and len(data) != 9):
                raise InvalidDataError("Invalid Session formats characteristic")
            if data[0] == 2:
                self._session_formats = struct.unpack_from("<II", data, 1)

    def _init_uuid_function_map(self) -> None:
        """The native parser of each characteristic that firmware before 3.6.0 streams a signal on."""
        lib = self.lib
        self._uuid_function_map = {
            self._uuid(DataType.ECG): lib.processECGPackage,
            self._uuid(DataType.RESPIRATION): lib.processRespirationPackage,
            self._uuid(DataType.SKIN_TEMPERATURE): lib.processTemperaturePackage,
            self._uuid(DataType.MOTION): lib.processMotionPackage,
            self._uuid(DataType.RESERVED_3): lib.processActivityPackage,
            self._uuid(DataType.ORIENTATION): lib.processOrientationPackage,
            self._uuid(DataType.STEPS): lib.processStepsPackage,
            # RR shares the characteristic of HEART_RATE.
            self._uuid(DataType.HEART_RATE): lib.processHeartRatePackage,
            self._uuid(DataType.SOUND_VOLUME): lib.processSoundVolumePackage,
            self._uuid(DataType.PRESSURE): lib.processNasalCannulaPackage,
        }

    @staticmethod
    async def _stream(result: Any) -> AsyncIterator[Any]:
        """Accepts transport streams given as coroutines or as async iterators."""
        stream = await result if inspect.isawaitable(result) else result
        return cast(AsyncIterator[Any], stream)

    @staticmethod
    async def _consume_stream(stream: AsyncIterator[Any], handler: Callable[[Any], Any]) -> None:
        async for item in stream:
            handler(item)

    def _start_session_task(
        self,
        stream: AsyncIterator[Any],
        handler: Callable[[Any], Any],
        name: str,
        *,
        required: bool = True,
    ) -> None:
        """Consumes a stream of the session; a failure is reported and, for a required stream, ends the session."""
        task = asyncio.create_task(self._consume_stream(stream, handler))

        def _finished(done: asyncio.Task) -> None:
            if done.cancelled() or done.exception() is None:
                return
            if not self.is_connected:
                # Bleak streams do not fail with the link, so this is a handler, typically the delegate's
                # did_disconnect, which nothing else reports.
                logger.error("%s handler failed after the session ended", name, exc_info=done.exception())
                return
            error = TransportError(f"{name} failed: {done.exception()}")
            error.__cause__ = done.exception()
            if required:
                self._fail_operation_or_notify(error)
                self._schedule_reset(DisconnectReason.UNKNOWN_ERROR)
            else:
                self._notify_error(error)

        task.add_done_callback(_finished)
        self._notify_tasks.append(task)

    async def _setup_notifications(self, transport: AidlabTransport) -> None:
        commands = await asyncio.wait_for(
            self._stream(transport.notifications(self._COMMAND_CHARACTERISTIC)),
            timeout=10.0,
        )
        disconnects = await self._stream(transport.disconnections())
        battery_uuid = (
            "00002a19-0000-1000-8000-00805f9b34fb"
            if self._firmware >= (3, 6, 0)
            else "47366e80-cf3a-11e1-9ab4-0002a5d5c51b"
        )
        try:
            battery = await self._stream(transport.notifications(battery_uuid))
        except Exception as error:
            # The battery level is optional; the session works without it.
            self._notify_error(TransportError(f"Battery notifications failed: {error}"))
            battery = None

        # No await follows, so the session is connected before any stream is consumed.
        self._start_session_task(commands, self._did_receive_chunk, "Command notifications")
        self._start_session_task(disconnects, lambda _: self._did_disconnect(), "Disconnect monitoring")
        if battery is not None:
            self._start_session_task(
                battery, self._did_receive_state_of_charge, "Battery notifications", required=False
            )

    def _setup_unified_ble_callbacks(self) -> None:
        self._ble_send_cb = self._ble_send_callback_type(self._ble_send_callback)
        self._ble_ready_cb = self._ble_ready_callback_type(self._ble_ready_callback)
        self._ble_frame_result_cb = self._ble_frame_result_callback_type(self._ble_frame_result_callback)
        self.lib.AidlabSDK_set_ble_send_callback(self._ble_send_cb, self._aidlab_sdk_ptr)
        self.lib.AidlabSDK_set_ble_ready_callback(self._ble_ready_cb, self._aidlab_sdk_ptr)
        self.lib.AidlabSDK_set_ble_frame_result_callback(self._ble_frame_result_cb, self._aidlab_sdk_ptr)

    async def disconnect(self):
        """
        Disconnect from the device. Live streaming stops first: the device answers stop_collect after the live data it
        sent before, and stores what follows for synchronization, whereas closing the link at once loses the live data
        still in flight. Commands not yet sent, including ones issued meanwhile, fail with DisconnectedError unsent.
        """
        if not self.is_connected:
            return
        self._closing = True
        cancelled: BaseException | None = None
        try:
            # A collect in flight decides whether a live stop is needed. The stop takes the lock directly: every
            # command waiting for its turn fails unsent first.
            if self._streams_live or self._collection_changes:
                async with self._command_lock:
                    if self._streams_live and not self._disconnecting:
                        await self._stop_collect_locked()
        except asyncio.CancelledError as error:
            cancelled = error
        except Exception as error:
            if self.is_connected and not self._disconnecting:
                self._notify_error(error if isinstance(error, AidlabError) else TransportError(str(error)))
        # stop_collect may lose the link, and a disconnect that began meanwhile closes it itself; the field, unlike
        # the property, is not narrowed by the check above.
        if self._is_connected and not self._disconnecting:
            self._manual_disconnect_requested = True
            self._disconnecting = True
            await self._close_link(lambda: self._did_disconnect(DisconnectReason.APP_DISCONNECTED))
        if cancelled is not None:
            raise cancelled

    @asynccontextmanager
    async def _turn(self) -> AsyncIterator[None]:
        """The turn of one command. A command whose session ends, or whose app disconnects, before its turn fails
        without being sent."""
        if self._closing:
            raise DisconnectedError("Device disconnected before the command was sent")
        connected = self.is_connected and not self._disconnecting
        async with self._command_lock:
            if self._closing or (connected and (not self.is_connected or self._disconnecting)):
                raise DisconnectedError("Device disconnected before the command was sent")
            yield

    @asynccontextmanager
    async def _collection_turn(self) -> AsyncIterator[None]:
        """The turn of a collect or stop_collect, which disconnect waits for once it is in flight."""
        async with self._turn():
            self._collection_changes += 1
            try:
                yield
            finally:
                self._collection_changes -= 1

    async def _close_link(self, release: Callable[[], None]) -> None:
        """Closes the link once pending ACKs are written, then releases the session with `release`.

        A cancelled caller stops neither: a link left open would keep the device from advertising, and the address
        stays taken until the link is closed, so a new Device cannot share a link being torn down.
        """

        async def close() -> None:
            try:
                await self._drain_unobserved_ble_sends()
                await self._require_transport().disconnect()
            except Exception as error:
                logger.warning("Failed to close the link: %s", error)
            finally:
                release()

        await asyncio.shield(close())

    async def collect(
        self,
        data_types: list[DataType],
        data_types_to_store: Optional[List[DataType]] = None,
        events: Iterable[EventType] = (),
    ) -> int | None:
        """Configure live and autonomous collection and the events to report.

        Events are delivered live only when listed in `events`; events read through synchronization are always
        delivered. ACTIVITY adds activity to the live data and to a non-empty store list, PRESSURE_WEAR_STATE adds
        PRESSURE and EXERCISE adds MOTION and ORIENTATION to the live data, ECG and SLEEP run the detectors of
        Aidlab 2, and WEAR_STATE and USER need nothing. Exercises come only from live data. A
        collect that fails keeps the events of the previous one.
        Returns the PID of the collect process, or None on firmware before 3.6.0. Raises ValueError, and sends
        nothing, when the firmware does not support a requested data type or event.
        See https://www.aidlab.com/developer/docs/data-types-and-events.html#collecting-data
        """
        # One configuration at a time: a collect sets the events of the core before its command and restores them
        # when the command fails.
        async with self._collection_turn():
            if not self.is_connected or self._disconnecting:
                raise NotConnectedError("Device is not connected")
            live_flags = self._flags(DataType, data_types)
            store_flags = self._flags(DataType, data_types_to_store or [])
            events_flags = self._flags(EventType, events)
            unsupported = self.lib.AidlabSDK_unsupported_data_types(live_flags | store_flags, self._aidlab_sdk_ptr)
            unsupported_events = self.lib.AidlabSDK_unsupported_events(events_flags, self._aidlab_sdk_ptr)
            if unsupported or unsupported_events:
                names = sorted(data_type.name for data_type in DataType if unsupported >> data_type & 1)
                names += [event.name for event in EventType if unsupported_events >> event & 1]
                revision = self._require_firmware_revision()
                raise UnsupportedError(f"Firmware {revision} does not support: {', '.join(names)}")

            live, store, detectors = c_uint64(live_flags), c_uint64(store_flags), c_uint64(events_flags)
            self.lib.AidlabSDK_collect_flags(byref(live), byref(store), byref(detectors), self._aidlab_sdk_ptr)
            sdk = self._aidlab_sdk_ptr
            previous = self.lib.AidlabSDK_set_events(events_flags, sdk)
            try:
                if not self._uses_legacy_collection():
                    pid = await self._collect_locked(live.value, store.value, detectors.value)
                    self._streams_live = live.value != 0
                    return pid
                await self._configure_legacy_storage_locked(store.value)
                await self._collect_legacy(live.value)
                self._streams_live = live.value != 0
                return None
            except BaseException:
                # A disconnect destroys the core, and with it the events of the connection.
                if self._aidlab_sdk_ptr == sdk:
                    self.lib.AidlabSDK_set_events(previous, sdk)
                raise

    @staticmethod
    def _flags(kind: type[DataType] | type[EventType], values: Iterable[int]) -> int:
        """Collect flags set bit n for the data type or event type with value n.

        Raises ValueError for a value that is not a member of `kind`: its bit would fall outside the 64-bit mask.
        """
        flags = 0
        for value in values:
            flags |= 1 << kind(value)
        return flags

    @staticmethod
    def _data_types(flags: int) -> set[DataType]:
        """The data types whose bits `flags` sets; RESERVED_3 is activity, which collect adds for its event."""
        return {data_type for data_type in DataType if flags >> data_type & 1}

    async def start_synchronization(self) -> int | None:
        """Start sending data from internal memory. Returns the sync PID, or None on firmware before 2.2.18."""
        return await self._send_process_command(
            self._synchronization_start_command(), started_process_id=self._PROCESS_SYNC
        )

    async def stop_synchronization(self) -> int | None:
        """Stop sending data from internal memory.

        Returns the PID of the stopped sync process, or None when no synchronization runs or on firmware before 2.2.18.
        Returns only after the sync process exits, so a following `clear_synchronization` cannot meet it; raises on
        disconnect, after 6 seconds without acceptance, or after 90 seconds without exit following acceptance.
        Older firmware addressed by service PID allows 90 seconds for exit after delivery.
        """
        async with self._turn():
            if not self.is_connected or self._disconnecting:
                raise NotConnectedError("Device is not connected")
            if not self._has_processes():
                # Such firmware has no sync process to address; its shell stops the transfer.
                return await self._send_process_command_locked("sync stop")
            active_pid = self._active_process_pids.get(self._PROCESS_SYNC)
            if active_pid is None:
                return None
            if self._sends_to_service_pids():
                return await self._send_to_active_process_locked(
                    "sync stop", active_pid, timeout=self._SYNC_EXIT_TIMEOUT
                )
            # Without a running sync the shell accepts the stop with PID 0, and no `exited` follows. Otherwise the stop
            # ends with the sync's `exited`: Aidlab 1 from 3.7.115 rejects `sync clear` until the sync has exited.
            return (
                await self._send_process_command_locked(
                    "sync stop", started_process_id=self._PROCESS_SYNC, wait_for_exit=True
                )
                or None
            )

    async def clear_synchronization(self) -> int | None:
        """Clear data stored for synchronization. Returns the PID, or None on firmware before 2.2.18."""
        return await self._send_process_command("sync clear", started_process_id=self._PROCESS_SYNC)

    async def stop_collect(self) -> int | None:
        """Stop live streaming without changing autonomous storage configuration.

        Returns the PID of the collect process, or None on firmware before 3.6.0.
        See https://www.aidlab.com/developer/docs/data-types-and-events.html#collecting-data
        """
        async with self._collection_turn():
            return await self._stop_collect_locked()

    async def _stop_collect_locked(self) -> int | None:
        if self._uses_legacy_collection():
            await self._stop_collect_legacy()
            self._streams_live = False
            return None
        collect_pid = self._active_process_pids.get(self._PROCESS_COLLECT)
        if collect_pid is None or not self._sends_to_service_pids():
            pid = await self._send_process_command_locked("collect off", started_process_id=self._PROCESS_COLLECT)
        else:
            pid = await self._send_process_command_locked("collect off", process_id=collect_pid)
        self._streams_live = False
        return pid

    @property
    def _firmware(self) -> tuple[int, ...]:
        # The core accepts only X.Y.Z revisions.
        return _version(self._require_firmware_revision())

    def _uses_legacy_collection(self) -> bool:
        return self._firmware < (3, 6, 0)

    def _has_processes(self) -> bool:
        """Firmware since 2.2.18 runs commands as processes and reports their lifecycle."""
        return self._firmware >= (2, 2, 18)

    def _sends_to_service_pids(self) -> bool:
        """Aidlab 1 up to 3.7.113 takes a new process slot for every `collect` sent to PID 0, and four exhaust its
        process table, so commands for its running collect or sync go to their PIDs."""
        return self._firmware <= (3, 7, 113)

    def _has_collect_auto_sync_bug(self) -> bool:
        return (3, 7, 84) <= self._firmware <= (3, 7, 110)

    def _synchronization_start_command(self) -> str:
        if self._session_formats is not None:
            return "sync fast --accept=cbor"
        return "sync fast" if self._firmware >= (3, 7, 83) else "sync start"

    async def set_time(self, timestamp: int):
        """Sets the time on the device. Raises when the write fails."""
        message = timestamp.to_bytes(4, "little", signed=False)
        try:
            await self._require_transport().write_char(
                self._CURRENT_TIME_CHARACTERISTIC,
                message,
                response=True,
            )
        except AidlabError:
            raise
        except Exception as error:
            raise TransportError(str(error)) from error

    async def get_time(self, timeout: float = 10.0) -> int:
        """Reads the current device time as a Unix timestamp (seconds)."""
        if not self._uses_v4_protocol():
            raise UnsupportedError(
                "Current Time read (0x2A2B) is not supported on this firmware. Aidlab 1 supports set_time() write only."
            )

        try:
            raw = await asyncio.wait_for(
                self._require_transport().read_char(self._CURRENT_TIME_CHARACTERISTIC),
                timeout=max(0.1, float(timeout)),
            )
        except AidlabError:
            raise
        except asyncio.TimeoutError as error:
            raise AidlabTimeoutError(TimeoutStage.COMMAND, "Timed out reading device time") from error
        except Exception as error:
            raise TransportError(str(error)) from error

        if not raw or len(raw) < 4:
            raise InvalidDataError(f"Current Time read failed: expected at least 4 bytes, got {len(raw) if raw else 0}")
        return int.from_bytes(bytes(raw[:4]), "little", signed=False)

    async def send(self, payload: str | bytes, process_id: int = 0):
        """
        Sends a payload to the device (e.g. to change LED brightness).
        payload: String or bytes to send
        process_id: runtime destination PID for routing; use 0 for shell/system commands
        An empty payload closes the process's stdin (end of file).
        Payloads go out in call order after the command in flight. Raises when the payload does not reach the
        device; the process lifecycle arrives through callbacks.
        """
        if not 0 <= process_id <= 0xFFFF:
            raise InvalidArgumentError(f"Invalid process ID {process_id}")
        if not self.is_connected:
            raise NotConnectedError("Device is not connected")
        async with self._turn():
            await self._send_payload(payload, process_id=process_id)

    async def _send_payload(self, payload: str | bytes, process_id: int, *, process_command: bool = False):
        """Sends one frame and returns once it reached the device: written, and on protocol v4 acknowledged.

        The caller holds the command lock.
        """
        if isinstance(payload, str):
            payload_bytes = payload.encode("utf-8")
            if not payload_bytes.endswith(b"\0"):
                payload_bytes += b"\0"
        else:
            payload_bytes = payload
        # A command that waited for the lock may find the session over; the core is gone with it.
        if not self.is_connected or self._disconnecting:
            raise NotConnectedError("Device is not connected")

        # Legacy frames include the header in the 16-bit length. V4 limits the payload.
        limit = (1 << 31) - 1
        if self._uses_v4_protocol():
            limit = 4096
        elif self._has_processes():
            limit = 65535 - 7
        elif self._firmware >= (2, 2, 5):
            limit = 65535 - 5
        if len(payload_bytes) > limit:
            raise PayloadTooLargeError(limit)
        data_array = _native_bytes(payload_bytes)
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(
                "AidlabSDK_send -> destination_pid=%d, bytes=%d, hex=%s%s",
                process_id,
                len(payload_bytes),
                payload_bytes[:64].hex(),
                "…" if len(payload_bytes) > 64 else "",
            )

        # The core hands the frame to the send callback within the call.
        self._command_frame_requested = True
        try:
            send_function = self.lib.AidlabSDK_send_process_command if process_command else self.lib.AidlabSDK_send
            send_function(data_array, len(payload_bytes), process_id, self._aidlab_sdk_ptr)
        finally:
            self._command_frame_requested = False
            frame, self._command_frame = self._command_frame, None
        if frame is None:
            # The core emitted no frame and reported why through the error callback.
            raise AidlabError("AidlabSDK_send rejected BLE payload before transmission")

        await self._wait_for_frame(frame)

    @staticmethod
    async def _wait_for_frame(frame: asyncio.Future[None]) -> None:
        # A v4 frame owns the command lock until its ACK, rejection or disconnect.
        # wait() lets the frame finish even if the caller cancels more than once.
        cancelled = None
        while not frame.done():
            try:
                await asyncio.wait((frame,))
            except asyncio.CancelledError as error:
                cancelled = error
        if cancelled is not None:
            cause = None if frame.cancelled() else frame.exception()
            raise cancelled from cause
        frame.result()

    async def _send_process_command(
        self,
        command: str | bytes,
        process_id: int = 0,
        timeout: float = 6.0,
        spawned_process_id: int | None = None,
        started_process_id: int | None = None,
        wait_for_exit: bool = False,
    ) -> int | None:
        async with self._turn():
            return await self._send_process_command_locked(
                command,
                process_id=process_id,
                timeout=timeout,
                spawned_process_id=spawned_process_id,
                started_process_id=started_process_id,
                wait_for_exit=wait_for_exit,
            )

    async def _send_process_command_locked(
        self,
        command: str | bytes,
        process_id: int = 0,
        timeout: float = 6.0,
        spawned_process_id: int | None = None,
        started_process_id: int | None = None,
        wait_for_exit: bool = False,
    ) -> int | None:
        result = await self._send_process_command_result_locked(
            command,
            process_id=process_id,
            timeout=timeout,
            spawned_process_id=spawned_process_id,
            started_process_id=started_process_id,
            wait_for_exit=wait_for_exit,
        )
        if process_id != 0:
            return process_id
        if result is None:
            return None
        if not result.accepted:
            raise CommandRejectedError(self._command_name(command), result.rejection_reason)
        return result.pid

    @staticmethod
    def _command_name(command: str | bytes) -> str:
        """The first word of a command, e.g. "collect", which names it in a rejection."""
        text = command if isinstance(command, str) else command.decode("utf-8", "replace")
        return text.split(" ", 1)[0].rstrip("\0")

    async def _send_process_command_result(
        self,
        command: str | bytes,
        process_id: int = 0,
        timeout: float = 6.0,
        expected_payload: tuple[int, bytes] | None = None,
        spawned_process_id: int | None = None,
        started_process_id: int | None = None,
        wait_for_exit: bool = False,
    ) -> _SystemProcessResult | None:
        async with self._turn():
            return await self._send_process_command_result_locked(
                command,
                process_id=process_id,
                timeout=timeout,
                expected_payload=expected_payload,
                spawned_process_id=spawned_process_id,
                started_process_id=started_process_id,
                wait_for_exit=wait_for_exit,
            )

    async def _send_process_command_result_locked(  # noqa: C901 - one transaction owns all lifecycle cleanup
        self,
        command: str | bytes,
        process_id: int = 0,
        timeout: float = 6.0,
        expected_payload: tuple[int, bytes] | None = None,
        spawned_process_id: int | None = None,
        started_process_id: int | None = None,
        wait_for_exit: bool = False,
    ) -> _SystemProcessResult | None:
        loop = asyncio.get_running_loop()
        # Firmware before 2.2.18 answers commands without a process lifecycle.
        expects_shell_response = process_id == 0 and self._has_processes()
        response_future: asyncio.Future[_SystemProcessResult] = loop.create_future()
        spawned_process_future = loop.create_future() if spawned_process_id is not None else None
        exit_future = loop.create_future() if wait_for_exit and expects_shell_response else None
        pending_command = _PendingProcessCommand(
            response_future=response_future,
            started_process_id=started_process_id,
            spawned_process_id=spawned_process_id,
            spawned_process_future=spawned_process_future,
            exit_future=exit_future,
            response_received=not expects_shell_response,
            starts_sync=spawned_process_id == self._PROCESS_SYNC or command == self._synchronization_start_command(),
        )
        payload_waiter = None
        if expected_payload is not None:
            payload_waiter = _PayloadWaiter(
                process_id=expected_payload[0],
                payload=expected_payload[1],
                future=loop.create_future(),
            )
            self._payload_waiters.append(payload_waiter)
        if expects_shell_response or spawned_process_future is not None:
            self._pending_process_command = pending_command
        deadline = loop.time() + max(0.1, float(timeout))
        try:
            await self._send_payload(
                command,
                process_id=process_id,
                process_command=process_id != 0,
            )
            if expects_shell_response:
                result = await asyncio.wait_for(response_future, timeout=max(0.0, deadline - loop.time()))
            else:
                result = None
            if result is None or result.accepted:
                if spawned_process_future is not None:
                    # Firmware 3.7.84-3.7.110 starts a sync with collect and refuses it while another sync runs;
                    # the collect succeeded either way.
                    await asyncio.wait_for(spawned_process_future, timeout=max(0.0, deadline - loop.time()))
                if payload_waiter is not None:
                    await asyncio.wait_for(payload_waiter.future, timeout=max(0.0, deadline - loop.time()))
                if exit_future is not None and result is not None and result.pid != 0:
                    assert pending_command.exit_deadline is not None
                    exited = await asyncio.wait_for(
                        exit_future, timeout=max(0.0, pending_command.exit_deadline - loop.time())
                    )
                    if exited.status != self._SYSTEM_EXITED:
                        raise CommandRejectedError(self._command_name(command), exited.rejection_reason)
        except AidlabError:
            raise
        except asyncio.TimeoutError as error:
            if pending_command.exit_deadline is not None:
                raise AidlabTimeoutError(TimeoutStage.PROCESS_EXIT, "Timed out waiting for process exit") from error
            expected = " and process payload" if expected_payload is not None else ""
            raise AidlabTimeoutError(
                TimeoutStage.COMMAND, f"Timed out waiting for command lifecycle{expected} for {command!r}"
            ) from error
        finally:
            if self._pending_process_command is pending_command:
                self._pending_process_command = None
            if not response_future.done():
                response_future.cancel()
            if spawned_process_future is not None and not spawned_process_future.done():
                spawned_process_future.cancel()
            if exit_future is not None:
                for waiter in list(self._lifecycle_waiters):
                    if waiter.future is exit_future:
                        self._lifecycle_waiters.remove(waiter)
                if not exit_future.done():
                    exit_future.cancel()
            if payload_waiter is not None:
                with suppress(ValueError):
                    self._payload_waiters.remove(payload_waiter)
                if not payload_waiter.future.done():
                    payload_waiter.future.cancel()

        return result

    async def _send_to_active_process_locked(
        self,
        command: str | bytes,
        pid: int,
        timeout: float = 6.0,
    ) -> int | None:
        loop = asyncio.get_running_loop()
        waiter = _LifecycleWaiter(pid=pid, future=loop.create_future())
        self._lifecycle_waiters.append(waiter)
        try:
            await self._send_payload(command, process_id=pid, process_command=True)
            result = await asyncio.wait_for(waiter.future, timeout=max(0.1, float(timeout)))
        except AidlabError:
            raise
        except asyncio.TimeoutError as error:
            raise AidlabTimeoutError(TimeoutStage.PROCESS_EXIT, f"Timed out waiting for PID {pid} to exit") from error
        finally:
            with suppress(ValueError):
                self._lifecycle_waiters.remove(waiter)
            if not waiter.future.done():
                waiter.future.cancel()

        if result.status != self._SYSTEM_EXITED:
            raise CommandRejectedError(self._command_name(command), result.rejection_reason)
        return pid

    def _create(self, firmware_revision: str):
        self.lib = self._load_aidlab_sdk()

        # Setting up type of variables and return values
        self._setup_ctypes()

        firmware_bytes = firmware_revision.encode("utf-8")
        if len(firmware_bytes) == 0:
            raise InvalidDataError("AidlabSDK_create requires a non-empty firmware revision string")

        self._aidlab_sdk_ptr = self.lib.AidlabSDK_create(_native_bytes(firmware_bytes), len(firmware_bytes))
        if not self._aidlab_sdk_ptr:
            raise UnsupportedFirmwareError(firmware_revision)

        self._configure_data_callbacks()
        self.lib.AidlabSDK_set_payload_callback(self._received_message_c_callback, self._aidlab_sdk_ptr)
        self.lib.AidlabSDK_set_process_error_callback(self._process_error_c_callback, self._aidlab_sdk_ptr)
        self.lib.AidlabSDK_set_error_callback(self._error_c_callback, None, self._aidlab_sdk_ptr)

        self.lib.AidlabSDK_init_synchronization_callbacks(
            self._sync_state_c_callback,
            self._unsynchronized_size_c_callback,
            self._aidlab_sdk_ptr,
        )

    def _configure_data_callbacks(self) -> None:
        self.lib.AidlabSDK_init_callbacks(
            self._ecg_c_callback,
            self._respiration_c_callback,
            self._temperature_c_callback,
            self._accelerometer_c_callback,
            self._gyroscope_c_callback,
            self._magnetometer_c_callback,
            self._battery_c_callback,
            self._steps_c_callback,
            self._orientation_c_callback,
            self._quaternion_c_callback,
            self._respiration_rate_c_callback,
            self._heart_rate_c_callback,
            self._rr_c_callback,
            self._sound_volume_c_callback,
            self._pressure_c_callback,
            self._body_position_c_callback,
            self._signal_quality_c_callback,
            self._eda_c_callback,
            self._gps_c_callback,
            self._event_c_callback,
            self._aidlab_sdk_ptr,
        )

    async def _collect_locked(self, live_flags: int, sync_flags: int, events_flags: int) -> int | None:
        if self._firmware >= (3, 7, 80):
            # Firmware since 3.7.80 takes the flags as 32-bit hex words, which keep higher signal bits.
            live_hex = f"{(live_flags & 0xFFFFFFFF):08X}"
            sync_hex = f"{(sync_flags & 0xFFFFFFFF):08X}"
            prefix = "collect"
            if self._session_formats is not None:
                live_mask, store_mask = self._session_formats
                if live_flags & live_mask or sync_flags & store_mask:
                    prefix += " --format=cbor"
            collect_command = f"{prefix} flags {live_hex} {sync_hex}"
            if self._firmware >= (4, 0, 0):
                # Aidlab 2 takes its detectors as a third mask; each command replaces it, so 0 turns them off.
                collect_command += f" {events_flags:08X}"

            collect_pid = self._active_process_pids.get(self._PROCESS_COLLECT, 0)
            return await self._send_process_command_locked(
                collect_command,
                process_id=collect_pid if self._sends_to_service_pids() else 0,
                spawned_process_id=self._PROCESS_SYNC if self._has_collect_auto_sync_bug() else None,
                started_process_id=self._PROCESS_COLLECT,
            )

        # Earlier firmware takes the flags as big-endian binary words.
        command = (
            b"collect on " + (live_flags & 0xFFFFFFFF).to_bytes(4, "big") + (sync_flags & 0xFFFFFFFF).to_bytes(4, "big")
        )
        return await self._send_process_command_locked(
            command,
            process_id=self._active_process_pids.get(self._PROCESS_COLLECT, 0),
            started_process_id=self._PROCESS_COLLECT,
        )

    async def _collect_legacy(self, live_flags: int):
        # A new configuration replaces the streams of the previous one.
        await self._stop_collect_legacy()
        # The session may have ended during an await of the collect, and its streams with it.
        if not self.is_connected:
            raise NotConnectedError("Device is not connected")

        data_types_uuids = {self._uuid(data_type) for data_type in self._data_types(live_flags)}

        for uuid in data_types_uuids:
            parser = self._uuid_function_map.get(uuid)
            if parser is not None:

                async def _consume(uuid: str, parser=parser) -> None:
                    try:
                        async for payload in await self._stream(self._require_transport().notifications(uuid)):
                            parser(_native_bytes(payload), len(payload), self._aidlab_sdk_ptr)
                    except Exception as error:
                        self._notify_error(TransportError(f"Notifications of {uuid} failed: {error}"))

                self._legacy_notify_tasks[uuid] = asyncio.create_task(_consume(uuid))

    async def _configure_legacy_storage_locked(self, store_flags: int) -> None:
        """Firmware 2.2.6-3.5.x stores the signals whose flags `sync enable` sets. Earlier firmware stores every
        signal (2.2.2-2.2.4) or asks for each flag interactively (2.2.5)."""
        if self._firmware < (2, 2, 6):
            return
        storage_signals = (
            ("ecg", {DataType.ECG}),
            ("respir", {DataType.RESPIRATION, DataType.RESPIRATION_RATE}),
            ("temper", {DataType.SKIN_TEMPERATURE}),
            ("heartR", {DataType.HEART_RATE, DataType.RR}),
            ("orient", {DataType.ORIENTATION, DataType.BODY_POSITION}),
            ("accel", {DataType.MOTION}),
            ("activi", {DataType.RESERVED_3}),
            ("steps", {DataType.STEPS}),
        )
        supported = set().union(*(aliases for _, aliases in storage_signals))
        requested = self._data_types(store_flags)
        unsupported = requested - supported
        if unsupported:
            names = ", ".join(sorted(data_type.name for data_type in unsupported))
            raise UnsupportedError(f"Firmware {self._require_firmware_revision()} cannot store: {names}")

        for token, aliases in storage_signals:
            action = "enable" if requested & aliases else "disable"
            result = await self._send_process_command_result_locked(
                f"sync {action} {token}",
                expected_payload=(self._PROCESS_SYNC, b"RECEIVED"),
                started_process_id=self._PROCESS_SYNC,
            )
            # Firmware without processes confirms the command only with RECEIVED.
            if result is not None and not result.accepted:
                raise CommandRejectedError("sync", result.rejection_reason)

    async def _stop_collect_legacy(self) -> None:
        tasks = list(self._legacy_notify_tasks.values())
        self._legacy_notify_tasks.clear()
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    def _did_receive_state_of_charge(self, data: bytes):
        self.lib.AidlabSDK_process_battery_package(_native_bytes(data), len(data), self._aidlab_sdk_ptr)

    def _did_receive_chunk(self, data: bytes):
        """Process BLE chunk"""
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug("BLE chunk <- bytes=%d, hex=%s%s", len(data), data[:64].hex(), "…" if len(data) > 64 else "")
        self.lib.AidlabSDK_process_ble_chunk(_native_bytes(data), len(data), self._aidlab_sdk_ptr)

    def _setup_ctypes(self):
        self.lib.AidlabSDK_create.argtypes = [POINTER(c_uint8), c_int]
        self.lib.AidlabSDK_create.restype = POINTER(AidlabSDKPointer)

        self.lib.AidlabSDK_destroy.argtypes = [c_void_p]
        self.lib.AidlabSDK_destroy.restype = None

        self.lib.AidlabSDK_process_battery_package.argtypes = [POINTER(c_uint8), c_int, c_void_p]
        self.lib.AidlabSDK_process_battery_package.restype = None

        self.lib.AidlabSDK_init_callbacks.argtypes = [
            self._sample_time_callback_type,
            self._sample_time_callback_type,
            self._sample_time_callback_type,
            self._accelerometer_callback_type,
            self._gyroscope_callback_type,
            self._magnetometer_callback_type,
            self._battery_callback_type,
            self._steps_callback_type,
            self._orientation_callback_type,
            self._quaternion_callback_type,
            self._respiration_rate_callback_type,
            self._heart_rate_callback_type,
            self._rr_callback_type,
            self._sound_volume_callback_type,
            self._pressure_callback_type,
            self._body_position_callback_type,
            self._signal_quality_callback_type,
            self._eda_callback_type,
            self._gps_callback_type,
            self._event_callback_type,
            c_void_p,
        ]
        self.lib.AidlabSDK_init_callbacks.restype = None

        self.lib.AidlabSDK_unsupported_data_types.argtypes = [c_uint64, c_void_p]
        self.lib.AidlabSDK_unsupported_data_types.restype = c_uint64
        self.lib.AidlabSDK_unsupported_events.argtypes = [c_uint64, c_void_p]
        self.lib.AidlabSDK_unsupported_events.restype = c_uint64
        self.lib.AidlabSDK_collect_flags.argtypes = [POINTER(c_uint64), POINTER(c_uint64), POINTER(c_uint64), c_void_p]
        self.lib.AidlabSDK_collect_flags.restype = None
        self.lib.AidlabSDK_set_events.argtypes = [c_uint64, c_void_p]
        self.lib.AidlabSDK_set_events.restype = c_uint64

        self.lib.AidlabSDK_init_synchronization_callbacks.argtypes = [
            self._sync_state_callback_type,
            self._unsynchronized_size_callback_type,
            c_void_p,
        ]
        self.lib.AidlabSDK_init_synchronization_callbacks.restype = None

        # Legacy

        self.lib.processECGPackage.argtypes = [POINTER(c_uint8), c_int, c_void_p]
        self.lib.processECGPackage.restype = None

        self.lib.processTemperaturePackage.argtypes = [POINTER(c_uint8), c_int, c_void_p]
        self.lib.processTemperaturePackage.restype = None

        self.lib.processMotionPackage.argtypes = [POINTER(c_uint8), c_int, c_void_p]
        self.lib.processMotionPackage.restype = None

        self.lib.processRespirationPackage.argtypes = [POINTER(c_uint8), c_int, c_void_p]
        self.lib.processRespirationPackage.restype = None

        self.lib.processActivityPackage.argtypes = [POINTER(c_uint8), c_int, c_void_p]
        self.lib.processActivityPackage.restype = None

        self.lib.processStepsPackage.argtypes = [POINTER(c_uint8), c_int, c_void_p]
        self.lib.processStepsPackage.restype = None

        self.lib.processOrientationPackage.argtypes = [POINTER(c_uint8), c_int, c_void_p]
        self.lib.processOrientationPackage.restype = None

        self.lib.processHeartRatePackage.argtypes = [POINTER(c_uint8), c_int, c_void_p]
        self.lib.processHeartRatePackage.restype = None

        self.lib.processNasalCannulaPackage.argtypes = [POINTER(c_uint8), c_int, c_void_p]
        self.lib.processNasalCannulaPackage.restype = None

        self.lib.processSoundVolumePackage.argtypes = [POINTER(c_uint8), c_int, c_void_p]
        self.lib.processSoundVolumePackage.restype = None

        self.lib.AidlabSDK_set_payload_callback.argtypes = [self._message_callback_type, c_void_p]
        self.lib.AidlabSDK_set_payload_callback.restype = None

        self.lib.AidlabSDK_set_process_error_callback.argtypes = [self._process_error_callback_type, c_void_p]
        self.lib.AidlabSDK_set_process_error_callback.restype = None

        self.lib.AidlabSDK_set_error_callback.argtypes = [self._error_callback_type, c_void_p, c_void_p]
        self.lib.AidlabSDK_set_error_callback.restype = None

        self.lib.AidlabSDK_set_ble_send_callback.argtypes = [self._ble_send_callback_type, c_void_p]
        self.lib.AidlabSDK_set_ble_send_callback.restype = None

        self.lib.AidlabSDK_set_ble_ready_callback.argtypes = [self._ble_ready_callback_type, c_void_p]
        self.lib.AidlabSDK_set_ble_ready_callback.restype = None

        self.lib.AidlabSDK_set_ble_frame_result_callback.argtypes = [self._ble_frame_result_callback_type, c_void_p]
        self.lib.AidlabSDK_set_ble_frame_result_callback.restype = None

        self.lib.AidlabSDK_process_ble_chunk.argtypes = [POINTER(c_uint8), c_int, c_void_p]
        self.lib.AidlabSDK_process_ble_chunk.restype = None

        # AidlabSDK_send is the modern unified API for all protocol versions
        self.lib.AidlabSDK_send.argtypes = [POINTER(c_uint8), c_int, c_int, c_void_p]
        self.lib.AidlabSDK_send.restype = None
        self.lib.AidlabSDK_send_process_command.argtypes = [POINTER(c_uint8), c_int, c_int, c_void_p]
        self.lib.AidlabSDK_send_process_command.restype = None

    def _event_callback(self, _, past, native_event):
        native = native_event.contents
        common: dict[str, Any] = {
            # The core reports a missing confidence with a negative value.
            "confidence": native.confidence if native.confidence >= 0 else None,
        }
        event: DeviceEvent | None
        if native.type == 0:  # eventTypeWearState
            event = WearStateEvent(**common, wear_state=WearState(native.code))
        elif native.type == 1:  # eventTypePressureWearState
            event = PressureWearStateEvent(**common, wear_state=WearState(native.code))
        elif native.type == 2:  # eventTypeUser
            event = UserEvent(**common)
        elif native.type == 3:  # eventTypeExercise
            # An exercise this SDK does not know is not delivered.
            event = ExerciseEvent(**common, exercise=Exercise(native.code)) if native.code in _EXERCISES else None
        elif native.type == 4:  # eventTypeActivity
            event = ActivityEvent(**common, activity=ActivityType(native.code))
        else:
            event = _analysis_event(native, common)
        if event is None:
            # Event types this SDK does not know are not delivered.
            return
        self._require_delegate().did_receive_event(
            self, native.timestamp, native.end_timestamp or None, bool(past), event
        )

    def _context(self, past: bool) -> tuple[Acquisition, TimeOrigin]:
        """Where a reading comes from: synchronized data always carries device time."""
        return _SYNC if past else self._live

    def _ecg_callback(self, _, past, timestamp, value):
        self.measurements.ecg._emit(ECGSample(self.address, timestamp, *self._context(past), value))

    def _respiration_callback(self, _, past, timestamp, value):
        self.measurements.respiration._emit(Respiration(self.address, timestamp, *self._context(past), value))

    def _battery_callback(self, _, state_of_charge):
        self._require_delegate().did_receive_battery_level(self, state_of_charge)

    def _temperature_callback(self, _, past, timestamp, value):
        self.measurements.skin_temperature._emit(SkinTemperature(self.address, timestamp, *self._context(past), value))

    def _accelerometer_callback(self, _, past, timestamp, ax, ay, az):
        self.measurements.accelerometer._emit(Acceleration(self.address, timestamp, *self._context(past), ax, ay, az))

    def _gyroscope_callback(self, _, past, timestamp, gx, gy, gz):
        self.measurements.gyroscope._emit(Gyroscope(self.address, timestamp, *self._context(past), gx, gy, gz))

    def _magnetometer_callback(self, _, past, timestamp, mx, my, mz):
        self.measurements.magnetometer._emit(Magnetometer(self.address, timestamp, *self._context(past), mx, my, mz))

    def _orientation_callback(self, _, past, timestamp, roll, pitch, yaw):
        self.measurements.orientation._emit(
            Orientation(self.address, timestamp, *self._context(past), roll, pitch, yaw)
        )

    def _quaternion_callback(self, _, past, timestamp, qw, qx, qy, qz):
        self.measurements.quaternion._emit(Quaternion(self.address, timestamp, *self._context(past), qw, qx, qy, qz))

    def _body_position_callback(self, _, past, timestamp, body_position: int):
        self.measurements.body_position._emit(
            BodyPositionSample(self.address, timestamp, *self._context(past), BodyPosition(body_position))
        )

    def _steps_callback(self, _, past, timestamp, value):
        self.measurements.steps._emit(Steps(self.address, timestamp, *self._context(past), value))

    def _heart_rate_callback(self, _, past, timestamp, heart_rate):
        self.measurements.heart_rate._emit(HeartRate(self.address, timestamp, *self._context(past), heart_rate))

    def _rr_callback(self, _, past, timestamp, rr):
        self.measurements.rr._emit(RRInterval(self.address, timestamp, *self._context(past), rr))

    def _respiration_rate_callback(self, _, past, timestamp, value):
        self.measurements.respiration_rate._emit(RespirationRate(self.address, timestamp, *self._context(past), value))

    def _pressure_callback(self, _, past, timestamp, value):
        self.measurements.pressure._emit(NasalPressure(self.address, timestamp, *self._context(past), value))

    def _sound_volume_callback(self, _, past, timestamp, sound_volume):
        self.measurements.sound_volume._emit(SoundVolume(self.address, timestamp, *self._context(past), sound_volume))

    def _received_message_callback(self, _, pid, payload_ptr, payload_length, options):
        payload_bytes = string_at(payload_ptr, payload_length) if payload_ptr and payload_length else b""

        self._notify_process_command_waiters(int(pid), payload_bytes)
        self._notify_payload_waiters(int(pid), payload_bytes)

        self._require_delegate().did_receive_process_output(self, int(pid), payload_bytes, int(options))

    def _process_error_callback(self, _, pid, payload_ptr, payload_length, options):
        payload_bytes = string_at(payload_ptr, payload_length) if payload_ptr and payload_length else b""
        self._require_delegate().did_receive_process_error(self, int(pid), payload_bytes, int(options))

    def _notify_payload_waiters(self, pid: int, payload: bytes) -> None:
        if not self._payload_waiters:
            return

        for waiter in self._payload_waiters:
            expected_pid = self._active_process_pids.get(waiter.process_id, 0)
            if not waiter.future.done() and pid == expected_pid and waiter.payload == payload:
                waiter.future.set_result(None)
                break

    def _notify_process_command_waiters(  # noqa: C901 - dispatches the complete process lifecycle
        self, pid: int, payload: bytes
    ) -> None:
        if not payload or pid != 0 or not self._has_processes():
            return

        result = self._parse_system_process_information(payload)
        if result is None:
            return

        self._update_active_processes(result)

        pending = self._pending_process_command
        if result.status in (self._SYSTEM_ACCEPTED, self._SYSTEM_REJECTED):
            target_future = None
            if pending is not None and not pending.response_received:
                if pending.answers(result):
                    pending.response_received = True
                    target_future = pending.response_future
                    if result.accepted and result.pid != 0 and pending.exit_future is not None:
                        pending.exit_deadline = asyncio.get_running_loop().time() + self._SYNC_EXIT_TIMEOUT
                        # Registered here, not after the await: `exited` can follow in the same notification.
                        self._lifecycle_waiters.append(_LifecycleWaiter(pid=result.pid, future=pending.exit_future))
            elif (
                pending is not None
                and pending.spawned_process_future is not None
                and (result.status == self._SYSTEM_REJECTED or result.process_id == pending.spawned_process_id)
            ):
                target_future = pending.spawned_process_future

            if target_future is not None and not target_future.done():
                # Acceptance can precede both START and a disconnect within the same BLE notification.
                if (
                    pending
                    and pending.starts_sync
                    and result.accepted
                    and result.pid
                    and result.process_id == self._PROCESS_SYNC
                ):
                    accepted = getattr(self._delegate, "sync_did_accept", None)
                    if accepted:
                        accepted(self, result.pid)
                target_future.set_result(result)

        # A sync stop waits for `exited`; `accepted` keeps it waiting, and `rejected` or kill_failure fails it, as the
        # 2.8.0 model answers `kill`.
        if result.status != self._SYSTEM_ACCEPTED:
            for waiter in self._lifecycle_waiters:
                if not waiter.future.done() and waiter.pid == result.pid:
                    # The send may still be in progress. wait_for(..., 0) accepts an already completed future.
                    if pending and waiter.future is pending.exit_future:
                        assert pending.exit_deadline is not None
                        if asyncio.get_running_loop().time() >= pending.exit_deadline:
                            break
                    waiter.future.set_result(result)
                    break

        if result.status == self._SYSTEM_EXITED and self._delegate is not None:
            callback = getattr(self._delegate, "process_did_exit", None)
            if callable(callback):
                callback(self, result.pid, result.detail)

    def _update_active_processes(self, result: _SystemProcessResult) -> None:
        if result.status == self._SYSTEM_EXITED:
            # Aidlab 1 up to 3.7.110 reports an ended collect process with process ID 1; the PID is unique.
            for process_id, pid in list(self._active_process_pids.items()):
                if pid == result.pid:
                    del self._active_process_pids[process_id]
        # An `accepted` with PID 0 names no process, e.g. `sync stop` without a sync.
        elif (
            result.status == self._SYSTEM_ACCEPTED
            and result.pid != 0
            and result.process_id in (self._PROCESS_COLLECT, self._PROCESS_SYNC)
        ):
            self._active_process_pids[result.process_id] = result.pid

    @classmethod
    def _parse_system_process_information(cls, payload: bytes) -> _SystemProcessResult | None:
        status = payload[0]
        if status not in (
            cls._SYSTEM_ACCEPTED,
            cls._SYSTEM_REJECTED,
            cls._SYSTEM_EXITED,
            cls._SYSTEM_KILL_FAILURE,
        ):
            return None

        if len(payload) >= 4:
            pid = int(payload[1]) | (int(payload[2]) << 8)
            raw_process_id = int(payload[3])
            process_id = raw_process_id if raw_process_id < 0x80 else raw_process_id - 0x100
        else:
            pid = 0
            process_id = None
        # Aidlab 1 and released firmware don't send the reason of `rejected` or the exit status of `exited`.
        detail = int(payload[4]) if len(payload) >= 5 else None

        return _SystemProcessResult(status=status, pid=pid, process_id=process_id, detail=detail)

    def _signal_quality_callback(self, _, past, timestamp, value):
        self.measurements.signal_quality._emit(SignalQuality(self.address, timestamp, *self._context(past), value))

    def _eda_callback(self, _, past, timestamp, conductance):
        self.measurements.eda._emit(EDA(self.address, timestamp, *self._context(past), conductance))

    def _gps_callback(self, _, past, timestamp, latitude, longitude, altitude, speed, heading, hdop):
        self.measurements.gps._emit(
            GPSFix(self.address, timestamp, *self._context(past), latitude, longitude, altitude, speed, heading, hdop)
        )

    # Synchronization

    def _sync_state_did_change(self, _, sync_state):
        try:
            sync_state = SyncState(sync_state)
        except ValueError:
            return
        self._require_delegate().sync_state_did_change(self, sync_state)

    def _did_receive_unsynchronized_size(self, _, unsynchronized_size, sync_bytes_per_second):
        self._require_delegate().did_receive_unsynchronized_size(self, unsynchronized_size, sync_bytes_per_second)

    _LEGACY_UUIDS: Dict[DataType, str] = {
        DataType.ECG: "46366e80-cf3a-11e1-9ab4-0002a5d5c51b",
        DataType.RESPIRATION: "48366e80-cf3a-11e1-9ab4-0002a5d5c51b",
        DataType.SKIN_TEMPERATURE: "45366e80-cf3a-11e1-9ab4-0002a5d5c51b",
        DataType.RESERVED_3: "61366e80-cf3a-11e1-9ab4-0002a5d5c51b",
        DataType.STEPS: "62366e80-cf3a-11e1-9ab4-0002a5d5c51b",
        DataType.SOUND_VOLUME: "52366e80-cf3a-11e1-9ab4-0002a5d5c51b",
        DataType.PRESSURE: "53366e80-cf3a-11e1-9ab4-0002a5d5c51b",
        DataType.HEART_RATE: "00002a37-0000-1000-8000-00805f9b34fb",
        DataType.ORIENTATION: "63366e80-cf3a-11e1-9ab4-0002a5d5c51b",
        DataType.MOTION: "49366e80-cf3a-11e1-9ab4-0002a5d5c51b",
        # Same as HEART_RATE
        DataType.RR: "00002a37-0000-1000-8000-00805f9b34fb",
        # Same as ORIENTATION
        DataType.BODY_POSITION: "63366e80-cf3a-11e1-9ab4-0002a5d5c51b",
        # Same as RESPIRATION
        DataType.RESPIRATION_RATE: "48366e80-cf3a-11e1-9ab4-0002a5d5c51b",
    }

    def _uuid(self, data_type: DataType) -> str:
        if data_type in self._LEGACY_UUIDS:
            return self._LEGACY_UUIDS[data_type]

        raise ValueError(f"Invalid DataType: {data_type}")

    # Unified BLE Communication callbacks (all protocols)
    def _ble_send_callback(self, _, data_ptr, size):
        """The core hands over a complete frame, which the platform writes in MTU-sized chunks."""
        # Only a frame emitted by _send_payload's native call belongs to it; the core sends others, such as ACKs, on
        # its own.
        is_command = self._command_frame_requested
        self._command_frame_requested = False
        if self._disconnecting:
            logger.debug("Ignoring BLE send callback while disconnecting")
            return

        payload = string_at(data_ptr, size)
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug("BLE frame -> bytes=%d, hex=%s%s", size, payload[:64].hex(), "…" if size > 64 else "")
        task = asyncio.get_running_loop().create_task(
            self._send_chunked_payload(payload, await_remote_confirmation=is_command and self._uses_v4_protocol())
        )
        if is_command:
            self._command_frame = task
        else:
            self._track_unobserved_ble_send(task)

    def _track_unobserved_ble_send(self, task: asyncio.Task) -> None:
        self._unobserved_ble_send_tasks.add(task)

        def _finished(done: asyncio.Task) -> None:
            self._unobserved_ble_send_tasks.discard(done)
            if not done.cancelled() and done.exception() is not None:
                logger.debug("BLE send task ended without completion waiter: %s", done.exception())

        task.add_done_callback(_finished)

    async def _drain_unobserved_ble_sends(self) -> None:
        await asyncio.gather(*self._unobserved_ble_send_tasks, return_exceptions=True)

    def _ble_ready_callback(self, _):
        """The device resolved the frame in flight; a NAK is reported just before."""
        frame = self._frame_confirmation
        self._frame_confirmation = None
        if frame is not None and not frame.done():
            frame.set_result(None)

    def _ble_frame_result_callback(self, _, result):
        frame = self._frame_confirmation
        if result == 0 or frame is None:
            return
        self._frame_confirmation = None
        if not frame.done():
            frame.set_exception(FrameRejectedError(result))

    def _uses_v4_protocol(self) -> bool:
        """Return whether command transport uses protocol v4 framing."""
        return self._firmware >= (4, 0, 0)

    async def _reset_session(self, reason: DisconnectReason) -> None:
        """Ends a session that the SDK cannot continue, so that did_disconnect reports why."""
        # A disconnect already under way, requested by the app or the SDK, keeps its reason.
        if not self.is_connected or self._manual_disconnect_requested or self._reset_reason is not None:
            return
        self._reset_reason = reason
        self._disconnecting = True
        try:
            await self._require_transport().disconnect()
        except Exception as error:
            logger.warning("Failed to disconnect a session that the SDK ended: %s", error)
        self._did_disconnect()

    def _schedule_reset(self, reason: DisconnectReason) -> None:
        """Resets the session once the current native call returns."""
        if self._reset_task is None or self._reset_task.done():
            self._reset_task = asyncio.get_running_loop().create_task(self._reset_session(reason))

    async def _send_chunked_payload(self, payload: bytes, *, await_remote_confirmation: bool = False):
        """
        Chunk payload by MTU and send to device.
        Platform responsibility - SDK no longer does chunking.
        """
        if not payload:
            return

        v4 = self._uses_v4_protocol()
        # Protocols v1-v3 define fixed 20-byte command chunks. Protocol v4 uses
        # the payload capacity provided by the transport.
        chunk_size = min(512, max(20, self._require_transport().mtu_size)) if v4 else 20
        chunks = [payload[start : start + chunk_size] for start in range(0, len(payload), chunk_size)]
        num_chunks = len(chunks)

        logger.debug("Chunking %d byte payload into %d chunks of max %d bytes", len(payload), num_chunks, chunk_size)

        frame = None
        if await_remote_confirmation:
            # The ACK, a NAK or a disconnect resolves the frame, possibly before its last write returns.
            frame = self._frame_confirmation = asyncio.get_running_loop().create_future()

        # Serialize all ATT fragments of one frame, then release the write path before waiting for its ACK.
        # The peer may send an ACK-requested frame while this frame is awaiting confirmation; its control ACK
        # must be able to use the same characteristic without interleaving inside either data frame.
        async with self._send_lock:
            for index, chunk in enumerate(chunks, start=1):
                logger.debug("Sending BLE chunk %d/%d: %d bytes", index, num_chunks, len(chunk))

                try:
                    await self._require_transport().write_char(self._COMMAND_CHARACTERISTIC, chunk, response=not v4)
                except Exception as e:
                    message = f"BLE write error on chunk {index}/{num_chunks}: {e}"
                    # A write awaited by the app delivers its error through the exception.
                    logger.debug(message)
                    if frame is not None:
                        frame.cancel()
                    # A write that fails after the session ended belongs to no session.
                    if self.is_connected:
                        if asyncio.current_task() in self._unobserved_ble_send_tasks:
                            self._notify_error(TransportError(message))
                        # The peer may hold only a prefix of the frame; only a new session realigns both ends.
                        await self._reset_session(DisconnectReason.UNKNOWN_ERROR)
                    raise TransportError(message) from e

        if frame is not None:
            try:
                await asyncio.wait_for(frame, timeout=self._FRAME_ACK_TIMEOUT)
            except asyncio.TimeoutError as exc:
                await self._reset_session(DisconnectReason.TIMEOUT)
                raise AidlabTimeoutError(TimeoutStage.FRAME_CONFIRMATION, "BLE frame confirmation timed out") from exc

    def _error_callback(self, _, error_code, message):
        """Callback triggered on typed SDK errors"""
        message_text = message.decode("utf-8", errors="replace") if message else ""
        if error_code == _NATIVE_PROTOCOL_ERROR:
            self._schedule_reset(DisconnectReason.UNKNOWN_ERROR)
            self._fail_operation_or_notify(ProtocolViolationError(message_text))
        elif error_code == _NATIVE_TRANSPORT_ERROR:
            self._fail_operation_or_notify(TransportError(message_text))
        elif self._command_frame_requested:
            # The native call refused this write synchronously. Return its error to send().
            self._command_frame = asyncio.get_running_loop().create_future()
            self._command_frame.set_exception(AidlabError(f"Payload rejected: {message_text}"))
        else:
            self._notify_error(AidlabError(message_text))

    def _fail_operation_or_notify(self, error: AidlabError) -> None:
        """Deliver a fatal link failure once before disconnect releases the waiters."""
        pending = self._pending_process_command
        waiters: list[asyncio.Future[Any] | None] = [self._frame_confirmation]
        if pending is not None:
            if not pending.response_received:
                waiters.append(pending.response_future)
            waiters.append(pending.spawned_process_future)
        waiters.extend(item.future for item in self._payload_waiters)
        waiters.extend(item.future for item in self._lifecycle_waiters)
        for waiter in waiters:
            if waiter is not None and not waiter.done():
                waiter.set_exception(error)
                waiter.exception()  # The command may still be awaiting delivery.
                return
        self._notify_error(error)

    def _load_aidlab_sdk(self) -> CDLL:
        script_dir = os.path.dirname(os.path.abspath(__file__))
        library_name = native_library_name()

        try:
            library_path = os.path.join(script_dir, library_name)
            return cdll.LoadLibrary(library_path)
        except Exception as e:
            raise AidlabError(f"Could not load dynamic library {library_name}") from e

    def _require_transport(self) -> AidlabTransport:
        if self._transport is None:
            raise RuntimeError("Device transport is not configured")
        return self._transport

    def _require_delegate(self) -> "DeviceDelegate":
        delegate = self._delegate
        if delegate is None:
            raise RuntimeError("Device delegate is not configured")
        return delegate

    def _require_firmware_revision(self) -> str:
        firmware_revision = self.firmware_revision
        if not firmware_revision:
            raise InvalidDataError("Firmware revision is unavailable. Ensure the device is connected and responsive.")
        return firmware_revision

    async def _notify_did_connect(self) -> None:
        result = self._require_delegate().did_connect(self)
        if inspect.isawaitable(result):
            await result

    def _notify_error(self, error: AidlabError) -> None:
        logger.debug("Aidlab SDK error: %s: %s", type(error).__name__, error)
        self._require_delegate().did_receive_error(self, error)

    def _cancel_notification_tasks(self) -> None:
        for task in self._notify_tasks:
            task.cancel()
        self._notify_tasks.clear()

        for task in self._legacy_notify_tasks.values():
            task.cancel()
        self._legacy_notify_tasks.clear()

    def _reset_runtime_state(self) -> None:
        if self._owns_address:
            Device._connected_addresses.discard(self.address.casefold())
            self._owns_address = False
        self._cancel_notification_tasks()
        for task in self._unobserved_ble_send_tasks:
            task.cancel()
        self._unobserved_ble_send_tasks.clear()
        frame = self._frame_confirmation
        self._frame_confirmation = None
        if frame is not None:
            _fail_waiter(frame, "Device disconnected before the BLE frame was confirmed")
        pending_command = self._pending_process_command
        self._pending_process_command = None
        if pending_command is not None:
            _fail_waiter(pending_command.response_future, "Device disconnected before process command completed")
            if pending_command.spawned_process_future is not None:
                _fail_waiter(
                    pending_command.spawned_process_future, "Device disconnected before spawned process completed"
                )
        while self._payload_waiters:
            _fail_waiter(self._payload_waiters.popleft().future, "Device disconnected before command response")
        while self._lifecycle_waiters:
            _fail_waiter(self._lifecycle_waiters.popleft().future, "Device disconnected before the process exited")
        self._active_process_pids.clear()
        self._streams_live = False
        self._disconnecting = False
        self._closing = False

    def _destroy_native_core(self) -> None:
        if self._aidlab_sdk_ptr is None:
            return

        self.lib.AidlabSDK_destroy(self._aidlab_sdk_ptr)
        self._aidlab_sdk_ptr = None

    async def _teardown_failed_connection(self) -> None:
        await self._close_link(self._release_failed_connection)

    def _release_failed_connection(self) -> None:
        self._destroy_native_core()
        self._manual_disconnect_requested = False
        self._reset_runtime_state()

    def _did_disconnect(self, reason: DisconnectReason | None = None):
        if not self.is_connected:
            return

        if self._reset_reason is not None:
            reason = self._reset_reason
        elif reason is None:
            reason = (
                DisconnectReason.APP_DISCONNECTED
                if self._manual_disconnect_requested
                else DisconnectReason.DEVICE_DISCONNECTED
            )
        self._reset_reason = None

        self._destroy_native_core()
        self._is_connected = False
        self._manual_disconnect_requested = False
        self._reset_runtime_state()
        self._require_delegate().did_disconnect(self, reason)
