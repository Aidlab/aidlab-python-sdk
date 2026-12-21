"""One subscription set per device. Deliver samples on the SDK event loop."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Iterable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from enum import Enum, auto
from time import time_ns
from typing import Generic, TypeVar, overload

from bleak import BleakClient, BleakScanner
from bleak.backends.device import BLEDevice

from ._aidlab_error import (
    AidlabError,
    AlreadyConnectedError,
    InvalidArgumentError,
    InvalidDataError,
    NotConnectedError,
    TransportError,
    UnsupportedError,
)
from ._bleak_adapter import BleakTransport
from ._data_type import DataType
from ._device import Device
from ._device_delegate import DeviceDelegate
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
from ._event_type import EventType
from ._readings import (
    Acquisition,
    AidlabMeasurements,
    HeartRate,
    OxygenSaturation,
    Plethysmogram,
    ReadingStream,
    Stream,
    TimeOrigin,
)
from ._sync_state import SyncState
from ._transport import AidlabTransport


class CollectionMode(Enum):
    LIVE = auto()
    STORE = auto()


_STORED_EVENTS = frozenset({EventType.ACTIVITY, EventType.ECG, EventType.SLEEP})


class AidlabMeasurement(Enum):
    """Measurements in the Aidlab family. Use Aidlab.supports to check an individual device."""

    ECG = auto()
    RESPIRATION = auto()
    SKIN_TEMPERATURE = auto()
    ACCELEROMETER = auto()
    GYROSCOPE = auto()
    MAGNETOMETER = auto()
    ORIENTATION = auto()
    QUATERNION = auto()
    STEPS = auto()
    HEART_RATE = auto()
    SOUND_VOLUME = auto()
    RR = auto()
    PRESSURE = auto()
    RESPIRATION_RATE = auto()
    BODY_POSITION = auto()
    EDA = auto()
    GPS = auto()


class PulsoximeterMeasurement(Enum):
    HEART_RATE = auto()
    SPO2 = auto()
    PLETHYSMOGRAM = auto()


E = TypeVar("E", bound=DeviceEvent)
M = TypeVar("M", AidlabMeasurement, PulsoximeterMeasurement)


class UnsupportedMeasurementError(UnsupportedError):
    def __init__(self, measurement: AidlabMeasurement, mode: CollectionMode):
        self.measurement = measurement
        self.mode = mode
        super().__init__(f"Cannot collect {measurement} for {mode.name.lower()} on this device")


class UnsupportedEventError(UnsupportedError):
    def __init__(self, event: EventType):
        self.event = event
        super().__init__(f"Cannot collect event {event} on this device")


class CollectRequiredError(AidlabError):
    """This firmware starts synchronization as part of collect."""


@dataclass(frozen=True, slots=True)
class Capabilities(Generic[M]):
    live: frozenset[M] = frozenset()
    store: frozenset[M] = frozenset()
    events: frozenset[EventType] = frozenset()


class _Source(Generic[M]):
    rssi: int | None
    """Signal strength in dBm of the advertisement that scan() found; None for a device created from an address."""
    capabilities: Capabilities[M]

    def __init__(self, device: str | BLEDevice) -> None:
        self._device = device
        self.device_id = device if isinstance(device, str) else device.address
        if not self.device_id.strip():
            raise InvalidArgumentError("Expected a Bluetooth address or peripheral UUID")
        # The Bluetooth name as the device spells it, for display.
        self.name: str | None = None if isinstance(device, str) else device.name or None
        self.rssi = None
        self.capabilities = Capabilities()

    def supports(self, kind: M, mode: CollectionMode = CollectionMode.LIVE) -> bool:
        if mode is CollectionMode.LIVE:
            return kind in self.capabilities.live
        if mode is CollectionMode.STORE:
            return kind in self.capabilities.store
        raise InvalidArgumentError(f"Unknown collection mode: {mode}")


@dataclass(frozen=True, slots=True)
class Period(Generic[E]):
    """An event as delivered. Its closing update and its synchronized copy keep the id."""

    device_id: str
    acquisition: Acquisition
    time_origin: TimeOrigin
    start_ms: int
    end_ms: int | None
    """None while the period lasts."""
    details: E

    @property
    def id(self) -> tuple[object, ...]:
        event = self.details
        key = (self.device_id, self.start_ms, type(event))
        if isinstance(event, ActivityEvent):
            return (*key, event.activity)
        if isinstance(event, ECGEvent):
            return (*key, event.anntyp, event.aux)
        if isinstance(event, SleepEvent):
            return (*key, event.period)
        if isinstance(event, (WearStateEvent, PressureWearStateEvent)):
            return (*key, event.wear_state)
        if isinstance(event, ExerciseEvent):
            return (*key, event.exercise)
        return key


class Events:
    def __init__(self) -> None:
        self.activity = ReadingStream[Period[ActivityEvent]]()
        self.ecg = ReadingStream[Period[ECGEvent]]()
        self.sleep = ReadingStream[Period[SleepEvent]]()
        self.wear_state = ReadingStream[Period[WearStateEvent]]()
        self.pressure_wear_state = ReadingStream[Period[PressureWearStateEvent]]()
        self.exercise = ReadingStream[Period[ExerciseEvent]]()
        self.user = ReadingStream[Period[UserEvent]]()


@dataclass(frozen=True, slots=True)
class ProcessOutput:
    pid: int
    data: bytes
    options: int


@dataclass(frozen=True, slots=True)
class ProcessExit:
    pid: int
    exit_status: int | None


class Processes:
    def __init__(self, source: Aidlab):
        self._source = source
        self.stdout = Stream[ProcessOutput]()
        self.stderr = Stream[ProcessOutput]()
        self.exited = Stream[ProcessExit]()

    @overload
    async def send(self, payload: str) -> None: ...

    @overload
    async def send(self, payload: bytes, *, to: int) -> None: ...

    async def send(self, payload: str | bytes, *, to: int | None = None) -> None:
        """Wait for delivery. PID 0 carries shell replies. Empty bytes close a process's stdin."""
        device = self._source._connected()
        if isinstance(payload, str):
            if to is not None or not payload or "\0" in payload:
                raise InvalidArgumentError("Expected one shell command without a PID or NUL bytes")
            await device.send(payload)
            return
        if not isinstance(payload, bytes) or type(to) is not int or not 1 <= to <= 65535:
            raise InvalidArgumentError("Expected bytes and a positive 16-bit process ID")
        if not device._has_processes():
            raise UnsupportedError("This firmware cannot address process stdin")
        await device.send(payload, process_id=to)


class SyncStatus(Enum):
    STARTED = auto()
    PROGRESS = auto()
    COMPLETED = auto()
    STOPPED = auto()
    EMPTY = auto()
    UNAVAILABLE = auto()
    INTERRUPTED = auto()


@dataclass(frozen=True, slots=True)
class SyncUpdate:
    state: SyncStatus
    remaining_bytes: int | None = None
    bytes_per_second: float | None = None


_SYNC_UPDATES = {
    SyncState.START: SyncUpdate(SyncStatus.STARTED),
    SyncState.END: SyncUpdate(SyncStatus.COMPLETED),
    SyncState.STOP: SyncUpdate(SyncStatus.STOPPED),
    SyncState.EMPTY: SyncUpdate(SyncStatus.EMPTY),
    SyncState.UNAVAILABLE: SyncUpdate(SyncStatus.UNAVAILABLE),
}


class Synchronization(Stream[SyncUpdate]):
    def __init__(self, source: Aidlab):
        super().__init__()
        self._source = source
        self._state: SyncState | None = None
        self._pid: int | None = None

    @property
    def is_running(self) -> bool:
        return self._state == SyncState.START

    async def start(self) -> None:
        """Request a history transfer. Subscribe to synchronization for its outcome."""
        device = self._source._connected()
        if device._has_collect_auto_sync_bug():
            if self._state not in (SyncState.START, SyncState.END, SyncState.EMPTY):
                raise CollectRequiredError("Call collect before starting synchronization on this device")
            return
        await device.start_synchronization()

    async def stop(self) -> None:
        await self._source._connected().stop_synchronization()

    async def clear(self) -> None:
        """Permanently discard recordings waiting for synchronization on this device."""
        await self._source._connected().clear_synchronization()

    def _reset(self) -> None:
        running = self.is_running
        self._pid = None
        self._state = None
        if running:
            self._emit(SyncUpdate(SyncStatus.INTERRUPTED))


def _profile(version: tuple[int, ...]) -> Capabilities[AidlabMeasurement]:
    if version < (1, 0, 0):
        return Capabilities()
    m = AidlabMeasurement
    live = {m.ECG, m.RESPIRATION, m.SKIN_TEMPERATURE}
    events = {EventType.WEAR_STATE}
    if version >= (2, 1, 0):
        live.update((m.ACCELEROMETER, m.QUATERNION, m.ORIENTATION, m.RR, m.RESPIRATION_RATE, m.STEPS, m.BODY_POSITION))
        events.add(EventType.ACTIVITY)
    if version >= (2, 2, 0):
        live.add(m.HEART_RATE)
    if version >= (2, 2, 5):
        live.add(m.SOUND_VOLUME)
    if version >= (2, 2, 6):
        events.add(EventType.EXERCISE)
    if version >= (2, 2, 11):
        live.update((m.GYROSCOPE, m.MAGNETOMETER))
    if version >= (3, 4, 43):
        events.add(EventType.USER)
    if version >= (4, 0, 0):
        live.update((m.GPS, m.EDA))
        events.update((EventType.ECG, EventType.SLEEP))
    elif version >= (3, 2, 23):
        live.add(m.PRESSURE)
        events.add(EventType.PRESSURE_WEAR_STATE)
    store = live.copy() if version >= (2, 2, 6) else set()
    if version < (3, 6, 0):
        store.difference_update((m.SOUND_VOLUME, m.PRESSURE))
    return Capabilities(frozenset(live), frozenset(store), frozenset(events))


def _end(closed: asyncio.Future[DisconnectReason], reason: DisconnectReason) -> None:
    """Ends a connection with `reason` unless it ended already."""
    if not closed.done():
        closed.set_result(reason)


class Aidlab(_Source[AidlabMeasurement]):
    """An Aidlab or Aidmed One selected by scan or by Bluetooth address."""

    _SERVICE = "44366e80-cf3a-11e1-9ab4-0002a5d5c51b"

    def __init__(self, device: str | BLEDevice, *, transport: AidlabTransport | None = None) -> None:
        super().__init__(device)
        self._transport = transport
        self._connection: Device | None = None
        self._closed: asyncio.Future[DisconnectReason] | None = None
        self.firmware_revision: str | None = None
        self.hardware_revision: str | None = None
        self.serial_number: str | None = None
        self.measurements = AidlabMeasurements()
        self.events = Events()
        self.errors = Stream[AidlabError]()
        self.battery_level = Stream[int]()
        self.processes = Processes(self)
        self.synchronization = Synchronization(self)

    @property
    def is_connected(self) -> bool:
        return self._connection is not None and self._connection.is_connected

    @asynccontextmanager
    async def connect(self, *, set_time_on_connect: bool = True) -> AsyncIterator[Aidlab]:
        """Yield this Aidlab while connected. Subscriptions survive reconnects."""
        if self._connection is not None or self._closed is not None:
            raise AlreadyConnectedError("Aidlab connection already active")
        self.firmware_revision = None
        self.hardware_revision = None
        self.serial_number = None
        device = Device(
            self.device_id,
            name=self.name,
            transport=self._transport if self._transport is not None else BleakTransport(self._device),
            measurements=self.measurements,
        )
        closed = self._closed = asyncio.get_running_loop().create_future()
        try:
            try:
                await device.connect(_Callbacks(self), set_time_on_connect=set_time_on_connect)
            except AidlabError:
                raise
            except Exception as error:
                raise TransportError(str(error)) from error
            yield self
        finally:
            try:
                if device.is_connected:
                    await device.disconnect()
            finally:
                # A connection that never opened reports no disconnect.
                _end(closed, DisconnectReason.UNKNOWN_ERROR)
                self._closed = None

    def _connected(self) -> Device:
        if self._connection is None:
            raise NotConnectedError("Connect Aidlab first")
        return self._connection

    def supports(self, kind: AidlabMeasurement | EventType, mode: CollectionMode = CollectionMode.LIVE) -> bool:
        if mode not in (CollectionMode.LIVE, CollectionMode.STORE):
            raise InvalidArgumentError(f"Unknown collection mode: {mode}")
        if isinstance(kind, EventType):
            if mode is CollectionMode.STORE:
                return bool(self.capabilities.store) and kind in self.capabilities.events and kind in _STORED_EVENTS
            return kind in self.capabilities.events
        return super().supports(kind, mode)

    async def wait_closed(self) -> DisconnectReason:
        """Wait for the connection to end and return why it ended."""
        if self._closed is None:
            raise NotConnectedError("Use wait_closed() inside connect()")
        # Shielded, so a cancelled waiter leaves the result for the others.
        return await asyncio.shield(self._closed)

    async def get_time(self) -> int:
        """Read the device clock in Unix seconds on Aidlab 2."""
        return await self._connected().get_time()

    async def set_time(self, timestamp: int) -> None:
        """Set the device clock in Unix seconds. Connecting normally sets it automatically."""
        if type(timestamp) is not int or not 0 <= timestamp <= 0xFFFFFFFF:
            raise InvalidArgumentError("Expected an unsigned 32-bit Unix timestamp in seconds")
        await self._connected().set_time(timestamp)

    async def stop_live(self) -> int | None:
        """Stop live streaming and keep offline recording, events and stored data intact."""
        return await self._connected().stop_collect()

    async def collect(
        self,
        *,
        live: Iterable[AidlabMeasurement],
        store: Iterable[AidlabMeasurement],
        events: Iterable[EventType] = (),
    ) -> int | None:
        """Replace all live, offline recording and event selections.

        ACTIVITY adds activity to live, and to store unless it is empty.
        On Aidlab 2, ECG and SLEEP events are recorded while live streaming is off, unless store is empty.
        """
        device = self._connected()
        # IMU v1 carries the quaternion alongside acceleration.
        quaternion = DataType.MOTION if device._firmware < (2, 2, 11) else DataType.ORIENTATION
        groups = {
            AidlabMeasurement.RESPIRATION: DataType.RESPIRATION,
            AidlabMeasurement.SKIN_TEMPERATURE: DataType.SKIN_TEMPERATURE,
            AidlabMeasurement.STEPS: DataType.STEPS,
            AidlabMeasurement.RR: DataType.RR,
            AidlabMeasurement.SOUND_VOLUME: DataType.SOUND_VOLUME,
            AidlabMeasurement.PRESSURE: DataType.PRESSURE,
            AidlabMeasurement.RESPIRATION_RATE: DataType.RESPIRATION_RATE,
            AidlabMeasurement.BODY_POSITION: DataType.BODY_POSITION,
            AidlabMeasurement.EDA: DataType.EDA,
            AidlabMeasurement.GYROSCOPE: DataType.MOTION,
            AidlabMeasurement.MAGNETOMETER: DataType.MOTION,
            AidlabMeasurement.ORIENTATION: DataType.ORIENTATION,
            AidlabMeasurement.HEART_RATE: DataType.HEART_RATE,
            AidlabMeasurement.ECG: DataType.ECG,
            AidlabMeasurement.ACCELEROMETER: DataType.MOTION,
            AidlabMeasurement.QUATERNION: quaternion,
            AidlabMeasurement.GPS: DataType.GPS,
        }

        def data_types(selected: Iterable[AidlabMeasurement], mode: CollectionMode) -> list[DataType]:
            result: list[DataType] = []
            for measurement in selected:
                if measurement not in groups or not self.supports(measurement, mode):
                    raise UnsupportedMeasurementError(measurement, mode)
                if groups[measurement] not in result:
                    result.append(groups[measurement])
            return result

        selected_events = list(events)
        for event in selected_events:
            if not isinstance(event, EventType) or not self.supports(event):
                raise UnsupportedEventError(event)
        return await device.collect(
            data_types(live, CollectionMode.LIVE), data_types(store, CollectionMode.STORE), events=selected_events
        )


class _Callbacks(DeviceDelegate):
    def __init__(self, aidlab: Aidlab) -> None:
        self._aidlab = aidlab

    def did_connect(self, device: Device) -> None:
        self._aidlab._connection = device
        self._aidlab.hardware_revision = device.hardware_revision
        self._aidlab.serial_number = device.serial_number
        self._aidlab.firmware_revision = device.firmware_revision
        if not self._aidlab.firmware_revision:
            self._aidlab.capabilities = Capabilities()
            return
        self._aidlab.capabilities = _profile(device._firmware)

    def did_disconnect(self, device: Device, reason: DisconnectReason) -> None:
        self._aidlab._connection = None
        self._aidlab.capabilities = Capabilities()
        self._aidlab.synchronization._reset()
        closed = self._aidlab._closed
        if closed is not None and not closed.done():
            closed.set_result(reason)

    def did_receive_error(self, device: Device, error: AidlabError) -> None:
        self._aidlab.errors._emit(error)

    def did_receive_process_output(self, device: Device, pid: int, payload: bytes, options: int = 0) -> None:
        self._aidlab.processes.stdout._emit(ProcessOutput(pid, payload, options))

    def did_receive_process_error(self, device: Device, pid: int, payload: bytes, options: int = 0) -> None:
        self._aidlab.processes.stderr._emit(ProcessOutput(pid, payload, options))

    def process_did_exit(self, device: Device, pid: int, exit_status: int | None) -> None:
        if self._aidlab.synchronization._pid == pid:
            self._aidlab.synchronization._pid = None
            if self._aidlab.synchronization.is_running:
                self._aidlab.synchronization._reset()
        self._aidlab.processes.exited._emit(ProcessExit(pid, exit_status))

    def sync_did_accept(self, device: Device, pid: int) -> None:
        self._aidlab.synchronization._pid = pid
        self._aidlab.synchronization._state = SyncState.START

    def sync_state_did_change(self, device: Device, sync_state: SyncState) -> None:
        synchronization = self._aidlab.synchronization
        if sync_state == SyncState.START:
            # The process table also knows a transfer started with processes.send.
            synchronization._pid = device._active_process_pids.get(device._PROCESS_SYNC)
        synchronization._state = sync_state
        synchronization._emit(_SYNC_UPDATES[sync_state])

    def did_receive_unsynchronized_size(
        self, device: Device, unsynchronized_size: int, sync_bytes_per_second: float
    ) -> None:
        if self._aidlab.synchronization.is_running:
            speed = sync_bytes_per_second if sync_bytes_per_second >= 0 else None
            self._aidlab.synchronization._emit(SyncUpdate(SyncStatus.PROGRESS, unsynchronized_size, speed))

    def did_receive_battery_level(self, device: Device, state_of_charge: int) -> None:
        self._aidlab.battery_level._emit(state_of_charge)

    def did_receive_event(
        self, device: Device, start_ms: int, end_ms: int | None, is_past: bool, event: DeviceEvent
    ) -> None:
        acquisition, clock = device._context(is_past)

        def period(details: E) -> Period[E]:
            return Period(device.address, acquisition, clock, start_ms, end_ms, details)

        if isinstance(event, ActivityEvent):
            self._aidlab.events.activity._emit(period(event))
        elif isinstance(event, ECGEvent):
            self._aidlab.events.ecg._emit(period(event))
        elif isinstance(event, SleepEvent):
            self._aidlab.events.sleep._emit(period(event))
        elif isinstance(event, WearStateEvent):
            self._aidlab.events.wear_state._emit(period(event))
        elif isinstance(event, PressureWearStateEvent):
            self._aidlab.events.pressure_wear_state._emit(period(event))
        elif isinstance(event, ExerciseEvent):
            self._aidlab.events.exercise._emit(period(event))
        elif isinstance(event, UserEvent):
            self._aidlab.events.user._emit(period(event))


class PulsoximeterMeasurements:
    def __init__(self) -> None:
        self.heart_rate = ReadingStream[HeartRate]()
        self.spo2 = ReadingStream[OxygenSaturation]()
        self.plethysmogram = ReadingStream[Plethysmogram]()


class PulsoximeterContact(Enum):
    PROBE_UNPLUGGED = auto()
    NO_FINGER = auto()
    WORN = auto()


@dataclass(frozen=True, slots=True)
class PulsoximeterStatus:
    contact: PulsoximeterContact
    battery_level: int | None = None


class Pulsoximeter(_Source[PulsoximeterMeasurement]):
    """Subscribe before connect() to catch the first packet."""

    _SERVICE = "49535343-fe7d-4ae5-8fa9-9fafd205e455"
    _CHARACTERISTIC = "49535343-1e4d-4bd9-ba61-23c647249616"
    _connected_addresses: set[str] = set()

    def __init__(self, device: str | BLEDevice) -> None:
        super().__init__(device)
        self.capabilities = Capabilities(live=frozenset(PulsoximeterMeasurement))
        self.measurements = PulsoximeterMeasurements()
        self.status = Stream[PulsoximeterStatus]()
        self.errors = Stream[AidlabError]()
        self._closed: asyncio.Future[DisconnectReason] | None = None
        self._connected = False

    @property
    def is_connected(self) -> bool:
        return self._connected and self._closed is not None and not self._closed.done()

    async def _open_pulsoximeter(
        self,
        notify: Callable[[object, bytearray], None],
        disconnected: Callable[[BleakClient], None],
    ) -> BleakClient:
        client = BleakClient(
            self._device,
            disconnected_callback=disconnected,
            services=[self._SERVICE],
        )
        entered = False
        try:
            await client.__aenter__()
            entered = True
            service = client.services.get_service(self._SERVICE)
            characteristic = service.get_characteristic(self._CHARACTERISTIC) if service else None
            if characteristic is None:
                raise TransportError("Pulsoximeter measurement characteristic missing")
            await client.start_notify(characteristic, notify)
            return client
        except BaseException as error:
            if entered:
                await self._close_pulsoximeter(client, preserve_error=True)
            if isinstance(error, AidlabError) or not isinstance(error, Exception):
                raise
            raise TransportError(str(error)) from error

    async def _close_pulsoximeter(self, client: BleakClient, *, preserve_error: bool) -> None:
        try:
            await client.__aexit__(None, None, None)
        except Exception as error:
            sdk_error = error if isinstance(error, AidlabError) else TransportError(str(error))
            if preserve_error:
                self.errors._emit(sdk_error)
                return
            if isinstance(error, AidlabError):
                raise
            raise sdk_error from error

    @asynccontextmanager
    async def connect(self) -> AsyncIterator[Pulsoximeter]:
        """Start notifications and yield this Pulsoximeter. Subscriptions survive reconnects."""
        if self._closed is not None:
            raise AlreadyConnectedError("Pulsoximeter connection already active")
        address_key = self.device_id.casefold()
        if address_key in self._connected_addresses:
            raise AlreadyConnectedError(f"Another Pulsoximeter is connected to {self.device_id}")
        self._connected_addresses.add(address_key)
        loop = asyncio.get_running_loop()
        closed = self._closed = loop.create_future()

        def deliver(packet: bytes, received_ms: int) -> None:
            if closed.done():
                return
            try:
                self._receive(packet, received_ms=received_ms)
            except InvalidDataError as error:
                self.errors._emit(error)

        def notify(_: object, data: bytearray) -> None:
            if not loop.is_closed():
                loop.call_soon_threadsafe(deliver, bytes(data), time_ns() // 1_000_000)

        def disconnected(_: BleakClient) -> None:
            if not loop.is_closed():
                loop.call_soon_threadsafe(_end, closed, DisconnectReason.DEVICE_DISCONNECTED)

        body_failed = False
        try:
            client = await self._open_pulsoximeter(notify, disconnected)
            self._connected = True
            try:
                yield self
            except BaseException:
                body_failed = True
                raise
            finally:
                self._connected = False
                _end(closed, DisconnectReason.APP_DISCONNECTED)
                await self._close_pulsoximeter(client, preserve_error=body_failed)
        finally:
            self._connected = False
            # A connection that never opened reports no disconnect.
            _end(closed, DisconnectReason.UNKNOWN_ERROR)
            self._connected_addresses.discard(address_key)
            self._closed = None

    async def wait_closed(self) -> DisconnectReason:
        """Wait for the connection to end and return why it ended."""
        if self._closed is None:
            raise NotConnectedError("Use wait_closed() inside connect()")
        return await asyncio.shield(self._closed)

    def _receive(self, packet: bytes, *, received_ms: int) -> None:
        if len(packet) < 5:
            raise InvalidDataError("Truncated Pulsoximeter notification")
        probe, amplitude, flags, low, percent = packet[:5]
        contact = (
            PulsoximeterContact.PROBE_UNPLUGGED
            if probe & 0x20
            else PulsoximeterContact.NO_FINGER
            if flags & 0x10
            else PulsoximeterContact.WORN
        )
        self.status._emit(PulsoximeterStatus(contact, packet[5] if len(packet) >= 7 else None))
        if contact is not PulsoximeterContact.WORN:
            return
        context = (self.device_id, received_ms, Acquisition.LIVE, TimeOrigin.HOST)
        self.measurements.plethysmogram._emit(Plethysmogram(*context, amplitude))
        if percent != 127:
            self.measurements.spo2._emit(OxygenSaturation(*context, float(percent)))
        bpm = low | ((flags & 0x40) << 1)
        if not flags & 0x20 and bpm != 255:
            self.measurements.heart_rate._emit(HeartRate(*context, bpm))


async def scan(timeout: float = 10.0) -> dict[str, Aidlab | Pulsoximeter]:
    """Discover both families in one BLE scan, keyed by address or macOS peripheral UUID."""
    results: dict[str, Aidlab | Pulsoximeter] = {}
    try:
        advertisements = await BleakScanner.discover(timeout=timeout, return_adv=True)
    except Exception as error:
        raise TransportError(str(error)) from error
    for device, advertisement in advertisements.values():
        if not device.address:
            continue
        name = (advertisement.local_name or device.name or "").strip().casefold()
        services = {uuid.lower() for uuid in advertisement.service_uuids}
        legacy = "0000180d-0000-1000-8000-00805f9b34fb" in services and name in {"aidlab", "aidlab 2", "aidmed one"}
        if Aidlab._SERVICE in services or legacy:
            found: Aidlab | Pulsoximeter = Aidlab(device)
        elif "pulsoximeter" in name or "berrymed" in name:
            found = Pulsoximeter(device)
        else:
            continue
        # The advertised name is current; BLEDevice.name may be one the system cached.
        found.name = advertisement.local_name or found.name
        found.rssi = advertisement.rssi
        results[device.address] = found
    return results
