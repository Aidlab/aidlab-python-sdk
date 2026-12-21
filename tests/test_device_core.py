"""Device behaviour against a build of the native core, driven through a fake transport."""

from __future__ import annotations

import asyncio
import os
import re
import struct
import unittest
from ctypes import cdll, pointer
from dataclasses import astuple, replace
from typing import AsyncIterator, Callable
from unittest import mock

from aidlab import (
    EDA,
    Acquisition,
    ActivityEvent,
    ActivityType,
    AidlabError,
    AidlabTimeoutError,
    BodyPosition,
    DeviceEvent,
    DisconnectedError,
    ECGEvent,
    ECGRhythm,
    EventType,
    Exercise,
    ExerciseEvent,
    HeartRate,
    PressureWearStateEvent,
    ProtocolViolationError,
    Reading,
    SleepEvent,
    SleepPeriod,
    TimeOrigin,
    TimeoutStage,
    UserEvent,
    WearState,
    WearStateEvent,
)
from aidlab._data_type import DataType
from aidlab._device import Device, _AidlabEvent
from aidlab._device_delegate import DeviceDelegate
from aidlab._disconnect_reason import DisconnectReason
from aidlab._sync_state import SyncState

# Every test module imports this one. A native library given here replaces the packaged one in all of them.
if "AIDLAB_TEST_LIBRARY" in os.environ:
    mock.patch.object(
        Device, "_load_aidlab_sdk", lambda _device: cdll.LoadLibrary(os.environ["AIDLAB_TEST_LIBRARY"])
    ).start()

COMMAND = "51366e80-cf3a-11e1-9ab4-0002a5d5c51b"
CURRENT_TIME = "00002a2b-0000-1000-8000-00805f9b34fb"
FIRMWARE_REVISION = "00002a26-0000-1000-8000-00805f9b34fb"
LEGACY_ECG = "46366e80-cf3a-11e1-9ab4-0002a5d5c51b"
LEGACY_RESPIRATION = "48366e80-cf3a-11e1-9ab4-0002a5d5c51b"
LEGACY_ACTIVITY = "61366e80-cf3a-11e1-9ab4-0002a5d5c51b"
BATTERY = "00002a19-0000-1000-8000-00805f9b34fb"


# An Aidlab 2 session with a sample of each signal, wear states of the electrodes and the cannula, an activity and a
# user event.
SESSION = bytes.fromhex(
    "0068e5cf8b010000e86be5cf8b01000000030000000103000000010200740e010048020020030200003c0400000003e8"
    "000012001000f80004000800f000008001e0fd8000500e00000000000000400000000000000001000204006400000002"
    "000f000800f469e5cf8b0100000100020100570c000000018bcfe568644020000020000000018bcfe568c84251000041"
    "a8000042c800003fc0000042b400003f400000"
)


def v1_frame(payload: bytes) -> bytes:
    """A device frame of the V1 protocol (firmware 2.2.5-2.2.14)."""
    size = len(payload) + 5
    return bytes((1, 10, 99, size & 0xFF, size >> 8)) + payload


def v3_frame(payload: bytes, pid: int = 0) -> bytes:
    """A device frame of the V3 protocol (firmware 2.2.18-3.x)."""
    size = len(payload) + 7
    return bytes((3, 10, 99, size & 0xFF, size >> 8, pid & 0xFF, pid >> 8)) + payload


def v4_frame(payload: bytes, pid: int = 0, process_type: int = 0, options: int = 0) -> bytes:
    """A device frame of the V4 protocol (firmware 4.x)."""
    header = bytearray(20)
    header[0:7] = bytes((4, 0x0A, process_type, len(payload) & 0xFF, len(payload) >> 8, pid & 0xFF, pid >> 8))
    header[7:15] = options.to_bytes(8, "little")
    return bytes(header) + payload


def lifecycle(status: int, pid: int, process_id: int) -> bytes:
    """A SystemProcessInformation payload for `pid` running process `process_id`."""
    return bytes((status, pid & 0xFF, pid >> 8, process_id))


def event_record(
    event_type: int, code: int, start: int, end: int, confidence: float, model: int, subtyp: int = 0, aux: bytes = b""
) -> bytes:
    """A record of the events slot of an Aidlab 2 session, with the WFDB fields."""
    fields = struct.pack("<HiQQfIbB", event_type, code, start, end, confidence, model, subtyp, len(aux)) + aux
    return bytes((len(fields),)) + fields


def event_session(records: bytes, timestamp: int) -> bytes:
    """An Aidlab 2 session with 18 empty signal slots and the events slot."""
    return struct.pack("<QQB", timestamp, timestamp, 0) + bytes(2 * 18) + struct.pack("<H", len(records)) + records


async def _iterate(queue: asyncio.Queue) -> AsyncIterator:
    while True:
        item = await queue.get()
        if isinstance(item, Exception):
            raise item
        yield item


class _Transport:
    mtu_size = 20

    def __init__(self, firmware: str = "3.7.111") -> None:
        self.firmware = firmware
        self.writes: list[tuple[str, bytes, bool]] = []
        self.disconnect_calls = 0
        self._streams: dict[str, asyncio.Queue[bytes | Exception]] = {}
        self._disconnections: asyncio.Queue[None] = asyncio.Queue()

    @property
    def command_bytes(self) -> bytes:
        return b"".join(data for uuid, data, _ in self.writes if uuid == COMMAND)

    def notify(self, data: bytes | Exception, uuid: str = COMMAND) -> None:
        """Delivers a notification, or ends the stream with an error."""
        self._streams[uuid].put_nowait(data)

    async def connect(self) -> None:
        self.writes.clear()
        self._streams.clear()
        self._disconnections = asyncio.Queue()

    async def disconnect(self) -> None:
        self.disconnect_calls += 1
        self.drop()

    def drop(self) -> None:
        """Reports a lost link, as the platform would."""
        self._disconnections.put_nowait(None)

    async def read_char(self, uuid: str) -> bytes:
        if uuid == BATTERY:
            return bytes([80])
        return (self.firmware if uuid == FIRMWARE_REVISION else "Aidlab").encode()

    async def write_char(self, uuid: str, data: bytes, response: bool = True) -> None:
        self.writes.append((uuid, bytes(data), response))


class FakeTransport(_Transport):
    async def notifications(self, uuid: str) -> AsyncIterator[bytes]:
        return _iterate(self._streams.setdefault(uuid, asyncio.Queue()))

    async def disconnections(self) -> AsyncIterator[None]:
        return _iterate(self._disconnections)


class GeneratorTransport(_Transport):
    """Streams written as async generators, which subscribe on the first iteration."""

    async def notifications(self, uuid: str) -> AsyncIterator[bytes]:
        async for data in _iterate(self._streams.setdefault(uuid, asyncio.Queue())):
            yield data

    async def disconnections(self) -> AsyncIterator[None]:
        async for event in _iterate(self._disconnections):
            yield event


class RecordingDelegate(DeviceDelegate):
    def __init__(self) -> None:
        self.connections = 0
        self.disconnections: list[DisconnectReason] = []
        self.errors: list[AidlabError] = []
        self.exits: list[tuple[int, int | None]] = []
        self.payloads: list[tuple[int, bytes, int]] = []
        self.sync_states: list[SyncState] = []
        self.events: list[tuple[int, int | None, bool, DeviceEvent]] = []

    def did_connect(self, device: Device) -> None:
        self.connections += 1

    def did_disconnect(self, device: Device, reason: DisconnectReason) -> None:
        self.disconnections.append(reason)

    def did_receive_error(self, device: Device, error: AidlabError) -> None:
        self.errors.append(error)

    def process_did_exit(self, device: Device, pid: int, exit_status: int | None) -> None:
        self.exits.append((pid, exit_status))

    def did_receive_process_output(self, device: Device, pid: int, payload: bytes, options: int = 0) -> None:
        self.payloads.append((pid, payload, options))

    def sync_state_did_change(self, device: Device, state: SyncState) -> None:
        self.sync_states.append(state)

    def did_receive_event(
        self, device: Device, start_ms: int, end_ms: int | None, is_past: bool, event: DeviceEvent
    ) -> None:
        self.events.append((start_ms, end_ms, is_past, event))


class CoreTestCase(unittest.IsolatedAsyncioTestCase):
    """Runs a Device on the native core."""

    async def connect(
        self, transport: FakeTransport | GeneratorTransport, delegate: DeviceDelegate | None = None
    ) -> Device:
        device = Device("device", transport=transport)
        await device.connect(delegate or RecordingDelegate())
        self.addAsyncCleanup(self.drop_link, device, transport)
        return device

    async def drop_link(self, device: Device, transport: FakeTransport | GeneratorTransport) -> None:
        """Ends the session without the stop of live data, whose ACK a disconnect awaits."""
        transport.drop()
        await self.wait_until(lambda: not device.is_connected)

    async def wait_until(self, condition: Callable[[], object], timeout: float = 1.0) -> None:
        deadline = asyncio.get_running_loop().time() + timeout
        while not condition():
            if asyncio.get_running_loop().time() > deadline:
                self.fail("condition not met in time")
            await asyncio.sleep(0.001)

    async def wait_for_command(self, transport: FakeTransport, after: int = 0) -> None:
        await self.wait_until(lambda: len(transport.command_bytes) > after)


class DeviceCoreTest(CoreTestCase):
    async def collect_events(self, device: Device, transport: FakeTransport, events: list[EventType]) -> None:
        """Collects only `events` on Aidlab 2; the collect process gets PID 514."""
        sent = len(transport.command_bytes)
        collected = asyncio.create_task(device.collect([], [], events))
        await self.wait_for_command(transport, sent)
        transport.notify(v4_frame(lifecycle(0, 514, 8)))
        transport.notify(b"\x06")
        await asyncio.wait_for(collected, timeout=0.5)

    async def test_connect_sets_the_clock_and_reports_the_connection(self) -> None:
        transport = FakeTransport()
        delegate = RecordingDelegate()
        await self.connect(transport, delegate)

        self.assertEqual(1, delegate.connections)
        self.assertEqual([CURRENT_TIME], [uuid for uuid, _, _ in transport.writes])

    async def test_stdout_arrives_with_pid_before_process_exit(self) -> None:
        transport = FakeTransport("3.7.115")
        delegate = RecordingDelegate()
        await self.connect(transport, delegate)

        transport.notify(v3_frame(lifecycle(0, 513, 2)))
        transport.notify(v3_frame(b"\x00\xff\xc3\xa9\n\x00", pid=513))
        await self.wait_until(lambda: len(delegate.payloads) == 2)

        self.assertEqual((513, b"\x00\xff\xc3\xa9\n\x00", 0), delegate.payloads[-1])
        self.assertEqual([], delegate.exits)

        transport.notify(v3_frame(lifecycle(2, 513, 2) + bytes((0,))))
        await self.wait_until(lambda: delegate.exits == [(513, 0)])
        self.assertEqual(3, len(delegate.payloads))
        self.assertEqual(0, delegate.payloads[-1][0])

    async def test_v4_unknown_child_stdout_needs_no_create_lifecycle(self) -> None:
        transport = FakeTransport("4.1.0")
        delegate = RecordingDelegate()
        await self.connect(transport, delegate)

        transport.notify(v4_frame(b"hello\n", pid=42, process_type=0xFF, options=0x8100000000000002))
        await self.wait_until(lambda: delegate.payloads)

        self.assertEqual([(42, b"hello\n", 0x8100000000000002)], delegate.payloads)
        self.assertEqual([], delegate.errors)

    async def test_a1_untyped_rejection_fails_commands_and_preserves_raw_payload(self) -> None:
        for firmware, process_id in (("3.7.113", 7), ("3.7.113", 8), ("3.7.93", 8), ("2.3.24", 8)):
            with self.subTest(firmware=firmware, process_id=process_id):
                await self.check_a1_rejection(firmware, process_id)

    async def check_a1_rejection(self, firmware: str, process_id: int) -> None:
        transport = FakeTransport(firmware)
        delegate = RecordingDelegate()
        device = await self.connect(transport, delegate)
        operation = device.start_synchronization if process_id == 7 else lambda: device.collect([], [])

        command = asyncio.create_task(operation())
        await self.wait_for_command(transport)
        transport.notify(v3_frame(lifecycle(1, 0, 2)))
        transport.notify(v3_frame(lifecycle(0, 17, 0)))
        transport.notify(v3_frame(lifecycle(1, 17, 0)))
        await self.wait_until(lambda: len(delegate.payloads) == 3)
        self.assertFalse(command.done())

        rejection = lifecycle(1, 0, 0)
        transport.notify(v3_frame(rejection))
        transport.notify(b"\x06")
        with self.assertRaisesRegex(AidlabError, "^(sync|collect): unknown reason$"):
            await asyncio.wait_for(command, timeout=0.5)
        self.assertEqual((0, rejection, 0), delegate.payloads[-1])
        self.assertEqual({}, device._active_process_pids)

        sent = len(transport.command_bytes)
        retry_operation = device.clear_synchronization if firmware == "2.3.24" else operation
        retry = asyncio.create_task(retry_operation())
        await self.wait_for_command(transport, sent)
        transport.notify(v3_frame(lifecycle(0, 513, 7 if firmware == "2.3.24" else process_id)))
        if firmware == "3.7.93":
            transport.notify(v3_frame(lifecycle(0, 514, 7)))
        transport.notify(b"\x06")
        self.assertEqual(513, await asyncio.wait_for(retry, timeout=0.5))
        await device.disconnect()

    async def test_v4_reserved_type_header_uses_lifecycle_to_identify_sync(self) -> None:
        transport = FakeTransport("4.1.0")
        delegate = RecordingDelegate()
        device = await self.connect(transport, delegate)

        raw = asyncio.create_task(device.send(b"ping\0"))
        await self.wait_for_command(transport)
        self.assertEqual(0, transport.command_bytes[2])
        transport.notify(b"\x06")
        await raw
        sent = len(transport.command_bytes)

        synchronization = asyncio.create_task(device.start_synchronization())
        await self.wait_for_command(transport, sent)
        self.assertEqual(0, transport.command_bytes[sent + 2])
        self.assertEqual(bytes(8), transport.command_bytes[sent + 7 : sent + 15])
        # The older raw ping has a different legacy lifecycle ID from Sync.
        transport.notify(v4_frame(lifecycle(0, 41, 2), options=2))
        await self.wait_until(lambda: delegate.payloads)
        self.assertFalse(synchronization.done())
        self.assertEqual({}, device._active_process_pids)

        transport.notify(v4_frame(lifecycle(0, 513, 7), options=7))
        # Data can follow immediately, before the caller resumes from await.
        transport.notify(v4_frame(b"sync start\0", pid=513))
        transport.notify(b"\x06")
        self.assertEqual(513, await synchronization)
        await self.wait_until(lambda: delegate.sync_states)
        self.assertEqual([SyncState.START], delegate.sync_states)
        self.assertEqual({7: 513}, device._active_process_pids)
        self.assertIn((0, lifecycle(0, 513, 7), 7), delegate.payloads)
        self.assertEqual([], delegate.errors)

    async def test_collected_data_is_live_and_synchronized_data_is_past(self) -> None:
        transport = FakeTransport("4.1.0")
        delegate = RecordingDelegate()
        device = await self.connect(transport, delegate)
        streams = vars(device.measurements)
        calls: list[tuple[str, Reading]] = []
        for name, stream in streams.items():
            stream.subscribe(lambda reading, name=name: calls.append((name, reading)))
        transport.notify(v4_frame(lifecycle(0, 513, 7)))
        await self.collect_events(device, transport, [EventType.WEAR_STATE, EventType.ACTIVITY, EventType.USER])

        transport.notify(v4_frame(SESSION, pid=514))
        await self.wait_until(lambda: calls)
        # Every measurement stream receives its one sample of the session.
        self.assertEqual(sorted(streams), sorted(name for name, _ in calls))
        live = dict(calls)
        self.assertEqual(
            {(Acquisition.LIVE, TimeOrigin.DEVICE)},
            {(reading.acquisition, reading.time_origin) for reading in live.values()},
        )
        self.assertEqual(
            HeartRate("device", 1700000000000, Acquisition.LIVE, TimeOrigin.DEVICE, 72), live["heart_rate"]
        )
        self.assertEqual((BodyPosition.SUPINE,), astuple(live["body_position"])[4:])
        self.assertEqual(EDA("device", 1700000000100, Acquisition.LIVE, TimeOrigin.DEVICE, 2.5), live["eda"])
        self.assertEqual((52.25, 21.0, 100.0, 1.5, 90.0, 0.75), astuple(live["gps"])[4:])
        start, mark = 1700000000000, 1700000000500
        events: list[tuple[int, int | None, bool, DeviceEvent]] = [
            (start, start, False, WearStateEvent(wear_state=WearState.PLACED_PROPERLY, confidence=None)),
            (start, start, False, PressureWearStateEvent(wear_state=WearState.DETACHED, confidence=None)),
            # The walking period is still going on.
            (start, None, False, ActivityEvent(activity=ActivityType.WALKING, confidence=None)),
            (mark, mark, False, UserEvent(confidence=None)),
        ]
        # Collect does not list the cannula wear state, so it is not delivered live.
        live_events = [entry for entry in events if not isinstance(entry[3], PressureWearStateEvent)]
        self.assertEqual(live_events, delegate.events)

        calls.clear()
        delegate.events.clear()
        # NEXT_PACKAGE with the remaining size.
        transport.notify(v4_frame(SESSION, pid=513, options=(3 << 32) | 1000))
        await self.wait_until(lambda: calls)
        self.assertEqual(
            {name: replace(reading, acquisition=Acquisition.SYNC) for name, reading in live.items()}, dict(calls)
        )
        # A synced record arrives once, so every synced event is delivered.
        self.assertEqual([(s, e, True, ev) for s, e, _, ev in events], delegate.events)
        self.assertEqual([], delegate.errors)

    async def test_a_rejected_collect_keeps_the_events_of_the_previous_one(self) -> None:
        transport = FakeTransport("4.1.0")
        delegate = RecordingDelegate()
        device = await self.connect(transport, delegate)
        await self.collect_events(device, transport, [EventType.WEAR_STATE])

        sent = len(transport.command_bytes)
        rejected = asyncio.create_task(device.collect([], [], [EventType.ACTIVITY]))
        await self.wait_for_command(transport, sent)
        transport.notify(v4_frame(lifecycle(1, 0, 8) + bytes((6,))))
        transport.notify(b"\x06")
        with self.assertRaisesRegex(AidlabError, "^collect: busy$"):
            await asyncio.wait_for(rejected, timeout=0.5)

        transport.notify(v4_frame(SESSION, pid=514))
        await self.wait_until(lambda: delegate.events)
        self.assertEqual([WearStateEvent], [type(entry[3]) for entry in delegate.events])

    async def test_a_rejected_collect_keeps_the_events_of_a_concurrent_one(self) -> None:
        transport = FakeTransport("4.1.0")
        delegate = RecordingDelegate()
        device = await self.connect(transport, delegate)

        rejected = asyncio.create_task(device.collect([], [], [EventType.WEAR_STATE]))
        accepted = asyncio.create_task(device.collect([], [], [EventType.ACTIVITY]))
        await self.wait_for_command(transport)
        sent = len(transport.command_bytes)
        transport.notify(v4_frame(lifecycle(1, 0, 8) + bytes((6,))))
        transport.notify(b"\x06")
        with self.assertRaisesRegex(AidlabError, "^collect: busy$"):
            await asyncio.wait_for(rejected, timeout=0.5)
        await self.wait_for_command(transport, sent)
        transport.notify(v4_frame(lifecycle(0, 514, 8)))
        transport.notify(b"\x06")
        self.assertEqual(514, await asyncio.wait_for(accepted, timeout=0.5))

        transport.notify(v4_frame(SESSION, pid=514))
        await self.wait_until(lambda: delegate.events)
        self.assertEqual([ActivityEvent], [type(entry[3]) for entry in delegate.events])

    async def test_an_empty_payload_to_a_process_closes_its_stdin(self) -> None:
        for firmware, frame in (
            ("4.1.0", bytes((4, 0x0A, 0, 0, 0, 0x05, 0x01))),
            ("3.7.111", bytes((3, 0x0A, 1, 7, 0, 0x05, 0x01))),
        ):
            with self.subTest(firmware=firmware):
                transport = FakeTransport(firmware)
                device = await self.connect(transport)

                sent = asyncio.create_task(device.send(b"", process_id=0x105))
                await self.wait_for_command(transport)
                if firmware == "4.1.0":
                    transport.notify(b"\x06")
                await asyncio.wait_for(sent, timeout=0.5)
                # V4 sends a 20-byte header with package size 0; V3 a header-only frame of size 7.
                self.assertEqual(frame, transport.command_bytes[:7])
                self.assertEqual(20 if firmware == "4.1.0" else 7, len(transport.command_bytes))
                await device.disconnect()

    async def test_codes_of_a_later_core_arrive_as_unknown_and_an_unknown_exercise_does_not_arrive(self) -> None:
        positions: list[BodyPosition] = []
        delegate = RecordingDelegate()
        device = await self.connect(FakeTransport("4.1.0"), delegate)
        device.measurements.body_position.subscribe(lambda sample: positions.append(sample.position))

        # Wear state, cannula wear state, exercise and activity events with a code this SDK does not know.
        for event_type in (0, 1, 3, 4):
            native = _AidlabEvent(type=event_type, code=99, timestamp=1, end_timestamp=1, confidence=-1)
            device._event_callback(None, False, pointer(native))
        device._body_position_callback(None, False, 1, 99)
        burpee = _AidlabEvent(type=3, code=Exercise.BURPEE, timestamp=1, end_timestamp=1, confidence=0.5)
        device._event_callback(None, False, pointer(burpee))

        (_, _, _, wear), (_, _, _, cannula), (_, _, _, activity), exercise = delegate.events
        self.assertEqual((1, 1, False, ExerciseEvent(confidence=0.5, exercise=Exercise.BURPEE)), exercise)
        assert isinstance(wear, WearStateEvent)
        assert isinstance(cannula, PressureWearStateEvent)
        assert isinstance(activity, ActivityEvent)
        self.assertEqual(WearState.UNKNOWN, wear.wear_state)
        self.assertEqual(WearState.UNKNOWN, cannula.wear_state)
        self.assertEqual(ActivityType.UNKNOWN, activity.activity)
        self.assertEqual([BodyPosition.UNKNOWN], positions)
        await device.disconnect()

    async def test_on_device_analysis_records_are_events(self) -> None:
        transport = FakeTransport("4.0.3")
        delegate = RecordingDelegate()
        device = await self.connect(transport, delegate)
        await self.collect_events(device, transport, [EventType.ECG, EventType.SLEEP])
        now = 1700000001000
        night = now - 28800000
        model = 2 << 24 | 1 << 16 | 3
        stages = {
            0: SleepPeriod.UNKNOWN,
            1: SleepPeriod.UNKNOWN,
            2: SleepPeriod.WAKE,
            3: SleepPeriod.LIGHT,
            4: SleepPeriod.DEEP,
            5: SleepPeriod.REM,
            6: SleepPeriod.UNKNOWN,
        }
        records = [
            event_record(5, 1, now - 89, now - 89, 0.875, model),
            event_record(5, 28, now - 30000, 0, 0.75, model, aux=b"(AFIB"),
            event_record(5, 28, now - 30000, now - 1000, 0.8125, model, aux=b"(AFIB"),
            event_record(5, 28, now - 20000, now - 10000, -1, model, aux=b"(SBR"),
            event_record(5, 28, now - 10000, now - 10000, -1, model, aux=b"(N"),
            event_record(5, 28, now - 5000, now - 4000, -1, model, aux=b"(VT"),
            event_record(5, 14, now - 4000, now - 500, -1, model, subtyp=0x10),
            event_record(5, 14, now - 500, now - 500, -1, model),
            *(event_record(6, code, night + code, night + code + 1000, -1, 1 << 24) for code in stages),
            # Event types this SDK does not know: 7 of older development firmware and 8 of a later core.
            event_record(7, EventType.SLEEP << 8 | 1, now, now, -1, 0),
            event_record(8, 0, now, now, -1, model),
        ]

        transport.notify(v4_frame(event_session(b"".join(records), now), pid=514))
        await self.wait_until(lambda: any(isinstance(entry[3], SleepEvent) for entry in delegate.events))

        def ecg(
            start: int,
            end: int | None,
            anntyp: int,
            rhythm: ECGRhythm | None,
            aux: str | None = None,
            subtyp: int = 0,
            confidence: float | None = None,
        ) -> tuple[int, int | None, bool, DeviceEvent]:
            return (
                start,
                end,
                False,
                ECGEvent(
                    confidence=confidence,
                    anntyp=anntyp,
                    subtyp=subtyp,
                    aux=aux,
                    rhythm=rhythm,
                    model_version="2.1.3",
                ),
            )

        expected: list[tuple[int, int | None, bool, DeviceEvent]] = [
            ecg(now - 89, now - 89, 1, None, confidence=0.875),
            # Atrial fibrillation reported open, then closed.
            ecg(now - 30000, None, 28, ECGRhythm.ATRIAL_FIBRILLATION, "(AFIB", confidence=0.75),
            ecg(now - 30000, now - 1000, 28, ECGRhythm.ATRIAL_FIBRILLATION, "(AFIB", confidence=0.8125),
            ecg(now - 20000, now - 10000, 28, ECGRhythm.SINUS_BRADYCARDIA, "(SBR"),
            ecg(now - 10000, now - 10000, 28, ECGRhythm.NORMAL_SINUS, "(N"),
            ecg(now - 5000, now - 4000, 28, ECGRhythm.UNKNOWN, "(VT"),
            ecg(now - 4000, now - 500, 14, ECGRhythm.NOISE, subtyp=0x10),
            ecg(now - 500, now - 500, 14, ECGRhythm.UNKNOWN),
            *(
                (
                    night + code,
                    night + code + 1000,
                    False,
                    SleepEvent(
                        period=period,
                        confidence=None,
                        model_version="1.0.0",
                    ),
                )
                for code, period in stages.items()
            ),
        ]
        self.assertEqual(expected, delegate.events)
        self.assertEqual([], delegate.errors)

    async def test_collect_rejects_what_the_firmware_does_not_support(self) -> None:
        for firmware, stored, events, unsupported in (
            ("3.7.111", [DataType.EDA], [], "EDA"),
            ("3.7.112", [], [EventType.SLEEP, EventType.ECG], "ECG, SLEEP"),
            ("3.7.112", [DataType.EDA], [EventType.SLEEP], "EDA, SLEEP"),
            ("4.1.0", [], [EventType.PRESSURE_WEAR_STATE], "PRESSURE_WEAR_STATE"),
            ("3.4.42", [], [EventType.USER, EventType.ACTIVITY], "USER"),
        ):
            with self.subTest(firmware=firmware, unsupported=unsupported):
                transport = FakeTransport(firmware)
                device = await self.connect(transport)

                with self.assertRaisesRegex(ValueError, f"^Firmware {firmware} does not support: {unsupported}$"):
                    await device.collect([DataType.ECG], stored, events)
                self.assertEqual(b"", transport.command_bytes)
                await device.disconnect()

    async def test_collect_rejects_values_outside_the_enums(self) -> None:
        # Bit 999 does not fit the 64-bit mask, so it used to vanish and collect succeeded with nothing.
        transport = FakeTransport("4.0.3")
        device = await self.connect(transport)

        async def collect_from_untyped_client(live, stored, events) -> None:
            with self.subTest(live=live, stored=stored, events=events), self.assertRaises(ValueError):
                await device.collect(live, stored, events)

        await collect_from_untyped_client([999], [], [])
        await collect_from_untyped_client([], [64], [])
        await collect_from_untyped_client([], [], [99])
        self.assertEqual(b"", transport.command_bytes)
        await device.disconnect()

    async def test_collect_sends_the_events_as_a_third_mask_on_aidlab_2(self) -> None:
        for firmware, events, command in (
            # An empty list turns the detectors off.
            ("4.0.0", [], b"collect flags 00000001 00000100 00000000\0"),
            (
                "4.0.0",
                [EventType.ECG, EventType.SLEEP],
                b"collect flags 00000001 00000100 00000060\0",
            ),
            ("4.0.3", [EventType.SLEEP], b"collect flags 00000001 00000100 00000040\0"),
            # Events the SDK derives add their data types; only the detectors reach the events mask.
            (
                "4.0.0",
                [EventType.WEAR_STATE, EventType.ACTIVITY, EventType.EXERCISE],
                b"collect flags 00000069 00000120 00000000\0",
            ),
        ):
            with self.subTest(firmware=firmware, events=events):
                transport = FakeTransport(firmware)
                device = await self.connect(transport)

                collected = asyncio.create_task(device.collect([DataType.ECG], [DataType.HEART_RATE], events))
                await self.wait_for_command(transport)
                transport.notify(v4_frame(lifecycle(0, 5, 8)))
                transport.notify(b"\x06")
                self.assertEqual(5, await asyncio.wait_for(collected, timeout=0.5))
                self.assertIn(command, transport.command_bytes)
                await self.drop_link(device, transport)

    async def test_command_ignores_the_rejection_of_an_earlier_unknown_raw_command(self) -> None:
        transport = FakeTransport("4.1.0")
        device = await self.connect(transport)

        raw = asyncio.create_task(device.send("unknown_command"))
        await self.wait_for_command(transport)
        transport.notify(b"\x06")
        await raw
        sent = len(transport.command_bytes)

        synchronization = asyncio.create_task(device.start_synchronization())
        await self.wait_for_command(transport, sent)
        transport.notify(b"\x06")
        # The shell rejects the unknown command after the next command went out.
        transport.notify(v4_frame(b"\x01"))
        transport.notify(v4_frame(lifecycle(1, 0, 0xFF) + bytes((1,))))
        transport.notify(v4_frame(lifecycle(0, 4, 7)))
        self.assertEqual(4, await asyncio.wait_for(synchronization, timeout=0.5))

    async def test_collect_auto_sync_reports_its_pid_without_public_process_names(self) -> None:
        transport = FakeTransport("3.7.90")
        delegate = RecordingDelegate()
        device = await self.connect(transport, delegate)

        def receive(payload: bytes, pid: int = 0) -> None:
            # Firmware 3.7.90 uses the V3.1 transport header and reports the
            # synchronization it starts internally through the system stream.
            header = struct.pack("<BHBHQ", 1, len(payload), 0, pid, 0)
            device._did_receive_chunk(header + bytes(6))
            device._did_receive_chunk(payload)

        collected = asyncio.create_task(device.collect([DataType.ECG], []))
        await self.wait_for_command(transport)
        receive(lifecycle(0, 1, 8))
        receive(lifecycle(0, 2, 7))
        self.assertEqual(1, await collected)
        receive(b"sync start\0", pid=2)

        self.assertEqual({8: 1, 7: 2}, device._active_process_pids)
        self.assertEqual([SyncState.START], delegate.sync_states)
        self.assertEqual([(0, lifecycle(0, 1, 8), 0), (0, lifecycle(0, 2, 7), 0)], delegate.payloads)

    async def test_collect_sends_binary_flags_before_firmware_3_7_80(self) -> None:
        transport = FakeTransport("3.7.79")
        device = await self.connect(transport)

        collected = asyncio.create_task(device.collect([DataType.ECG], [DataType.STEPS]))
        await self.wait_for_command(transport)
        # The V3 header takes 7 bytes; both flag words are big-endian.
        self.assertEqual(b"collect on " + bytes((0, 0, 0, 1, 0, 0, 0, 0x80)), transport.command_bytes[7:])

        transport.notify(v3_frame(lifecycle(0, 5, 8)))
        self.assertEqual(5, await collected)

    async def test_a_collect_that_finds_a_sync_running_succeeds(self) -> None:
        transport = FakeTransport("3.7.107")
        device = await self.connect(transport)

        collected = asyncio.create_task(device.collect([DataType.ECG], []))
        await self.wait_for_command(transport)
        transport.notify(v3_frame(lifecycle(0, 1, 8)))
        # Firmware 3.7.84-3.7.110 starts a sync with collect and refuses it while another sync runs.
        transport.notify(v3_frame(lifecycle(1, 0, 7)))
        self.assertEqual(1, await collected)

    async def test_an_ended_collect_leaves_the_process_table(self) -> None:
        transport = FakeTransport("3.7.107")
        delegate = RecordingDelegate()
        device = await self.connect(transport, delegate)

        collected = asyncio.create_task(device.collect([DataType.ECG], []))
        await self.wait_for_command(transport)
        transport.notify(v3_frame(lifecycle(0, 1, 8)))
        transport.notify(v3_frame(lifecycle(0, 2, 7)))
        self.assertEqual(1, await collected)
        # Aidlab 1 up to 3.7.110 reports the ended collect process with process ID 1.
        transport.notify(v3_frame(lifecycle(2, 1, 1)))
        await self.wait_until(lambda: delegate.exits == [(1, None)])

        sent = len(transport.command_bytes)
        collected = asyncio.create_task(device.collect([DataType.ECG], []))
        await self.wait_for_command(transport, sent)
        # The next collect goes to the shell instead of the ended process.
        self.assertEqual(b"\x00\x00", transport.command_bytes[sent + 5 : sent + 7])
        transport.notify(v3_frame(lifecycle(0, 3, 8)))
        transport.notify(v3_frame(lifecycle(0, 4, 7)))
        self.assertEqual(3, await collected)

    async def test_firmware_without_processes_runs_commands_without_them(self) -> None:
        transport = FakeTransport("2.2.17")
        device = await self.connect(transport)

        self.assertIsNone(await device.start_synchronization())
        self.assertIsNone(await device.stop_synchronization())
        self.assertIn(b"sync stop", transport.command_bytes)

    async def test_legacy_collect_applies_the_storage_list(self) -> None:
        # From firmware 2.2.18 a sync process confirms each command.
        for firmware, confirmation in (
            ("2.2.10", [v1_frame(b"RECEIVED")]),
            ("2.3.24", [v3_frame(lifecycle(0, 7, 7)), v3_frame(b"RECEIVED", pid=7)]),
        ):
            with self.subTest(firmware=firmware):
                await self.check_legacy_storage_list(firmware, confirmation)

    async def check_legacy_storage_list(self, firmware: str, confirmation: list[bytes]) -> None:
        transport = FakeTransport(firmware)
        device = await self.connect(transport)

        def commands() -> list[str]:
            return re.findall(r"sync \w+ \w+", transport.command_bytes.decode("latin-1"))

        with self.assertRaisesRegex(ValueError, "cannot store: SOUND_VOLUME"):
            await device.collect([DataType.ECG], [DataType.SOUND_VOLUME])
        self.assertEqual([], commands())

        collected = asyncio.create_task(
            device.collect([DataType.RESPIRATION_RATE], [DataType.ECG, DataType.RR], [EventType.ACTIVITY])
        )

        async def acknowledge(sent: int) -> None:
            await self.wait_until(lambda: len(commands()) == sent)
            for frame in confirmation:
                transport.notify(frame)

        for sent in range(1, 9):
            await acknowledge(sent)
        self.assertIsNone(await collected)
        self.assertEqual(
            [
                "sync enable ecg",
                "sync disable respir",
                "sync disable temper",
                "sync enable heartR",
                "sync disable orient",
                "sync disable accel",
                "sync enable activi",
                "sync disable steps",
            ],
            commands(),
        )
        self.assertEqual({LEGACY_RESPIRATION, LEGACY_ACTIVITY}, set(device._legacy_notify_tasks))

        # A new configuration replaces the previous streams.
        replaced = asyncio.create_task(device.collect([DataType.ECG], []))
        for sent in range(9, 17):
            await acknowledge(sent)
        await replaced
        self.assertEqual({LEGACY_ECG}, set(device._legacy_notify_tasks))

        # The streams end without a command.
        self.assertIsNone(await device.stop_collect())
        self.assertEqual({}, device._legacy_notify_tasks)
        self.assertEqual(16, len(commands()))
        await device.disconnect()

    async def test_a_legacy_stream_ends_with_its_session(self) -> None:
        for reconfiguration in ("concurrent", "during a link loss"):
            with self.subTest(reconfiguration=reconfiguration):
                transport = FakeTransport("2.2.0")
                device = await self.connect(transport)
                await device.collect([DataType.ECG])

                if reconfiguration == "concurrent":
                    await asyncio.gather(device.collect([DataType.ECG]), device.collect([DataType.ECG]))
                    await device.disconnect()
                else:
                    reconfigured = asyncio.create_task(device.collect([DataType.ECG]))
                    # The link drops while the collect stops the previous stream.
                    await asyncio.sleep(0)
                    transport.drop()
                    with self.assertRaisesRegex(AidlabError, "not connected"):
                        await reconfigured
                await self.wait_until(lambda: asyncio.all_tasks() == {asyncio.current_task()})

    async def test_connect_skips_the_clock_before_firmware_2_2_2(self) -> None:
        transport = FakeTransport("2.2.0")
        await self.connect(transport)

        self.assertEqual([], transport.writes)

    async def test_a_nak_fails_its_frame_at_once(self) -> None:
        transport = FakeTransport("4.1.0")
        device = await self.connect(transport)

        rejected = asyncio.create_task(device.send(b"\x01\x02\x03", process_id=5))
        await self.wait_for_command(transport)
        transport.notify(bytes((0x15, 12)))
        with self.assertRaisesRegex(AidlabError, "NAK code 12"):
            await rejected

        accepted = asyncio.create_task(device.send(b"\x04", process_id=5))
        await self.wait_until(lambda: len(transport.command_bytes) > 23)
        transport.notify(bytes((0x06,)))
        await accepted
        self.assertEqual(0, transport.disconnect_calls)

    async def test_a_cancelled_send_holds_the_next_until_the_device_resolves_its_frame(self) -> None:
        transport = FakeTransport("4.1.0")
        device = await self.connect(transport)

        first = asyncio.create_task(device.send(b"\x01", process_id=5))
        await self.wait_for_command(transport)
        sent = len(transport.command_bytes)
        first.cancel()
        # The core refuses a frame while another awaits its ACK, so the next send waits for it.
        second = asyncio.create_task(device.send(b"\x02", process_id=5))
        transport.notify(bytes((0x06,)))
        with self.assertRaises(asyncio.CancelledError):
            await first
        await self.wait_for_command(transport, sent)
        transport.notify(bytes((0x06,)))
        await second

    async def test_commands_wait_their_turn(self) -> None:
        async def sent(transport: FakeTransport, command: bytes, *result: bytes) -> None:
            """Waits for `command` to leave, confirms its frame and delivers `result`."""
            await self.wait_until(lambda: command in transport.command_bytes)
            transport.notify(b"\x06")
            for payload in result:
                transport.notify(v4_frame(payload))

        async def synchronizing() -> tuple[FakeTransport, Device, asyncio.Task[int | None]]:
            """A connected device whose `sync fast` awaits its result."""
            transport = FakeTransport("4.1.0")
            device = await self.connect(transport)
            first = asyncio.create_task(device.start_synchronization())
            await self.wait_until(lambda: b"sync fast" in transport.command_bytes)
            transport.notify(b"\x06")
            return transport, device, first

        with self.subTest("typed and raw commands leave in call order, each after the result of the one before"):
            transport = FakeTransport("4.1.0")
            device = await self.connect(transport)
            commands = [device.collect([DataType.ECG], []), device.stop_collect(), device.send("ping")]
            collected, stopped, raw = (asyncio.create_task(command) for command in commands)
            await self.wait_until(lambda: b"collect flags" in transport.command_bytes)
            transport.notify(b"\x06")
            # The frame is confirmed; the result is still due.
            await asyncio.sleep(0.01)
            self.assertNotIn(b"collect off", transport.command_bytes)
            self.assertNotIn(b"ping", transport.command_bytes)
            transport.notify(v4_frame(lifecycle(0, 514, 8)))
            self.assertEqual(514, await collected)
            await self.wait_until(lambda: b"collect off" in transport.command_bytes)
            await asyncio.sleep(0.01)
            self.assertNotIn(b"ping", transport.command_bytes)
            transport.notify(b"\x06")
            transport.notify(v4_frame(lifecycle(0, 514, 8)))
            self.assertEqual(514, await stopped)
            await sent(transport, b"ping")
            await raw
            await device.disconnect()

        with self.subTest("a lost link fails the waiting commands with the one in flight, unsent"):
            transport, device, first = await synchronizing()
            waiting = [
                asyncio.create_task(command)
                for command in (device.send("ping"), device.collect([], []), device.clear_synchronization())
            ]
            await asyncio.sleep(0.01)
            transport.drop()
            for task in (first, *waiting):
                with self.assertRaises(DisconnectedError):
                    await asyncio.wait_for(task, timeout=0.5)
            for command in (b"ping", b"collect flags", b"sync clear"):
                self.assertNotIn(command, transport.command_bytes)

        with self.subTest("a cancelled waiting command is never sent"):
            transport, device, first = await synchronizing()
            cancelled = asyncio.create_task(device.send("ping"))
            await asyncio.sleep(0.01)
            cancelled.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await cancelled
            transport.notify(v4_frame(lifecycle(0, 4, 7)))
            self.assertEqual(4, await first)
            cleared = asyncio.create_task(device.clear_synchronization())
            await sent(transport, b"sync clear", lifecycle(0, 5, 7))
            self.assertEqual(5, await cleared)
            self.assertNotIn(b"ping", transport.command_bytes)
            await device.disconnect()

        with self.subTest("disconnect() while streaming fails the unsent commands, stops live after the one in flight"):
            transport = FakeTransport("4.1.0")
            device = await self.connect(transport)
            collected = asyncio.create_task(device.collect([DataType.ECG], []))
            await sent(transport, b"collect flags", lifecycle(0, 514, 8))
            self.assertEqual(514, await collected)
            first = asyncio.create_task(device.start_synchronization())
            await sent(transport, b"sync fast")
            unsent = asyncio.create_task(device.clear_synchronization())
            await asyncio.sleep(0.01)
            disconnecting = asyncio.create_task(device.disconnect())
            await asyncio.sleep(0.01)
            with self.assertRaises(DisconnectedError):
                await asyncio.wait_for(device.send("ping"), timeout=0.5)
            self.assertNotIn(b"collect off", transport.command_bytes)
            transport.notify(v4_frame(lifecycle(0, 4, 7)))
            self.assertEqual(4, await first)
            with self.assertRaises(DisconnectedError):
                await asyncio.wait_for(unsent, timeout=0.5)
            await sent(transport, b"collect off", lifecycle(0, 514, 8))
            await disconnecting
            self.assertNotIn(b"sync clear", transport.command_bytes)
            self.assertNotIn(b"ping", transport.command_bytes)
            self.assertEqual(1, transport.disconnect_calls)
            self.assertFalse(device.is_connected)

        with self.subTest("the next command runs after the one in flight times out"):
            transport, device, first = await synchronizing()
            transport.notify(v4_frame(lifecycle(0, 4, 7)))
            self.assertEqual(4, await first)
            device._SYNC_EXIT_TIMEOUT = 0.05
            stopped, raw = asyncio.create_task(device.stop_synchronization()), asyncio.create_task(device.send("ping"))
            # The shell accepts the stop; the exit of the sync never arrives.
            await sent(transport, b"sync stop", lifecycle(0, 4, 7))
            with self.assertRaises(AidlabTimeoutError) as raised:
                await stopped
            self.assertEqual(TimeoutStage.PROCESS_EXIT, raised.exception.stage)
            await sent(transport, b"ping")
            await raw

    async def test_a_raw_shell_command_completes_once_delivered(self) -> None:
        transport = FakeTransport("4.1.0")
        device = await self.connect(transport)

        # The kill builtin starts no process, so no create lifecycle follows.
        sent = asyncio.create_task(device.send("kill 5"))
        await self.wait_until(lambda: transport.command_bytes.count(bytes((4, 0x0A))) == 1)
        transport.notify(bytes((0x06,)))
        await sent

    async def test_a_sync_stops_through_the_shell(self) -> None:
        transport = FakeTransport("4.1.0")
        device = await self.connect(transport)

        synchronization = asyncio.create_task(device.start_synchronization())
        await self.wait_for_command(transport)
        transport.notify(bytes((0x06,)))
        transport.notify(v4_frame(lifecycle(0, 4, 7)))
        self.assertEqual(4, await synchronization)

        stopped = asyncio.create_task(device.stop_synchronization())
        sent = len(transport.command_bytes)
        await self.wait_for_command(transport, sent)
        # The shell answers `sync stop` like a built-in, with the sync PID; the stop ends with its `exited`.
        transport.notify(bytes((0x06,)))
        transport.notify(v4_frame(lifecycle(0, 4, 7)))
        await self.wait_until(lambda: device._lifecycle_waiters)
        self.assertFalse(stopped.done())
        transport.notify(v4_frame(lifecycle(2, 4, 7) + bytes((143,))))
        self.assertEqual(4, await stopped)

    async def test_a_command_ignores_the_process_of_an_earlier_raw_command(self) -> None:
        transport = FakeTransport("4.1.0")
        device = await self.connect(transport)

        raw = asyncio.create_task(device.send("set led_brght 10"))
        synchronization = asyncio.create_task(device.start_synchronization())

        async def acknowledge(frames: int) -> None:
            await self.wait_until(lambda: transport.command_bytes.count(bytes((4, 0x0A))) == frames)
            transport.notify(bytes((0x06,)))

        await acknowledge(1)
        await acknowledge(2)
        await raw
        transport.notify(v4_frame(lifecycle(0, 2, 3)))
        transport.notify(v4_frame(lifecycle(0, 4, 7)))
        self.assertEqual(4, await synchronization)

    async def test_a_lost_link_fails_the_frame_awaiting_its_ack(self) -> None:
        transport = FakeTransport("4.1.0")
        delegate = RecordingDelegate()
        device = await self.connect(transport, delegate)

        sent = asyncio.create_task(device.send(b"\x01", process_id=5))
        await self.wait_for_command(transport)
        transport.drop()
        with self.assertRaisesRegex(AidlabError, "Device disconnected"):
            await asyncio.wait_for(sent, timeout=1.0)
        self.assertEqual([DisconnectReason.DEVICE_DISCONNECTED], delegate.disconnections)
        self.assertEqual(0, transport.disconnect_calls)
        with self.assertRaisesRegex(AidlabError, "not connected"):
            await device.send(b"\x02")

    async def test_a_payload_the_core_refuses_fails(self) -> None:
        device = await self.connect(FakeTransport())

        with self.assertRaisesRegex(AidlabError, "rejected"):
            await device.send(b"")

    async def test_a_missed_ack_ends_the_session_with_a_timeout(self) -> None:
        transport = FakeTransport("4.1.0")
        delegate = RecordingDelegate()
        device = await self.connect(transport, delegate)

        device._FRAME_ACK_TIMEOUT = 0.01
        with self.assertRaises(AidlabTimeoutError) as raised:
            await device.send(b"\x01", process_id=5)
        self.assertEqual(TimeoutStage.FRAME_CONFIRMATION, raised.exception.stage)
        self.assertEqual([DisconnectReason.TIMEOUT], delegate.disconnections)
        self.assertEqual([], delegate.errors)
        self.assertEqual(1, transport.disconnect_calls)

    async def test_a_protocol_error_ends_the_session(self) -> None:
        transport = FakeTransport("2.2.10")
        delegate = RecordingDelegate()
        await self.connect(transport, delegate)

        transport.notify(bytes((7, 7, 7, 7, 7)))
        await self.wait_until(lambda: delegate.disconnections)
        self.assertEqual([ProtocolViolationError], [type(error) for error in delegate.errors])
        self.assertEqual([DisconnectReason.UNKNOWN_ERROR], delegate.disconnections)

    async def test_a_failed_stream_is_reported(self) -> None:
        transport = FakeTransport()
        delegate = RecordingDelegate()
        device = await self.connect(transport, delegate)

        # The battery level is optional.
        transport.notify(RuntimeError("battery gone"), BATTERY)
        await self.wait_until(lambda: delegate.errors)
        self.assertTrue(device.is_connected)

        transport.notify(RuntimeError("link gone"))
        await self.wait_until(lambda: delegate.disconnections)
        self.assertEqual(
            ["Battery notifications failed: battery gone", "Command notifications failed: link gone"],
            [error.message for error in delegate.errors],
        )
        self.assertEqual([DisconnectReason.UNKNOWN_ERROR], delegate.disconnections)

    async def test_streams_may_be_async_generators(self) -> None:
        transport = GeneratorTransport("4.1.0")
        delegate = RecordingDelegate()
        device = await self.connect(transport, delegate)

        sent = asyncio.create_task(device.send(b"\x01", process_id=5))
        await self.wait_until(lambda: transport.command_bytes and COMMAND in transport._streams)
        transport.notify(bytes((0x06,)))
        await sent
        transport.drop()
        await self.wait_until(lambda: delegate.disconnections)
        self.assertEqual([DisconnectReason.DEVICE_DISCONNECTED], delegate.disconnections)

    async def test_a_failing_did_connect_keeps_the_session(self) -> None:
        class FailingDelegate(RecordingDelegate):
            def did_connect(self, device: Device) -> None:
                raise ValueError("app failure")

        transport = FakeTransport()
        device = Device("device", transport=transport)
        self.addAsyncCleanup(device.disconnect)
        with self.assertRaisesRegex(ValueError, "app failure"):
            await device.connect(FailingDelegate())
        self.assertTrue(device.is_connected)
        self.assertEqual(0, transport.disconnect_calls)

    async def test_a_failed_connect_raises_without_a_disconnect(self) -> None:
        class FailingTransport(FakeTransport):
            async def read_char(self, uuid: str) -> bytes:
                raise OSError("read failed")

        transport = FailingTransport()
        delegate = RecordingDelegate()
        device = Device("device", transport=transport)
        with self.assertRaisesRegex(OSError, "read failed"):
            await device.connect(delegate)
        self.assertFalse(device.is_connected)
        self.assertEqual(1, transport.disconnect_calls)
        self.assertEqual([], delegate.disconnections)

    async def test_one_address_has_one_connected_device(self) -> None:
        first = await self.connect(FakeTransport())
        with self.assertRaisesRegex(AidlabError, "Another Device is connected"):
            await Device("device", transport=FakeTransport()).connect(RecordingDelegate())

        await first.disconnect()
        await self.connect(FakeTransport())

    async def test_send_rejects_an_invalid_process_id(self) -> None:
        device = await self.connect(FakeTransport())
        for process_id in (-1, 0x10000):
            with self.subTest(process_id=process_id), self.assertRaisesRegex(ValueError, "Invalid process ID"):
                await device.send(b"ping", process_id=process_id)

    async def test_a_cancelled_connect_releases_the_link_and_the_core(self) -> None:
        subscribing = asyncio.Event()
        closing = asyncio.Event()
        closed = asyncio.Event()

        class StalledTransport(FakeTransport):
            async def notifications(self, uuid: str) -> AsyncIterator[bytes]:
                subscribing.set()
                await asyncio.Event().wait()
                raise AssertionError("unreachable")

            async def disconnect(self) -> None:
                closing.set()
                await closed.wait()
                await super().disconnect()

        transport = StalledTransport()
        delegate = RecordingDelegate()
        device = Device("device", transport=transport)
        connecting = asyncio.create_task(device.connect(delegate))
        await subscribing.wait()
        self.assertIsNotNone(device._aidlab_sdk_ptr)

        connecting.cancel()
        await closing.wait()
        # A task group that shuts down cancels the cleanup too.
        connecting.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await connecting
        # The address stays taken until the link is closed.
        with self.assertRaisesRegex(AidlabError, "Another Device is connected"):
            await Device("device", transport=FakeTransport()).connect(RecordingDelegate())

        closed.set()
        await self.wait_until(lambda: device._aidlab_sdk_ptr is None)
        self.assertEqual(1, transport.disconnect_calls)
        self.assertFalse(device.is_connected)
        self.assertEqual([], delegate.errors)
        await self.connect(FakeTransport())

    async def test_a_cancelled_disconnect_still_closes_the_link(self) -> None:
        closing = asyncio.Event()
        closed = asyncio.Event()

        class SlowTransport(FakeTransport):
            async def disconnect(self) -> None:
                closing.set()
                await closed.wait()
                await super().disconnect()

        transport = SlowTransport()
        delegate = RecordingDelegate()
        device = await self.connect(transport, delegate)

        disconnecting = asyncio.create_task(device.disconnect())
        await closing.wait()
        disconnecting.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await disconnecting

        closed.set()
        await self.wait_until(lambda: delegate.disconnections)
        self.assertEqual([DisconnectReason.APP_DISCONNECTED], delegate.disconnections)
        self.assertEqual(1, transport.disconnect_calls)

    async def test_missing_transport_does_not_leak_connected_address(self) -> None:
        device = Device("no-transport-device")
        with self.assertRaises(RuntimeError):
            await device.connect(RecordingDelegate())
        self.assertNotIn("no-transport-device", Device._connected_addresses)

    async def test_nul_terminated_firmware_revision_connects(self) -> None:
        transport = FakeTransport("3.7.111\x00\x00")
        device = await self.connect(transport)
        self.assertTrue(device.is_connected)
        self.assertEqual("3.7.111", device.firmware_revision)
        await device.disconnect()

    async def test_cancelled_disconnect_during_stop_collect_still_closes_link(self) -> None:
        stopping = asyncio.Event()
        stopped = asyncio.Event()

        class SlowStopTransport(FakeTransport):
            holds_writes = False

            async def write_char(self, uuid: str, data: bytes, response: bool = True) -> None:
                if self.holds_writes:
                    stopping.set()
                    await stopped.wait()
                await super().write_char(uuid, data, response)

        transport = SlowStopTransport("3.7.111")
        delegate = RecordingDelegate()
        device = await self.connect(transport, delegate)
        collect_task = asyncio.create_task(device.collect([DataType.ECG], []))
        await self.wait_until(lambda: len(transport.writes) > 0)
        transport.notify(v3_frame(lifecycle(0, 1, 8)))
        await collect_task

        # The stop is still being written when the caller is cancelled; once written, it has nothing left to wait for.
        transport.holds_writes = True
        disconnecting = asyncio.create_task(device.disconnect())
        await stopping.wait()
        disconnecting.cancel()
        stopped.set()
        with self.assertRaises(asyncio.CancelledError):
            await disconnecting

        self.assertEqual(1, transport.disconnect_calls)
        self.assertEqual([DisconnectReason.APP_DISCONNECTED], delegate.disconnections)
        self.assertNotIn(device.address, Device._connected_addresses)
