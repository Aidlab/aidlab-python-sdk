import asyncio
import unittest
from ctypes import c_uint8, pointer
from unittest.mock import Mock, patch

from test_device_core import FakeTransport

from aidlab import (
    AidlabError,
    AidlabTimeoutError,
    CommandRejectedError,
    Exercise,
    ExerciseEvent,
    InvalidDataError,
    RejectionReason,
    TimeoutStage,
)
from aidlab._bleak_adapter import BleakTransport
from aidlab._data_type import DataType
from aidlab._device import Device, _AidlabEvent
from aidlab._device_delegate import DeviceDelegate


class RecordingTransport(FakeTransport):
    def __init__(self):
        super().__init__()
        self.on_write = None

    async def write_char(self, uuid, data, response=True):
        await super().write_char(uuid, data, response)
        if self.on_write is not None:
            self.on_write()


class EventRecordingTransport(RecordingTransport):
    def __init__(self):
        super().__init__()
        self.write_event = asyncio.Event()

    async def write_char(self, uuid, data, response=True):
        await super().write_char(uuid, data, response)
        self.write_event.set()


class BlockingWriteTransport(RecordingTransport):
    def __init__(self):
        super().__init__()
        self.write_started = asyncio.Event()
        self.release_write = asyncio.Event()
        self.disconnected = False
        self.writes_after_disconnect = 0

    async def write_char(self, uuid, data, response=True):
        self.write_started.set()
        await self.release_write.wait()
        if self.disconnected:
            self.writes_after_disconnect += 1
        await super().write_char(uuid, data, response)

    async def disconnect(self):
        self.disconnected = True


class FakeCharacteristic:
    def __init__(self, properties):
        self.properties = properties


class FakeServices:
    def __init__(self, characteristic):
        self.characteristic = characteristic

    def get_characteristic(self, _uuid):
        return self.characteristic


class FakeBleakClient:
    def __init__(self, properties):
        self.services = FakeServices(FakeCharacteristic(properties))
        self.writes = []

    async def write_gatt_char(self, characteristic, data, response):
        self.writes.append((characteristic, bytes(data), response))


class SessionFormatsTransport(FakeTransport):
    def __init__(self, formats: bytes | None):
        super().__init__("4.0.0")
        self.formats = formats

    def has_characteristic(self, uuid: str) -> bool:
        return uuid != Device._SESSION_FORMATS or self.formats is not None

    async def read_char(self, uuid: str) -> bytes:
        if uuid == Device._SESSION_FORMATS:
            assert self.formats is not None
            return self.formats
        return await super().read_char(uuid)


class CommandLifecycleDevice(Device):
    def __init__(self, responses):
        super().__init__("test-device")
        self.responses = list(responses)
        self.sent = []
        self.firmware_revision = "4.0.0"
        self._is_connected = True
        # Without the native core, the firmware supports every data type and event.
        self.lib = Mock(
            AidlabSDK_unsupported_data_types=lambda data_types, sdk: 0,
            AidlabSDK_unsupported_events=lambda events, sdk: 0,
            AidlabSDK_collect_flags=lambda live, store, events, sdk: None,
            AidlabSDK_set_events=lambda events, sdk: 0,
        )

    async def send(self, payload, process_id=0):
        self.sent.append((payload, process_id))
        for response in self.responses.pop(0):
            self._notify_process_command_waiters(0, bytes(response))

    async def _send_payload(self, payload, process_id, *, process_command=False):
        await self.send(payload, process_id)


class LinkOrderTransport(FakeTransport):
    """Records when the link closes among the commands the device sent."""

    def __init__(self, events):
        super().__init__()
        self.events = events

    async def disconnect(self):
        self.events.append("link closed")


class LinkOrderDevice(CommandLifecycleDevice):
    def __init__(self, responses, events):
        super().__init__(responses)
        self.events = events
        self._transport = LinkOrderTransport(events)
        self.set_delegate(DeviceDelegate())

    async def send(self, payload, process_id=0):
        self.events.append(payload)
        await super().send(payload, process_id)


class LegacyCollectionDevice(CommandLifecycleDevice):
    def __init__(self):
        super().__init__([])
        self.firmware_revision = "2.3.24"

    async def send(self, payload, process_id=0):
        self.sent.append((payload, process_id))
        self._notify_process_command_waiters(0, bytes((0, 7, 0, 7)))
        self._notify_payload_waiters(7, b"RECEIVED")

    async def _collect_legacy(self, live_flags):
        self.collected_live_flags = live_flags


class DelayedAutoSyncDevice(CommandLifecycleDevice):
    def __init__(self):
        super().__init__([])
        self.firmware_revision = "3.7.110"
        self.collect_response_received = asyncio.Event()
        self.release_sync_response = asyncio.Event()

    async def send(self, payload, process_id=0):
        self.sent.append((payload, process_id))
        if len(self.sent) == 1:
            self._notify_process_command_waiters(0, bytes((0, 9, 0, 8)))
            self.collect_response_received.set()
            await self.release_sync_response.wait()
            self._notify_process_command_waiters(0, bytes((0, 4, 0, 7)))
            return
        self._notify_process_command_waiters(0, bytes((0, 6, 0, 2)))


class OrderingTransport(FakeTransport):
    def __init__(self, events):
        super().__init__()
        self.events = events

    async def connect(self):
        self.events.append("transport")

    async def read_char(self, uuid):
        raise ConnectionError("Battery unavailable")


class ConnectOrderingDevice(Device):
    def __init__(self):
        self.events: list[str] = []
        super().__init__("test-device", transport=OrderingTransport(self.events))

    async def _read_device_information(self, transport):
        del transport
        self.firmware_revision = "4.0.3"
        self.hardware_revision = "test"
        self.events.append("information")

    def _create(self, firmware_revision):
        self.events.append(f"core:{firmware_revision}")

    def _init_uuid_function_map(self):
        self.events.append("uuid_map")

    def _setup_unified_ble_callbacks(self):
        self.events.append("ble_callbacks")

    async def set_time(self, timestamp):
        del timestamp
        self.events.append("time")

    async def _setup_notifications(self, transport):
        del transport
        self.events.append("notifications")

    async def _notify_did_connect(self):
        self.events.append("did_connect")


class ProcessLifecycleDelegate(DeviceDelegate):
    def __init__(self):
        self.exits = []
        self.process_errors = []
        self.payloads = []

    def process_did_exit(self, device, pid, exit_status):
        self.exits.append((pid, exit_status))

    def did_receive_process_error(self, device, pid, payload, options=0):
        self.process_errors.append((pid, payload, options))

    def did_receive_process_output(self, device, pid, payload, options=0):
        self.payloads.append((pid, payload, options))


class DeviceCommandLifecycleTest(unittest.IsolatedAsyncioTestCase):
    async def test_ble_send_callbacks_are_ready_before_notifications(self):
        device = ConnectOrderingDevice()

        await device.connect(DeviceDelegate())

        self.assertTrue(device.is_connected)
        self.assertEqual(
            device.events,
            [
                "transport",
                "information",
                "core:4.0.3",
                "uuid_map",
                "ble_callbacks",
                "time",
                "notifications",
                "did_connect",
            ],
        )

    async def test_set_delegate_publicly_hands_off_callback_receiver(self):
        device = CommandLifecycleDevice([])
        delegate = ProcessLifecycleDelegate()

        device.set_delegate(delegate)

        self.assertIs(device._delegate, delegate)

    async def test_exercise_event_is_delivered_and_an_unknown_event_type_is_not(self):
        device = Device("test-device")
        events = []

        class Delegate(DeviceDelegate):
            def did_receive_event(self, device, start_ms, end_ms, is_past, event):
                events.append((start_ms, end_ms, is_past, event))

        device.set_delegate(Delegate())
        device._event_callback(None, False, pointer(_AidlabEvent(3, 3, 1700000000000, 1700000000000, 0.5)))
        # A later core may add event types.
        device._event_callback(None, False, pointer(_AidlabEvent(1000, 0, 1700000000000, 1700000000000, -1)))

        self.assertEqual(
            [
                (
                    1700000000000,
                    1700000000000,
                    False,
                    ExerciseEvent(
                        confidence=0.5,
                        exercise=Exercise.BURPEE,
                    ),
                )
            ],
            events,
        )

    async def test_process_error_callback_is_separate_from_payload_callback(self):
        device = Device("test-device")
        delegate = ProcessLifecycleDelegate()
        device.set_delegate(delegate)

        raw = (c_uint8 * 12)(*b"cat: missing")
        device._process_error_callback(None, 17, raw, len(raw), 9)

        self.assertEqual(delegate.process_errors, [(17, b"cat: missing", 9)])

    async def test_payload_callback_preserves_pid_binary_bytes_and_metadata(self):
        device = Device("test-device")
        delegate = ProcessLifecycleDelegate()
        device.set_delegate(delegate)
        payload = b"\x00\xff\xc3\xa9\n\x00"
        raw = (c_uint8 * len(payload))(*payload)

        device._received_message_c_callback(None, 513, raw, len(raw), 0x8100000000000002)
        device._received_message_c_callback(None, 0, None, 0, 4)

        self.assertEqual(
            delegate.payloads,
            [
                (513, payload, 0x8100000000000002),
                (0, b"", 4),
            ],
        )
        self.assertEqual(delegate.process_errors, [])

    async def test_process_command_waits_for_matching_accepted(self):
        device = CommandLifecycleDevice([[[0, 42, 0, 8]]])

        result = await device._send_process_command_result("collect flags 00000001 00000000")

        assert result is not None
        self.assertTrue(result.accepted)
        self.assertEqual(result.pid, 42)
        self.assertEqual(result.process_id, 8)
        self.assertEqual(device.sent, [("collect flags 00000001 00000000", 0)])

    async def test_process_command_accepts_dynamic_process_id(self):
        device = CommandLifecycleDevice([[[0, 7, 0, 0x9A]]])

        result = await device._send_process_command_result("custom_dynamic_command")

        assert result is not None
        self.assertEqual(result.pid, 7)
        self.assertEqual(result.process_id, -102)

    async def test_process_command_returns_rejected_result(self):
        device = CommandLifecycleDevice([[[1, 0, 0, 8]]])

        result = await device._send_process_command_result("collect flags 00000001 00000000")

        assert result is not None
        self.assertFalse(result.accepted)
        self.assertEqual(result.pid, 0)
        self.assertEqual(result.process_id, 8)

    async def test_public_process_command_returns_pid(self):
        device = CommandLifecycleDevice([[[0, 42, 0, 8]]])

        result = await device._send_process_command("collect flags 00000001 00000000")

        self.assertEqual(result, 42)

    async def test_public_process_command_raises_the_rejection_reason(self):
        # Aidlab 1 and released firmware send no reason byte.
        for response, reason, message in (
            ([1, 0, 0, 8, 5], RejectionReason.INVALID_ARGUMENT, "collect: invalid arguments"),
            ([1, 0, 0, 8], RejectionReason.UNKNOWN, "collect: unknown reason"),
        ):
            with self.subTest(response=response):
                device = CommandLifecycleDevice([[response]])

                with self.assertRaisesRegex(CommandRejectedError, f"^{message}$") as raised:
                    await device.collect([], [])

                self.assertEqual(raised.exception.reason, reason)

    async def test_rejection_of_a_command_without_a_process_type_does_not_answer_a_pending_command(self):
        device = CommandLifecycleDevice([[[1, 0, 0, 0xFF, 1], [0, 9, 0, 8]]])

        result = await device.collect([], [])

        self.assertEqual(result, 9)

    async def test_existing_process_command_returns_destination_pid_without_lifecycle_result(self):
        device = CommandLifecycleDevice([[]])

        result = await device._send_process_command("collect flags 00000002 00000000", process_id=9)

        self.assertEqual(result, 9)
        self.assertEqual(device.sent, [("collect flags 00000002 00000000", 9)])

    async def test_existing_process_command_result_is_absent_without_firmware_response(self):
        device = CommandLifecycleDevice([[]])

        result = await device._send_process_command_result("collect flags 00000002 00000000", process_id=9)

        self.assertIsNone(result)
        self.assertEqual(device.sent, [("collect flags 00000002 00000000", 9)])

    async def test_v2_history_is_independent_of_collect_format(self):
        for ecg, prefix in ((0, "collect"), (1, "collect --format=cbor")):
            device = CommandLifecycleDevice([[[0, 3, 0, 7]], [[0, 9, 0, 8]]])

            formats = bytes([2, ecg, 0, 0, 0, ecg, 0, 0, 0])
            await device._read_device_information(SessionFormatsTransport(formats))
            await device.start_synchronization()
            await device.collect([DataType.ECG], [DataType.ECG])
            self.assertEqual(
                device.sent,
                [
                    ("sync fast --accept=cbor", 0),
                    (f"{prefix} flags 00000001 00000001 00000000", 0),
                ],
            )

    async def test_session_formats_are_negotiated_per_connection(self):
        device = CommandLifecycleDevice([[[0, 3, 0, 7]]] + [[[0, 9, 0, 8]]] * 3)
        await device._read_device_information(SessionFormatsTransport(bytes([2, 1, 0, 0, 0, 0, 0, 0, 128])))
        await device.start_synchronization()
        await device.collect([DataType.ECG], [])
        await device.collect([], [DataType.ECG])
        await device._collect_locked(0, 1 << 31, 0)
        self.assertEqual(
            [cmd for cmd, _ in device.sent],
            [
                "sync fast --accept=cbor",
                "collect --format=cbor flags 00000001 00000000 00000000",
                "collect flags 00000000 00000001 00000000",
                "collect --format=cbor flags 00000000 80000000 00000000",
            ],
        )
        for formats in (None, bytes([3])):
            await device._read_device_information(SessionFormatsTransport(formats))
            self.assertEqual(device._synchronization_start_command(), "sync fast")
        for formats in (b"", bytes([2, 1])):
            with self.assertRaises(InvalidDataError):
                await device._read_device_information(SessionFormatsTransport(formats))

    async def test_high_level_collect_returns_pid(self):
        device = CommandLifecycleDevice([[[0, 9, 0, 8]]])

        result = await device.collect([], [])

        self.assertEqual(result, 9)

    async def test_stop_collect_goes_through_the_shell(self):
        device = CommandLifecycleDevice([[[0, 9, 0, 8]], [[0, 9, 0, 8]]])

        await device.collect([], [])
        result = await device.stop_collect()

        self.assertEqual(result, 9)
        self.assertEqual(
            device.sent,
            [("collect flags 00000000 00000000 00000000", 0), ("collect off", 0)],
        )

    async def test_collect_goes_to_the_collect_pid_up_to_firmware_3_7_113(self):
        for firmware, responses, pid in (
            ("3.7.113", [[[0, 9, 0, 8]], [], []], 9),
            ("3.7.114", [[[0, 9, 0, 8]], [[0, 9, 0, 8]], [[0, 9, 0, 8]]], 0),
        ):
            with self.subTest(firmware=firmware):
                device = CommandLifecycleDevice(responses)
                device.firmware_revision = firmware

                await device.collect([], [])
                reconfigured_pid = await device.collect([DataType.ECG], [])
                stopped_pid = await device.stop_collect()

                self.assertEqual((reconfigured_pid, stopped_pid), (9, 9))
                self.assertEqual(
                    device.sent,
                    [
                        ("collect flags 00000000 00000000", 0),
                        ("collect flags 00000001 00000000", pid),
                        ("collect off", pid),
                    ],
                )

    async def test_collect_reconfiguration_goes_through_the_shell(self):
        device = CommandLifecycleDevice([[[0, 9, 0, 8]], [[0, 9, 0, 8]]])

        first_pid = await device.collect([], [])
        second_pid = await device.collect([DataType.ECG], [])

        self.assertEqual(first_pid, 9)
        self.assertEqual(second_pid, 9)
        self.assertEqual(
            device.sent,
            [
                ("collect flags 00000000 00000000 00000000", 0),
                ("collect flags 00000001 00000000 00000000", 0),
            ],
        )

    async def test_collect_state_is_isolated_between_device_instances(self):
        first = CommandLifecycleDevice([[[0, 9, 0, 8]], [[0, 9, 0, 8]]])
        second = CommandLifecycleDevice([[[0, 9, 0, 8]], [[0, 9, 0, 8]]])

        first_pid, second_pid = await asyncio.gather(
            first.collect([], []),
            second.collect([], []),
        )
        await first.stop_collect()
        second_reconfigured_pid = await second.collect([DataType.ECG], [])

        self.assertEqual(first_pid, 9)
        self.assertEqual(second_pid, 9)
        self.assertEqual(second_reconfigured_pid, 9)
        self.assertEqual(first._active_process_pids, {first._PROCESS_COLLECT: 9})
        self.assertEqual(second._active_process_pids, {second._PROCESS_COLLECT: 9})
        self.assertEqual(first.sent[-1], ("collect off", 0))
        self.assertEqual(
            second.sent[-1],
            ("collect flags 00000001 00000000 00000000", 0),
        )

        first._reset_runtime_state()

        self.assertEqual(first._active_process_pids, {})
        self.assertEqual(second._active_process_pids, {second._PROCESS_COLLECT: 9})

    async def test_stop_collect_without_remembered_pid_resolves_persistent_service(self):
        device = CommandLifecycleDevice([[[0, 9, 0, 8]]])

        result = await device.stop_collect()

        self.assertEqual(result, 9)
        self.assertEqual(device.sent, [("collect off", 0)])

    async def test_disconnect_stops_live_streaming_before_closing_the_link(self):
        # The device answers collect off after the live data it sent before; closing first loses that data.
        for live, expected in (
            ([DataType.ECG], ["collect flags 00000001 00000001 00000000", "collect off", "link closed"]),
            ([], ["collect flags 00000000 00000001 00000000", "link closed"]),
        ):
            with self.subTest(live=bool(live)):
                events: list[str] = []
                device = LinkOrderDevice([[[0, 9, 0, 8]], [[0, 9, 0, 8]]], events)

                await device.collect(live, [DataType.ECG])
                await device.disconnect()

                self.assertEqual(events, expected)

    async def test_disconnect_waits_for_first_collect_before_stopping_live(self):
        started = asyncio.Event()
        accept = asyncio.Event()

        class PendingCollect(LinkOrderDevice):
            async def send(self, payload, process_id=0):
                if payload.startswith("collect flags"):
                    started.set()
                    await accept.wait()
                await super().send(payload, process_id)

        events: list[str] = []
        device = PendingCollect([[[0, 9, 0, 8]], [[0, 9, 0, 8]]], events)
        collecting = asyncio.create_task(device.collect([DataType.ECG], []))
        await started.wait()
        closing = asyncio.create_task(device.disconnect())
        asyncio.get_running_loop().call_soon(accept.set)
        await asyncio.gather(collecting, closing)
        self.assertEqual(events, ["collect flags 00000001 00000000 00000000", "collect off", "link closed"])

    async def test_collect_reconfiguration_waits_for_auto_sync_lifecycle(self):
        device = CommandLifecycleDevice(
            [
                [[0, 9, 0, 8], [0, 4, 0, 7]],
                [[0, 5, 0, 7]],
            ]
        )
        device.firmware_revision = "3.7.110"

        await device.collect([], [])
        result = await device.collect([DataType.ECG], [])

        self.assertEqual(result, 9)
        self.assertEqual(
            device.sent,
            [
                ("collect flags 00000000 00000000", 0),
                ("collect flags 00000001 00000000", 9),
            ],
        )

    async def test_high_level_sync_methods_return_pid(self):
        device = CommandLifecycleDevice([[[0, 3, 0, 7]], [[0, 3, 0, 7], [2, 3, 0, 7]], [[0, 5, 0, 7]]])

        start_result = await device.start_synchronization()
        stop_result = await device.stop_synchronization()
        clear_result = await device.clear_synchronization()

        self.assertEqual(start_result, 3)
        self.assertEqual(stop_result, 3)
        self.assertEqual(clear_result, 5)
        self.assertEqual(
            device.sent,
            [("sync fast", 0), ("sync stop", 0), ("sync clear", 0)],
        )

    async def test_sync_start_falls_back_before_fast_mode_was_available(self):
        device = CommandLifecycleDevice([[[0, 3, 0, 7]]])
        device.firmware_revision = "3.7.82"

        result = await device.start_synchronization()

        self.assertEqual(result, 3)
        self.assertEqual(device.sent, [("sync start", 0)])

    async def test_sync_start_uses_fast_mode_from_firmware_3_7_83(self):
        device = CommandLifecycleDevice([[[0, 3, 0, 7]]])
        device.firmware_revision = "3.7.83"

        result = await device.start_synchronization()

        self.assertEqual(result, 3)
        self.assertEqual(device.sent, [("sync fast", 0)])

    async def test_stop_sync_returns_none_when_the_shell_finds_no_sync(self):
        device = CommandLifecycleDevice([[[0, 3, 0, 7]], [[0, 0, 0, 7]]])

        await device.start_synchronization()
        result = await device.stop_synchronization()

        self.assertIsNone(result)
        self.assertEqual(device.sent, [("sync fast", 0), ("sync stop", 0)])

    async def test_stop_sync_without_active_pid_does_not_spawn_shell_process(self):
        device = CommandLifecycleDevice([])

        result = await device.stop_synchronization()

        self.assertIsNone(result)
        self.assertEqual(device.sent, [])

    async def test_collect_auto_sync_firmware_waits_for_both_lifecycle_results(self):
        device = CommandLifecycleDevice(
            [
                [[0, 9, 0, 8], [0, 4, 0, 7]],
                [[2, 4, 0, 7]],
            ]
        )
        device.firmware_revision = "3.7.110"

        collect_pid = await device.collect([], [])
        stop_pid = await device.stop_synchronization()

        self.assertEqual(collect_pid, 9)
        self.assertEqual(stop_pid, 4)
        self.assertEqual(
            device.sent,
            [("collect flags 00000000 00000000", 0), ("sync stop", 4)],
        )

    async def test_collect_auto_sync_holds_next_command_until_sync_pid_arrives(self):
        device = DelayedAutoSyncDevice()
        collect_task = asyncio.create_task(device.collect([], []))
        await device.collect_response_received.wait()

        ping_attempted = asyncio.Event()

        async def send_ping():
            ping_attempted.set()
            return await device._send_process_command("ping")

        ping_task = asyncio.create_task(send_ping())
        await ping_attempted.wait()
        self.assertEqual(device.sent, [("collect flags 00000000 00000000", 0)])

        device.release_sync_response.set()
        self.assertEqual(await collect_task, 9)
        self.assertEqual(await ping_task, 6)
        self.assertEqual(
            device.sent,
            [("collect flags 00000000 00000000", 0), ("ping", 0)],
        )

    async def test_v3_stop_sync_routes_to_active_runtime_pid(self):
        device = CommandLifecycleDevice([[[0, 3, 0, 7]], [[2, 3, 0, 7]]])
        device.firmware_revision = "3.7.111"

        await device.start_synchronization()
        result = await device.stop_synchronization()

        self.assertEqual(result, 3)
        self.assertEqual(device.sent, [("sync fast", 0), ("sync stop", 3)])

    async def test_stop_sync_waits_for_the_sync_to_exit_before_clear(self):
        # Aidlab 1 from 3.7.115 accepts the stop before the sync exits and rejects a clear until it does.
        for firmware in ("3.7.115", "4.1.0"):
            with self.subTest(firmware=firmware):
                device = CommandLifecycleDevice([[[0, 3, 0, 7]], [[0, 3, 0, 7]], [[0, 5, 0, 7]]])
                device.firmware_revision = firmware
                await device.start_synchronization()

                stopping = asyncio.create_task(device.stop_synchronization())
                clearing = asyncio.create_task(device.clear_synchronization())
                await asyncio.sleep(0)
                await asyncio.sleep(0)

                self.assertFalse(stopping.done())
                self.assertEqual(device.sent, [("sync fast", 0), ("sync stop", 0)])

                device._notify_process_command_waiters(0, bytes((2, 3, 0, 7)))

                self.assertEqual(await stopping, 3)
                self.assertEqual(await clearing, 5)
                self.assertEqual(device.sent, [("sync fast", 0), ("sync stop", 0), ("sync clear", 0)])

    async def test_stop_sync_ends_at_once_when_the_exit_arrives_with_its_acceptance(self):
        # `exited` can follow `accepted` in the same notification, before the stop resumes from its await.
        for firmware in ("3.7.115", "4.1.0"):
            with self.subTest(firmware=firmware):
                device = CommandLifecycleDevice([[[0, 3, 0, 7]], [[0, 3, 0, 7], [2, 3, 0, 7]]])
                device.firmware_revision = firmware
                await device.start_synchronization()

                self.assertEqual(await device.stop_synchronization(), 3)

    async def test_stop_sync_times_out_without_the_sync_exit(self):
        for firmware in ("3.7.113", "3.7.115", "4.1.0"):
            with self.subTest(firmware=firmware):
                responses = [] if firmware == "3.7.113" else [[0, 3, 0, 7]]
                device = CommandLifecycleDevice([[[0, 3, 0, 7]], responses, [[0, 5, 0, 7]]])
                device.firmware_revision = firmware
                await device.start_synchronization()
                device._SYNC_EXIT_TIMEOUT = 0.1

                with self.assertRaises(TimeoutError):
                    await device.stop_synchronization()

                self.assertIsNone(device._pending_process_command)
                self.assertFalse(device._lifecycle_waiters)
                self.assertEqual(await device.clear_synchronization(), 5)

    async def test_stop_sync_accepts_exit_after_ten_seconds(self):
        # Both shell stop and old firmware's service-PID stop can drain slowly.
        devices = []
        for firmware in ("3.7.113", "3.7.115", "4.1.0"):
            responses = [] if firmware == "3.7.113" else [[0, 3, 0, 7]]
            device = CommandLifecycleDevice([[[0, 3, 0, 7]], responses])
            device.firmware_revision = firmware
            await device.start_synchronization()
            devices.append(device)

        stopping = [asyncio.create_task(device.stop_synchronization()) for device in devices]
        await asyncio.sleep(10)
        self.assertTrue(all(not task.done() for task in stopping))
        for device in devices:
            device._notify_process_command_waiters(0, bytes((2, 3, 0, 7)))
        self.assertEqual(await asyncio.gather(*stopping), [3, 3, 3])
        self.assertTrue(all(not device._lifecycle_waiters for device in devices))

    async def test_exit_budget_starts_in_acceptance_handler(self):
        device = CommandLifecycleDevice([[[0, 3, 0, 7]], [[0, 3, 0, 7]]])
        await device.start_synchronization()
        loop = asyncio.get_running_loop()
        original_send = device._send_payload

        async def delayed_delivery(*args, **kwargs):
            # The transport hasn't returned yet, but acceptance was already over 90 seconds ago.
            with patch.object(loop, "time", return_value=loop.time() - device._SYNC_EXIT_TIMEOUT - 1):
                await original_send(*args, **kwargs)
            device._notify_process_command_waiters(0, bytes((2, 3, 0, 7)))

        with patch.object(device, "_send_payload", delayed_delivery), self.assertRaises(AidlabTimeoutError) as raised:
            await device.stop_synchronization()
        self.assertEqual(TimeoutStage.PROCESS_EXIT, raised.exception.stage)
        self.assertFalse(device._lifecycle_waiters)

    async def test_acceptance_wait_does_not_consume_exit_budget(self):
        device = CommandLifecycleDevice([[[0, 3, 0, 7]], []])
        await device.start_synchronization()
        device._SYNC_EXIT_TIMEOUT = 0.1
        loop = asyncio.get_running_loop()
        loop.call_later(0.08, device._notify_process_command_waiters, 0, bytes((0, 3, 0, 7)))
        loop.call_later(0.16, device._notify_process_command_waiters, 0, bytes((2, 3, 0, 7)))
        self.assertEqual(
            await device._send_process_command("sync stop", started_process_id=7, timeout=0.1, wait_for_exit=True), 3
        )

    async def test_disconnect_fails_a_stop_waiting_for_the_sync_exit(self):
        device = CommandLifecycleDevice([[[0, 3, 0, 7]], [[0, 3, 0, 7]]])
        device.firmware_revision = "3.7.115"
        await device.start_synchronization()

        stopping = asyncio.create_task(device.stop_synchronization())
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        device._reset_runtime_state()

        with self.assertRaisesRegex(AidlabError, "Device disconnected before the process exited"):
            await stopping

    async def test_stop_sync_rejected_on_exit_reports_the_reason(self):
        device = CommandLifecycleDevice([[[0, 3, 0, 7]], [[0, 3, 0, 7], [3, 3, 0, 7]]])
        device.firmware_revision = "3.7.115"
        await device.start_synchronization()

        with self.assertRaisesRegex(CommandRejectedError, "^sync: no such process$"):
            await device.stop_synchronization()

    async def test_kill_failure_rejects_a_stop_through_the_sync_pid(self):
        device = CommandLifecycleDevice([[[0, 3, 0, 7]], [[3, 3, 0, 7]]])
        device.firmware_revision = "3.7.113"

        await device.start_synchronization()
        with self.assertRaisesRegex(CommandRejectedError, "^sync: no such process$") as raised:
            await device.stop_synchronization()

        self.assertEqual(raised.exception.reason, RejectionReason.NO_SUCH_PROCESS)
        self.assertEqual(device.sent, [("sync fast", 0), ("sync stop", 3)])

    async def test_kill_lifecycle_does_not_complete_pending_shell_command(self):
        device = CommandLifecycleDevice([[[2, 3, 0, 7], [0, 4, 0, 2]]])

        result = await device._send_process_command_result("ping")

        assert result is not None
        self.assertEqual(result.pid, 4)
        self.assertEqual(result.process_id, 2)

    async def test_exited_notifies_delegate_with_exit_status_and_removes_active_pid(self):
        device = CommandLifecycleDevice([])
        delegate = ProcessLifecycleDelegate()
        device.set_delegate(delegate)
        device._notify_process_command_waiters(0, bytes((0, 3, 0, 7)))

        device._notify_process_command_waiters(0, bytes((2, 3, 0, 7, 143)))
        # Aidlab 1 and released firmware send no exit status.
        device._notify_process_command_waiters(0, bytes((2, 4, 0, 2)))

        self.assertEqual(delegate.exits, [(3, 143), (4, None)])
        self.assertNotIn(device._PROCESS_SYNC, device._active_process_pids)

    async def test_collect_pid_is_cleared_by_its_exit(self):
        device = CommandLifecycleDevice([[[0, 9, 0, 8]], [[0, 10, 0, 8]]])

        await device.collect([], [])
        device._notify_process_command_waiters(0, bytes((2, 9, 0, 8)))
        result = await device.stop_collect()

        self.assertEqual(result, 10)
        self.assertEqual(
            device.sent,
            [("collect flags 00000000 00000000 00000000", 0), ("collect off", 0)],
        )

    async def test_exited_remains_compatible_with_delegate_without_exit_callback(self):
        device = CommandLifecycleDevice([])
        device.set_delegate(Mock(spec=[]))
        device._notify_process_command_waiters(0, bytes((0, 3, 0, 7)))

        device._notify_process_command_waiters(0, bytes((2, 3, 0, 7)))

        self.assertNotIn(device._PROCESS_SYNC, device._active_process_pids)

    async def test_kill_failure_does_not_notify_exit_delegate(self):
        device = CommandLifecycleDevice([])
        delegate = ProcessLifecycleDelegate()
        device.set_delegate(delegate)

        device._notify_process_command_waiters(0, bytes((3, 3, 0, 7)))

        self.assertEqual(delegate.exits, [])

    async def test_legacy_stop_collect_closes_subscriptions_without_shell_command(self):
        device = CommandLifecycleDevice([])
        device.firmware_revision = "2.3.24"
        started = asyncio.Event()
        cancelled = asyncio.Event()

        async def subscription():
            try:
                started.set()
                await asyncio.Event().wait()
            finally:
                cancelled.set()

        device._legacy_notify_tasks["ecg"] = asyncio.create_task(subscription())
        await started.wait()

        result = await device.stop_collect()

        self.assertIsNone(result)
        self.assertTrue(cancelled.is_set())
        self.assertEqual(device._legacy_notify_tasks, {})
        self.assertEqual(device.sent, [])

    async def test_legacy_collect_configures_storage_before_starting_notifications(self):
        device = LegacyCollectionDevice()

        result = await device.collect([DataType.ECG], [DataType.ECG, DataType.RESPIRATION])

        self.assertIsNone(result)
        self.assertEqual(device.collected_live_flags, 1 << DataType.ECG)
        self.assertEqual(
            [command for command, pid in device.sent],
            [
                "sync enable ecg",
                "sync enable respir",
                "sync disable temper",
                "sync disable heartR",
                "sync disable orient",
                "sync disable accel",
                "sync disable activi",
                "sync disable steps",
            ],
        )
        self.assertTrue(all(pid == 0 for _, pid in device.sent))
        self.assertTrue(all(len(command.encode("utf-8")) <= 20 for command, _ in device.sent))

    async def test_legacy_collect_rejects_unsupported_storage_signal(self):
        device = LegacyCollectionDevice()

        with self.assertRaisesRegex(ValueError, "cannot store: SOUND_VOLUME"):
            await device.collect([DataType.ECG], [DataType.SOUND_VOLUME])

        self.assertEqual(device.sent, [])


class DeviceChunkingTest(unittest.IsolatedAsyncioTestCase):
    async def test_chunk_size_follows_protocol_contract(self):
        payload = bytes(range(45))

        legacy_transport = RecordingTransport()
        legacy_transport.mtu_size = 244
        legacy_device = Device("legacy-device", transport=legacy_transport)
        legacy_device.firmware_revision = "3.7.110"
        await legacy_device._send_chunked_payload(payload)

        v4_transport = RecordingTransport()
        v4_transport.mtu_size = 244
        v4_device = Device("v4-device", transport=v4_transport)
        v4_device.firmware_revision = "4.0.0"
        await v4_device._send_chunked_payload(payload)

        self.assertEqual([len(write[1]) for write in legacy_transport.writes], [20, 20, 5])
        self.assertEqual([len(write[1]) for write in v4_transport.writes], [45])
        self.assertTrue(all(write[2] is True for write in legacy_transport.writes))
        self.assertTrue(all(write[2] is False for write in v4_transport.writes))

    async def test_mtu_chunking_preserves_one_and_two_byte_tails(self):
        for payload_size, expected_chunk_sizes in (
            (21, [20, 1]),
            (22, [20, 2]),
            (41, [20, 20, 1]),
            (42, [20, 20, 2]),
        ):
            with self.subTest(payload_size=payload_size):
                transport = RecordingTransport()
                device = Device("test-device", transport=transport)
                device.firmware_revision = "4.0.0"
                payload_bytes = bytearray(index % 251 for index in range(payload_size))
                payload_bytes[16] &= ~0x04
                payload = bytes(payload_bytes)

                await device._send_chunked_payload(payload)

                chunks = [write[1] for write in transport.writes]
                self.assertEqual([len(chunk) for chunk in chunks], expected_chunk_sizes)
                self.assertEqual(b"".join(chunks), payload)
                self.assertTrue(all(write[0] == device._COMMAND_CHARACTERISTIC for write in transport.writes))
                self.assertTrue(all(write[2] is False for write in transport.writes))

    async def test_v4_chunking_respects_att_attribute_value_limit(self):
        transport = RecordingTransport()
        transport.mtu_size = 520
        device = Device("test-device", transport=transport)
        device.firmware_revision = "4.0.0"
        payload = bytes(index % 251 for index in range(1025))

        await device._send_chunked_payload(payload)

        chunks = [write[1] for write in transport.writes]
        self.assertEqual([len(chunk) for chunk in chunks], [512, 512, 1])
        self.assertEqual(b"".join(chunks), payload)

    async def test_legacy_frame_content_does_not_enable_v4_confirmation(self):
        transport = RecordingTransport()
        device = Device("test-device", transport=transport)
        device.firmware_revision = "3.7.108"
        payload = bytes((3, 10, 0, 39, 0, 0, 0)) + b"collect flags 00000001 00000000\0"

        self.assertNotEqual(payload[15] & 0x04, 0)
        await device._send_chunked_payload(payload, await_remote_confirmation=False)

        self.assertEqual(b"".join(write[1] for write in transport.writes), payload)

    async def test_v4_api_send_waits_for_core_ready_signal(self):
        transport = RecordingTransport()
        device = Device("test-device", transport=transport)
        device.firmware_revision = "4.0.0"
        transport.on_write = lambda: device._ble_ready_callback(None)

        await device._send_chunked_payload(b"v4 payload", await_remote_confirmation=True)

        self.assertEqual([write[1] for write in transport.writes], [b"v4 payload"])

    async def test_v4_control_write_is_not_blocked_by_data_frame_waiting_for_ack(self):
        transport = EventRecordingTransport()
        device = Device("test-device", transport=transport)
        device.firmware_revision = "4.0.0"

        data_send = asyncio.create_task(device._send_chunked_payload(b"data frame", await_remote_confirmation=True))
        await asyncio.wait_for(transport.write_event.wait(), timeout=1.0)

        transport.write_event.clear()
        control_send = asyncio.create_task(device._send_chunked_payload(b"control", await_remote_confirmation=False))
        await asyncio.wait_for(transport.write_event.wait(), timeout=1.0)

        self.assertEqual([write[1] for write in transport.writes], [b"data frame", b"control"])

        device._ble_ready_callback(None)
        await asyncio.wait_for(asyncio.gather(data_send, control_send), timeout=1.0)

    async def test_disconnect_drains_pending_control_write_before_closing_transport(self):
        transport = BlockingWriteTransport()
        device = Device("test-device", transport=transport)
        device.firmware_revision = "4.0.0"
        device._is_connected = True
        device.set_delegate(DeviceDelegate())

        payload = (c_uint8 * 1)(0x06)
        device._ble_send_callback(None, payload, 1)
        await asyncio.wait_for(transport.write_started.wait(), timeout=1.0)

        disconnect_task = asyncio.create_task(device.disconnect())
        await asyncio.sleep(0)
        self.assertFalse(transport.disconnected)

        transport.release_write.set()
        await asyncio.wait_for(disconnect_task, timeout=1.0)

        self.assertTrue(transport.disconnected)
        self.assertEqual(transport.writes_after_disconnect, 0)


class BleakTransportWriteModeTest(unittest.IsolatedAsyncioTestCase):
    async def test_rejects_wnr_when_characteristic_does_not_support_it(self):
        client = FakeBleakClient(["notify", "write"])
        transport = BleakTransport("test-device")
        with (
            patch.object(transport, "_client", client),
            self.assertRaisesRegex(RuntimeError, "does not support writes without response"),
        ):
            await transport.write_char("command", b"ping", response=False)

        self.assertEqual(client.writes, [])

    async def test_uses_wnr_when_characteristic_supports_it(self):
        client = FakeBleakClient(["notify", "write", "write-without-response"])
        transport = BleakTransport("test-device")
        with patch.object(transport, "_client", client):
            await transport.write_char("command", b"ping", response=False)

        self.assertFalse(client.writes[0][2])


if __name__ == "__main__":
    unittest.main()
