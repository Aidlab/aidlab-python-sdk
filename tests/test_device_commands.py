from __future__ import annotations

import asyncio
import unittest
from contextlib import contextmanager
from math import inf
from typing import Any, Callable, Coroutine, Iterator
from unittest.mock import patch

from test_device_core import (
    BATTERY,
    CoreTestCase,
    FakeTransport,
    RecordingDelegate,
    lifecycle,
    v3_frame,
    v4_frame,
)

from aidlab import AidlabTimeoutError, CommandRejectedError, InvalidDataError, RejectionReason, TimeoutStage
from aidlab._bleak_adapter import BleakTransport
from aidlab._data_type import DataType
from aidlab._device import Device

ACK = b"\x06"
FLAG_ACK_REQUESTED = 0x04
ACCEPTED, REJECTED, EXITED, KILL_FAILURE = range(4)
SYNC, COLLECT = 7, 8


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
    formats: bytes | None = None

    def has_characteristic(self, uuid: str) -> bool:
        return uuid != Device._SESSION_FORMATS or self.formats is not None

    async def read_char(self, uuid: str) -> bytes:
        if uuid == Device._SESSION_FORMATS:
            assert self.formats is not None
            return self.formats
        return await super().read_char(uuid)


@contextmanager
def skipping_clock() -> Iterator[Callable[[float], None]]:
    """Moves the clock of the running loop forward by the seconds passed to the yielded function."""
    loop = asyncio.get_running_loop()
    real_time = loop.time
    skipped = 0.0

    def skip(seconds: float) -> None:
        nonlocal skipped
        skipped += seconds

    # The debug mode of the test loop would report every skip as a slow callback.
    with patch.object(loop, "time", lambda: real_time() + skipped), patch.object(loop, "slow_callback_duration", inf):
        yield skip


class DeviceCommandTest(CoreTestCase):
    def reply(self, transport: FakeTransport, *payloads: bytes) -> None:
        """Delivers lifecycle results from the shell."""
        frame = v4_frame if transport.firmware.startswith("4.") else v3_frame
        for payload in payloads:
            transport.notify(frame(payload))

    def confirm(self, transport: FakeTransport) -> None:
        """Acknowledges the frame in flight, which only protocol V4 does."""
        if transport.firmware.startswith("4."):
            transport.notify(ACK)

    async def wait_for_text(self, transport: FakeTransport, text: str) -> None:
        """Waits until the last frame sent is the whole command `text`."""
        await self.wait_until(lambda: transport.command_bytes.endswith(f"{text}\0".encode()))

    async def run_command(
        self, transport: FakeTransport, operation: Coroutine[Any, Any, int | None], *results: bytes
    ) -> tuple[int | None, int, str]:
        """Answers the command of `operation`. Returns its result, the PID the command went to and its text."""
        sent = len(transport.command_bytes)
        task = asyncio.create_task(operation)
        await self.wait_for_command(transport, sent)
        self.confirm(transport)
        self.reply(transport, *results)
        result = await asyncio.wait_for(task, timeout=1)
        frame = transport.command_bytes[sent:]
        text = frame[20 if transport.firmware.startswith("4.") else 7 :].rstrip(b"\0").decode()
        return result, int.from_bytes(frame[5:7], "little"), text

    async def start_sync(self, firmware: str) -> tuple[FakeTransport, Device, RecordingDelegate]:
        """A connected device that runs a sync as PID 3."""
        transport = FakeTransport(firmware)
        delegate = RecordingDelegate()
        device = await self.connect(transport, delegate)
        await self.run_command(transport, device.start_synchronization(), lifecycle(ACCEPTED, 3, SYNC))
        return transport, device, delegate

    async def test_an_unreadable_battery_level_does_not_fail_the_connection(self) -> None:
        class NoBatteryTransport(FakeTransport):
            async def read_char(self, uuid: str) -> bytes:
                if uuid == BATTERY:
                    raise ConnectionError("Battery unavailable")
                return await super().read_char(uuid)

        delegate = RecordingDelegate()
        device = await self.connect(NoBatteryTransport("4.1.0"), delegate)

        self.assertTrue(device.is_connected)
        self.assertEqual(["Battery read failed: Battery unavailable"], [error.message for error in delegate.errors])

    async def test_set_delegate_hands_off_the_callbacks_of_a_connected_device(self) -> None:
        transport = FakeTransport("4.1.0")
        first, second = RecordingDelegate(), RecordingDelegate()
        device = await self.connect(transport, first)

        device.set_delegate(second)
        self.reply(transport, lifecycle(EXITED, 3, SYNC))
        await self.wait_until(lambda: second.exits)

        self.assertEqual([], first.exits)

    async def test_a_rejection_carries_its_reason(self) -> None:
        transport = FakeTransport("4.1.0")
        device = await self.connect(transport)
        for detail, reason, message in (
            (bytes((5,)), RejectionReason.INVALID_ARGUMENT, "collect: invalid arguments"),
            # Aidlab 1 sends no reason byte.
            (b"", RejectionReason.UNKNOWN, "collect: unknown reason"),
        ):
            with self.subTest(reason=reason):
                with self.assertRaisesRegex(CommandRejectedError, f"^{message}$") as raised:
                    await self.run_command(transport, device.collect([], []), lifecycle(REJECTED, 0, COLLECT) + detail)
                self.assertEqual(reason, raised.exception.reason)

    async def test_session_formats_are_negotiated_per_connection(self) -> None:
        ecg, heart_rate = DataType.ECG, DataType.HEART_RATE
        cbor = "collect --format=cbor flags"
        # Version 2, then the live mask with ECG and the store mask with heart rate.
        for formats, start, live, store, neither in (
            (bytes((2, 1, 0, 0, 0, 0, 1, 0, 0)), "sync fast --accept=cbor", cbor, cbor, "collect flags"),
            (None, "sync fast", "collect flags", "collect flags", "collect flags"),
            (bytes((3,)), "sync fast", "collect flags", "collect flags", "collect flags"),
        ):
            with self.subTest(formats=formats):
                transport = SessionFormatsTransport("4.0.0")
                transport.formats = formats
                device = await self.connect(transport)
                accepted = lifecycle(ACCEPTED, 9, COLLECT)

                commands = [
                    await self.run_command(transport, device.start_synchronization(), lifecycle(ACCEPTED, 3, SYNC)),
                    await self.run_command(transport, device.collect([ecg], []), accepted),
                    await self.run_command(transport, device.collect([], [heart_rate]), accepted),
                    await self.run_command(transport, device.collect([heart_rate], [ecg]), accepted),
                ]

                self.assertEqual(
                    [
                        start,
                        f"{live} 00000001 00000000 00000000",
                        f"{store} 00000000 00000100 00000000",
                        f"{neither} 00000100 00000001 00000000",
                    ],
                    [text for _, _, text in commands],
                )
                await self.drop_link(device, transport)

        for damaged in (b"", bytes((2, 1)), bytes((2,)) + bytes(9)):
            with self.subTest(formats=damaged), self.assertRaises(InvalidDataError):
                transport = SessionFormatsTransport("4.0.0")
                transport.formats = damaged
                await self.connect(transport)

    async def test_collect_goes_to_the_collect_pid_up_to_firmware_3_7_113(self) -> None:
        for firmware, destination in (("3.7.113", 9), ("3.7.114", 0)):
            with self.subTest(firmware=firmware):
                transport = FakeTransport(firmware)
                device = await self.connect(transport)
                accepted = lifecycle(ACCEPTED, 9, COLLECT)
                # Only the shell answers; a command to the collect PID ends with its delivery.
                results = [accepted] if destination == 0 else []

                # The connection does not know the collect process yet, so the shell stops it.
                self.assertEqual(
                    (9, 0, "collect off"), await self.run_command(transport, device.stop_collect(), accepted)
                )
                self.assertEqual(
                    (9, destination, "collect flags 00000001 00000000"),
                    await self.run_command(transport, device.collect([DataType.ECG], []), *results),
                )
                self.assertEqual(
                    (9, destination, "collect off"),
                    await self.run_command(transport, device.stop_collect(), *results),
                )
                await device.disconnect()

    async def test_collect_up_to_firmware_3_7_110_holds_the_next_command_until_its_sync_starts(self) -> None:
        transport = FakeTransport("3.7.110")
        device = await self.connect(transport)

        collected = asyncio.create_task(device.collect([], []))
        reconfigured = asyncio.create_task(device.collect([DataType.ECG], []))
        await self.wait_for_command(transport)
        self.reply(transport, lifecycle(ACCEPTED, 9, COLLECT))
        await asyncio.sleep(0.01)
        self.assertFalse(collected.done())
        self.assertNotIn(b"collect flags 00000001", transport.command_bytes)

        self.reply(transport, lifecycle(ACCEPTED, 4, SYNC))
        self.assertEqual(9, await collected)
        await self.wait_for_text(transport, "collect flags 00000001 00000000")
        await asyncio.sleep(0.01)
        self.assertFalse(reconfigured.done())
        self.reply(transport, lifecycle(ACCEPTED, 5, SYNC))
        self.assertEqual(9, await reconfigured)

        # The stop goes to the sync that the last collect started.
        self.assertEqual(
            (5, 5, "sync stop"),
            await self.run_command(transport, device.stop_synchronization(), lifecycle(EXITED, 5, SYNC)),
        )

    async def test_sync_start_is_unpaced_from_firmware_3_7_83(self) -> None:
        for firmware, command in (("3.7.82", "sync start"), ("3.7.83", "sync fast")):
            with self.subTest(firmware=firmware):
                transport = FakeTransport(firmware)
                device = await self.connect(transport)
                started = self.run_command(transport, device.start_synchronization(), lifecycle(ACCEPTED, 3, SYNC))
                self.assertEqual((3, 0, command), await started)
                await device.disconnect()

    async def test_a_clear_waits_for_the_exit_of_the_stopped_sync(self) -> None:
        # Aidlab 1 from 3.7.115 accepts the stop before the sync exits and rejects a clear until it does.
        for firmware in ("3.7.115", "4.1.0"):
            with self.subTest(firmware=firmware):
                transport, device, _ = await self.start_sync(firmware)

                stopping = asyncio.create_task(device.stop_synchronization())
                clearing = asyncio.create_task(device.clear_synchronization())
                await self.wait_for_text(transport, "sync stop")
                self.confirm(transport)
                self.reply(transport, lifecycle(ACCEPTED, 3, SYNC))
                await asyncio.sleep(0.01)
                self.assertFalse(stopping.done())
                self.assertNotIn(b"sync clear", transport.command_bytes)

                self.reply(transport, lifecycle(EXITED, 3, SYNC))
                self.assertEqual(3, await stopping)
                await self.wait_for_text(transport, "sync clear")
                self.confirm(transport)
                self.reply(transport, lifecycle(ACCEPTED, 5, SYNC))
                self.assertEqual(5, await clearing)
                await device.disconnect()

    async def test_a_sync_stop_allows_90_seconds_for_the_exit(self) -> None:
        for firmware in ("3.7.113", "3.7.115", "4.1.0"):
            with self.subTest(firmware=firmware), skipping_clock() as skip:
                transport, device, _ = await self.start_sync(firmware)
                stopping = asyncio.create_task(device.stop_synchronization())
                await self.wait_for_text(transport, "sync stop")
                remaining = 90.0
                if firmware == "3.7.115":
                    # The wait for the acceptance does not shorten the budget.
                    skip(5)
                    self.reply(transport, lifecycle(ACCEPTED, 3, SYNC))
                elif firmware == "4.1.0":
                    # The budget starts with the acceptance, even if the frame is confirmed later.
                    self.reply(transport, lifecycle(ACCEPTED, 3, SYNC))
                    await asyncio.sleep(0.01)
                    skip(2)
                    remaining -= 2
                    self.confirm(transport)
                await asyncio.sleep(0.01)

                skip(remaining - 1)
                await asyncio.sleep(0.01)
                self.assertFalse(stopping.done())
                skip(1)
                with self.assertRaises(AidlabTimeoutError) as raised:
                    await asyncio.wait_for(stopping, timeout=1)
                self.assertEqual(TimeoutStage.PROCESS_EXIT, raised.exception.stage)

                # The next stop runs and ends with the exit.
                results = [lifecycle(EXITED, 3, SYNC)]
                if firmware != "3.7.113":
                    results.insert(0, lifecycle(ACCEPTED, 3, SYNC))
                stopped, _, _ = await self.run_command(transport, device.stop_synchronization(), *results)
                self.assertEqual(3, stopped)
                await device.disconnect()

    async def test_a_kill_failure_rejects_the_sync_stop(self) -> None:
        for firmware, results in (
            ("3.7.113", [lifecycle(KILL_FAILURE, 3, SYNC)]),
            ("3.7.115", [lifecycle(ACCEPTED, 3, SYNC), lifecycle(KILL_FAILURE, 3, SYNC)]),
        ):
            with self.subTest(firmware=firmware):
                transport, device, delegate = await self.start_sync(firmware)
                with self.assertRaisesRegex(CommandRejectedError, "^sync: no such process$") as raised:
                    await self.run_command(transport, device.stop_synchronization(), *results)
                self.assertEqual(RejectionReason.NO_SUCH_PROCESS, raised.exception.reason)
                self.assertEqual([], delegate.exits)
                await device.disconnect()

    async def test_disconnect_stops_only_live_data_and_waits_for_the_first_collect(self) -> None:
        accepted = lifecycle(ACCEPTED, 9, COLLECT)
        with self.subTest("a collect that only stores needs no stop"):
            transport = FakeTransport("4.1.0")
            device = await self.connect(transport)
            await self.run_command(transport, device.collect([], [DataType.ECG]), accepted)
            await device.disconnect()
            self.assertNotIn(b"collect off", transport.command_bytes)

        with self.subTest("the first live collect is still in flight"):
            transport = FakeTransport("4.1.0")
            device = await self.connect(transport)
            collecting = asyncio.create_task(device.collect([DataType.ECG], []))
            await self.wait_for_command(transport)
            closing = asyncio.create_task(device.disconnect())
            await asyncio.sleep(0.01)
            self.assertEqual(0, transport.disconnect_calls)

            self.confirm(transport)
            self.reply(transport, accepted)
            self.assertEqual(9, await collecting)
            await self.wait_for_text(transport, "collect off")
            self.assertEqual(0, transport.disconnect_calls)
            self.confirm(transport)
            self.reply(transport, accepted)
            await closing
            self.assertEqual(1, transport.disconnect_calls)

    async def test_a_device_frame_is_acknowledged_while_a_command_awaits_its_ack(self) -> None:
        transport = FakeTransport("4.1.0")
        device = await self.connect(transport)
        sending = asyncio.create_task(device.send(b"data", process_id=5))
        await self.wait_for_command(transport)

        transport.notify(self.acknowledged_frame())
        await self.wait_until(lambda: transport.writes[-1][1] == ACK)

        self.assertFalse(sending.done())
        self.confirm(transport)
        await asyncio.wait_for(sending, timeout=1)

    async def test_disconnect_closes_the_link_after_a_pending_acknowledgement(self) -> None:
        writing, release = asyncio.Event(), asyncio.Event()

        class SlowTransport(FakeTransport):
            async def write_char(self, uuid: str, data: bytes, response: bool = True) -> None:
                if data == ACK:
                    writing.set()
                    await release.wait()
                await super().write_char(uuid, data, response)

        transport = SlowTransport("4.1.0")
        device = await self.connect(transport)
        transport.notify(self.acknowledged_frame())
        await asyncio.wait_for(writing.wait(), timeout=1)

        closing = asyncio.create_task(device.disconnect())
        await asyncio.sleep(0.01)
        self.assertEqual(0, transport.disconnect_calls)

        release.set()
        await asyncio.wait_for(closing, timeout=1)
        self.assertEqual(ACK, transport.writes[-1][1])
        self.assertEqual(1, transport.disconnect_calls)

    @staticmethod
    def acknowledged_frame() -> bytes:
        """A device frame that asks for an ACK."""
        frame = bytearray(v4_frame(b"output", pid=42))
        frame[16] = FLAG_ACK_REQUESTED
        return bytes(frame)


class DeviceChunkingTest(unittest.IsolatedAsyncioTestCase):
    async def test_chunk_size_follows_protocol_contract(self):
        payload = bytes(range(45))

        legacy_transport = FakeTransport()
        legacy_transport.mtu_size = 244
        legacy_device = Device("legacy-device", transport=legacy_transport)
        legacy_device.firmware_revision = "3.7.110"
        await legacy_device._send_chunked_payload(payload)

        v4_transport = FakeTransport()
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
                transport = FakeTransport()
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
        transport = FakeTransport()
        transport.mtu_size = 520
        device = Device("test-device", transport=transport)
        device.firmware_revision = "4.0.0"
        payload = bytes(index % 251 for index in range(1025))

        await device._send_chunked_payload(payload)

        chunks = [write[1] for write in transport.writes]
        self.assertEqual([len(chunk) for chunk in chunks], [512, 512, 1])
        self.assertEqual(b"".join(chunks), payload)

    async def test_legacy_frame_content_does_not_enable_v4_confirmation(self):
        transport = FakeTransport()
        device = Device("test-device", transport=transport)
        device.firmware_revision = "3.7.108"
        payload = bytes((3, 10, 0, 39, 0, 0, 0)) + b"collect flags 00000001 00000000\0"

        self.assertNotEqual(payload[15] & 0x04, 0)
        await device._send_chunked_payload(payload, await_remote_confirmation=False)

        self.assertEqual(b"".join(write[1] for write in transport.writes), payload)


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
