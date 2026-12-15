"""Synchronization transcripts from Aidlab 1 (3.7.115) and Aidlab 2 (4.x)."""

from __future__ import annotations

import asyncio
import struct
import unittest
from typing import Callable

from test_device_core import SESSION, FakeTransport, RecordingDelegate, lifecycle, v4_frame

from aidlab import (
    Acquisition,
    Aidlab,
    CommandRejectedError,
    HeartRate,
    RejectionReason,
    SyncStatus,
    SyncUpdate,
    TimeOrigin,
)
from aidlab._device import Device
from aidlab._sync_state import SyncState

SYNC_PROCESS_ID = 7
SYNC_START = 0
SYNC_STOP = 1
SYNC_END = 2
SYNC_NEXT_PACKAGE = 3
SYNC_COUNT = 4


def sync_options(status: int, value: int = 0) -> int:
    return status << 32 | value


def v31_frame(payload: bytes, pid: int = 0, options: int = 0) -> list[bytes]:
    """One frame as Aidlab 1 from 3.7.11x sends it (V3.1): a 20-byte header notification, then the payload in 20-byte
    notifications whose padding the firmware does not clear."""
    header = struct.pack("<BHBHQ", 1, len(payload), 0, pid, options) + bytes(6)
    padded = payload + b"\xee" * (-len(payload) % 20)
    return [header, *(padded[offset : offset + 20] for offset in range(0, len(padded), 20))]


class DeviceSyncTranscriptTest(unittest.IsolatedAsyncioTestCase):
    async def wait_until(self, condition: Callable[[], object], timeout: float = 1.0) -> None:
        deadline = asyncio.get_running_loop().time() + timeout
        while not condition():
            if asyncio.get_running_loop().time() > deadline:
                self.fail("condition not met in time")
            await asyncio.sleep(0.001)

    async def start_sync(self, firmware: str, pid: int) -> None:
        self.transport = FakeTransport(firmware)
        self.delegate = RecordingDelegate()
        self.device = Device("device", transport=self.transport)
        await self.device.connect(self.delegate)
        self.addAsyncCleanup(self.device.disconnect)
        started = asyncio.create_task(self.device.start_synchronization())
        await self.acknowledge(b"sync fast")
        self.send(lifecycle(0, pid, SYNC_PROCESS_ID))
        self.send(b"sync start", pid=pid, options=sync_options(SYNC_START))
        self.assertEqual(pid, await started)

    def send(self, payload: bytes, pid: int = 0, options: int = 0) -> None:
        if self.transport.firmware == "3.7.115":
            for notification in v31_frame(payload, pid, options):
                self.transport.notify(notification)
        else:
            process_type = 0 if pid == 0 else SYNC_PROCESS_ID
            self.transport.notify(v4_frame(payload, pid=pid, process_type=process_type, options=options))

    async def acknowledge(self, command: bytes) -> None:
        """Waits for `command` to go out; Aidlab 2 then confirms its frame."""
        await self.wait_until(lambda: command in self.transport.command_bytes)
        if self.transport.firmware != "3.7.115":
            self.transport.notify(b"\x06")

    async def test_disconnect_interrupts_history_and_keeps_listeners(self) -> None:
        self.transport = FakeTransport("4.0.18")
        sensor = Aidlab("aidlab", transport=self.transport)
        history: asyncio.Queue[HeartRate] = asyncio.Queue()
        live: list[HeartRate] = []
        updates: list[SyncUpdate] = []
        sensor.measurements.heart_rate.subscribe(live.append, acquisition=Acquisition.LIVE)
        sensor.measurements.heart_rate.subscribe(history.put_nowait, acquisition=Acquisition.SYNC)
        sensor.synchronization.subscribe(updates.append)

        for pid in (513, 514):
            async with sensor.connect(set_time_on_connect=False):
                self.assertFalse(sensor.synchronization.is_running)
                started = asyncio.create_task(sensor.synchronization.start())
                await self.acknowledge(b"sync fast")
                self.send(lifecycle(0, pid, SYNC_PROCESS_ID))
                await asyncio.wait_for(started, timeout=2)
                self.assertTrue(sensor.synchronization.is_running)
                self.send(b"sync start", pid=pid, options=sync_options(SYNC_START))
                self.send(SESSION, pid=pid, options=sync_options(SYNC_NEXT_PACKAGE, 1000))
                sample = await asyncio.wait_for(history.get(), timeout=2)
                self.assertEqual(HeartRate("aidlab", 1700000000000, Acquisition.SYNC, TimeOrigin.DEVICE, 72), sample)
            self.assertFalse(sensor.synchronization.is_running)

        self.assertEqual(live, [])
        self.assertTrue(history.empty())
        self.assertEqual(
            [u.state for u in updates if u.state is not SyncStatus.PROGRESS],
            [SyncStatus.STARTED, SyncStatus.INTERRUPTED] * 2,
        )

    async def test_a_transfer_started_as_a_process_is_tracked(self) -> None:
        self.transport = FakeTransport("4.0.18")
        sensor = Aidlab("aidlab", transport=self.transport)
        updates: list[SyncUpdate] = []
        sensor.synchronization.subscribe(updates.append)

        async with sensor.connect(set_time_on_connect=False):
            sent = asyncio.create_task(sensor.processes.send("sync start"))
            await self.acknowledge(b"sync start")
            await asyncio.wait_for(sent, timeout=2)
            self.send(lifecycle(0, 513, SYNC_PROCESS_ID))
            self.send(b"sync start", pid=513, options=sync_options(SYNC_START))
            await self.wait_until(lambda: sensor.synchronization.is_running)
            # The sync process ends without a final state.
            self.send(lifecycle(2, 513, SYNC_PROCESS_ID))
            await self.wait_until(lambda: not sensor.synchronization.is_running)

        self.assertEqual([SyncStatus.STARTED, SyncStatus.INTERRUPTED], [u.state for u in updates])

    async def test_aidlab_1_stop_ends_with_the_exit_of_the_running_sync_then_clear_runs(self) -> None:
        await self.start_sync("3.7.115", 4)
        stop = asyncio.create_task(self.device.stop_synchronization())
        clear = asyncio.create_task(self.device.clear_synchronization())
        await self.acknowledge(b"sync stop")

        # The slot's sync takes the stop: create_success, its SYNC_STOP, then kill_success once it ends.
        self.send(lifecycle(0, 4, SYNC_PROCESS_ID))
        self.send(b"sync stop", pid=4, options=sync_options(SYNC_STOP))
        await self.wait_until(lambda: SyncState.STOP in self.delegate.sync_states)
        self.assertFalse(stop.done())
        self.assertNotIn(b"sync clear", self.transport.command_bytes)

        self.send(lifecycle(2, 4, SYNC_PROCESS_ID))
        self.assertEqual(4, await stop)
        await self.acknowledge(b"sync clear")

        # The freed slot runs the clear, which ends without output.
        self.send(lifecycle(0, 4, SYNC_PROCESS_ID))
        self.send(lifecycle(2, 4, SYNC_PROCESS_ID))
        self.assertEqual(4, await clear)
        self.assertEqual([SyncState.START, SyncState.STOP], self.delegate.sync_states)
        self.assertEqual([(4, None), (4, None)], self.delegate.exits)

    async def test_aidlab_1_clear_during_the_sync_gets_create_failure(self) -> None:
        await self.start_sync("3.7.115", 4)
        clear = asyncio.create_task(self.device.clear_synchronization())
        await self.acknowledge(b"sync clear")

        self.send(lifecycle(1, 0, SYNC_PROCESS_ID))
        with self.assertRaises(CommandRejectedError) as raised:
            await clear
        self.assertEqual(RejectionReason.UNKNOWN, raised.exception.reason)

    async def test_aidlab_1_sync_that_ends_before_its_stop_leaves_the_stop_to_a_new_one(self) -> None:
        await self.start_sync("3.7.115", 4)
        stop = asyncio.create_task(self.device.stop_synchronization())
        await self.acknowledge(b"sync stop")

        # The sync ran out of data while the stop was on its way; the stop then starts a sync in the freed slot, which
        # stops and exits at once.
        self.send(b"sync end", pid=4, options=sync_options(SYNC_END))
        self.send(lifecycle(2, 4, SYNC_PROCESS_ID))
        self.send(lifecycle(0, 4, SYNC_PROCESS_ID))
        self.send(b"sync stop", pid=4, options=sync_options(SYNC_STOP))
        self.send(lifecycle(2, 4, SYNC_PROCESS_ID))

        self.assertEqual(4, await stop)
        self.assertEqual([SyncState.START, SyncState.END, SyncState.STOP], self.delegate.sync_states)
        self.assertEqual([(4, None), (4, None)], self.delegate.exits)

    async def test_aidlab_2_stop_answers_after_the_sync_ended_then_clear_runs(self) -> None:
        await self.start_sync("4.1.0", 21)
        stop = asyncio.create_task(self.device.stop_synchronization())
        clear = asyncio.create_task(self.device.clear_synchronization())
        await self.acknowledge(b"sync stop")

        # SIGTERM: the sync reports SYNC_STOP and ends; the shell answers `accepted` and then sends the `exited` it
        # held back (128 + 15).
        self.send(b"sync stop", pid=21, options=sync_options(SYNC_STOP, 4096))
        self.send(lifecycle(0, 21, SYNC_PROCESS_ID))
        self.send(lifecycle(2, 21, SYNC_PROCESS_ID) + bytes((143,)))
        self.assertEqual(21, await stop)

        # The clear reports the emptied storage before it exits.
        await self.acknowledge(b"sync clear")
        self.send(lifecycle(0, 22, SYNC_PROCESS_ID))
        self.send(b"sync count", pid=22, options=sync_options(SYNC_COUNT))
        self.send(lifecycle(2, 22, SYNC_PROCESS_ID) + bytes((0,)))
        self.assertEqual(22, await clear)
        self.assertEqual([(21, 143), (22, 0)], self.delegate.exits)

    async def test_aidlab_2_clear_during_the_sync_is_rejected_as_busy(self) -> None:
        await self.start_sync("4.1.0", 21)
        clear = asyncio.create_task(self.device.clear_synchronization())
        await self.acknowledge(b"sync clear")

        self.send(lifecycle(1, 0, SYNC_PROCESS_ID) + bytes((6,)))
        with self.assertRaises(CommandRejectedError) as raised:
            await clear
        self.assertEqual(RejectionReason.BUSY, raised.exception.reason)

    async def test_aidlab_2_sync_that_ends_before_its_stop_makes_the_stop_return_none(self) -> None:
        await self.start_sync("4.1.0", 21)
        stop = asyncio.create_task(self.device.stop_synchronization())
        await self.acknowledge(b"sync stop")

        # No sync is left to stop: `accepted` with PID 0 and no `exited`.
        self.send(b"sync end", pid=21, options=sync_options(SYNC_END))
        self.send(lifecycle(2, 21, SYNC_PROCESS_ID) + bytes((0,)))
        self.send(lifecycle(0, 0, SYNC_PROCESS_ID))
        self.assertIsNone(await stop)
        self.assertEqual([SyncState.START, SyncState.END], self.delegate.sync_states)


if __name__ == "__main__":
    unittest.main()
