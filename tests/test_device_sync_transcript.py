"""Synchronization of Aidlab 2 through the public API."""

from __future__ import annotations

import asyncio
import unittest

from test_device_core import SESSION, CoreTestCase, FakeTransport, lifecycle, v4_frame

from aidlab import (
    Acquisition,
    Aidlab,
    HeartRate,
    SyncStatus,
    SyncUpdate,
    TimeOrigin,
)

SYNC_PROCESS_ID = 7
SYNC_START = 0
SYNC_NEXT_PACKAGE = 3


def sync_options(status: int, value: int = 0) -> int:
    return status << 32 | value


class DeviceSyncTranscriptTest(CoreTestCase):
    def send(self, payload: bytes, pid: int = 0, options: int = 0) -> None:
        process_type = 0 if pid == 0 else SYNC_PROCESS_ID
        self.transport.notify(v4_frame(payload, pid=pid, process_type=process_type, options=options))

    async def acknowledge(self, command: bytes) -> None:
        """Waits for `command` to go out, then confirms its frame."""
        await self.wait_until(lambda: command in self.transport.command_bytes)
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


if __name__ == "__main__":
    unittest.main()
