"""Randomized lifecycle stress of Device over BleakTransport, against the native core and a simulated Aidlab 2.

Each cycle connects a Device and runs concurrent public calls while the simulated link drops, fails GATT operations,
holds back or refuses ACKs and reports disconnects late or from another thread, at seeded random points. After each
cycle nothing of the session may remain: no native instance, task, waiter, subscription or open link.

AIDLAB_STRESS_SEED sets the seed and AIDLAB_STRESS_CYCLES the number of cycles. The soak test, which also checks that
memory does not grow, runs only with AIDLAB_STRESS_SOAK=1, e.g.:

    AIDLAB_STRESS_SOAK=1 AIDLAB_STRESS_CYCLES=5000 python -m unittest discover -s tests -p test_device_stress.py -k soak
"""

from __future__ import annotations

import asyncio
import contextlib
import gc
import logging
import os
import random
import threading
import tracemalloc
import unittest
import weakref
from ctypes import c_void_p, cast
from functools import partial
from typing import Any, Callable
from unittest import mock

from test_device_core import BATTERY, COMMAND, FIRMWARE_REVISION, SESSION, lifecycle, v4_frame

from aidlab import AidlabError, EventType, ProtocolViolationError
from aidlab._bleak_adapter import BleakTransport
from aidlab._data_type import DataType
from aidlab._device import Device
from aidlab._device_delegate import DeviceDelegate
from aidlab._disconnect_reason import DisconnectReason

SEED = int(os.environ.get("AIDLAB_STRESS_SEED", "20261023"))
CYCLES = int(os.environ.get("AIDLAB_STRESS_CYCLES", "300"))
SOAK = os.environ.get("AIDLAB_STRESS_SOAK") == "1"

ADDRESS = "stress"
ACK = b"\x06"
NAK = b"\x15\x0c"
FLAG_ACK_REQUESTED = 0x04
COLLECT, SYNC = 8, 7
COLLECT_PID, SYNC_PID, CLEAR_PID = 514, 513, 515
LIVE = [DataType.ECG, DataType.RESPIRATION, DataType.SKIN_TEMPERATURE, DataType.MOTION, DataType.HEART_RATE]
EVENTS = [EventType.WEAR_STATE, EventType.ACTIVITY, EventType.USER]


class LinkError(Exception):
    """A failed GATT operation, as Bleak raises it."""


def _on_thread(callback: Callable[[], None]) -> None:
    """Runs `callback` on another thread, as Bleak backends call back, and waits for it to keep the run reproducible."""
    thread = threading.Thread(target=callback)
    thread.start()
    thread.join()


def _address(pointer: Any) -> int | None:
    return cast(pointer, c_void_p).value if pointer is not None else None


class NativeLedger:
    """The native core behind a proxy that records every instance and every call on an instance that is not alive."""

    def __init__(self, library: Any) -> None:
        self._library = library
        self.alive: set[int] = set()
        self.created = 0
        self.violations: list[str] = []

    def __getattr__(self, name: str) -> Any:
        return _LedgerFunction(self, name, getattr(self._library, name))

    def call(self, name: str, function: Any, args: tuple) -> Any:
        if name == "AidlabSDK_create":
            instance = function(*args)
            if address := _address(instance):
                self.created += 1
                self.alive.add(address)
            return instance
        address = _address(args[-1])
        if address not in self.alive:
            self.violations.append(f"{name} on a core that is not alive")
            # A NULL core is a no-op of the C API; a destroyed one would be a use after free.
            return function(*args) if address is None else None
        if name == "AidlabSDK_destroy":
            self.alive.remove(address)
        return function(*args)


class _LedgerFunction:
    def __init__(self, ledger: NativeLedger, name: str, function: Any) -> None:
        self._call = partial(ledger.call, name, function)
        self._function = function

    def __setattr__(self, name: str, value: Any) -> None:
        if name in {"argtypes", "restype"}:
            setattr(self._function, name, value)
        else:
            super().__setattr__(name, value)

    def __call__(self, *args: Any) -> Any:
        return self._call(args)


class _Characteristic:
    properties = ["read", "write", "write-without-response", "notify"]

    def __init__(self, uuid: str) -> None:
        self.uuid = uuid


class _Services:
    def get_characteristic(self, uuid: str) -> _Characteristic:
        return _Characteristic(uuid)


class Air:
    """The radio of the run: it creates the simulated links, injects their faults and holds the platform's disconnect
    reports that are still to come."""

    def __init__(self, rng: random.Random) -> None:
        self.rng = rng
        self.fault_rate = 0.0
        self.peripherals: list[Aidlab2] = []
        self.late_reports: list[tuple[Aidlab2, Callable[[], None]]] = []

    def client(self, _device: Any, disconnected_callback: Callable[[Any], None]) -> Aidlab2:
        """Stands for BleakClient."""
        peripheral = Aidlab2(self, disconnected_callback)
        self.peripherals.append(peripheral)
        return peripheral

    async def shuffle(self) -> None:
        for _ in range(self.rng.randrange(3)):
            await asyncio.sleep(0)
        if self.late_reports and self.rng.random() < 0.3:
            self.late_reports.pop(self.rng.randrange(len(self.late_reports)))[1]()

    async def gate(self, peripheral: Aidlab2, operation: str) -> None:
        """Runs before every GATT operation: shuffles the interleaving and injects a fault."""
        await self.shuffle()
        roll = self.rng.random()
        if roll < self.fault_rate:
            peripheral.lose_link()
        elif roll < 2 * self.fault_rate:
            raise LinkError(f"{operation} failed")
        if not peripheral.connected:
            raise LinkError(f"{operation}: not connected")

    def deliver_reports(self, peripheral: Aidlab2) -> None:
        """Delivers the pending disconnect reports of `peripheral`: a lost link is reported eventually."""
        for report in [report for owner, report in self.late_reports if owner is peripheral]:
            report()
        self.late_reports = [(owner, report) for owner, report in self.late_reports if owner is not peripheral]

    def report_disconnect(self, peripheral: Aidlab2) -> None:
        """The platform reports a disconnect at once, from another thread, or later."""
        report = partial(peripheral.disconnected_callback, peripheral)
        roll = self.rng.random()
        if roll < 0.3:
            self.late_reports.append((peripheral, report))
        elif roll < 0.5:
            _on_thread(report)
        else:
            report()


class Aidlab2:
    """A BleakClient of a simulated Aidlab 2 on firmware 4.1.0 that answers every command it receives."""

    def __init__(self, air: Air, disconnected_callback: Callable[[Any], None]) -> None:
        self._air = air
        self._rng = air.rng
        self.disconnected_callback = disconnected_callback
        self.connected = False
        self.mtu_size = self._rng.choice((20, 182, 244))
        self.services = _Services()
        self._backend = None
        self._subscriptions: dict[str, Callable[[_Characteristic, bytearray], None]] = {}
        self._frame = bytearray()
        self.withhold_acks = True
        self._withheld_acks = 0
        self._collecting = False
        self._syncing = False

    async def connect(self, timeout: float) -> None:
        await self._air.shuffle()
        if self._rng.random() < self._air.fault_rate * 4:
            if self._rng.random() < 0.5:
                # The platform may still report the abandoned attempt.
                self._air.report_disconnect(self)
            raise TimeoutError("connect timed out")
        self.connected = True

    async def disconnect(self) -> None:
        await self._air.shuffle()
        self.lose_link()

    def lose_link(self) -> None:
        if not self.connected:
            return
        self.connected = False
        self._subscriptions.clear()
        self._air.report_disconnect(self)

    async def read_gatt_char(self, uuid: str) -> bytearray:
        await self._air.gate(self, "read")
        if uuid == FIRMWARE_REVISION:
            return bytearray(b"4.1.0")
        return bytearray(b"\x00\xf1\x53\x65" if uuid.startswith("00002a2b") else b"Aidlab")

    async def write_gatt_char(self, characteristic: _Characteristic, data: bytes, response: bool) -> None:
        await self._air.gate(self, "write")
        if characteristic.uuid == COMMAND:
            self._receive(bytes(data))

    async def start_notify(self, uuid: str, callback: Callable[[_Characteristic, bytearray], None]) -> None:
        await self._air.gate(self, "start_notify")
        self._subscriptions[uuid] = callback

    async def stop_notify(self, uuid: str) -> None:
        await self._air.gate(self, "stop_notify")
        self._subscriptions.pop(uuid, None)

    def notify(self, uuid: str, data: bytes) -> None:
        callback = self._subscriptions.get(uuid)
        if callback is None:
            return
        size = self.mtu_size
        chunks = [bytearray(data[start : start + size]) for start in range(0, len(data), size)]

        def deliver() -> None:
            for chunk in chunks:
                callback(_Characteristic(uuid), chunk)

        if self._rng.random() < 0.2:
            _on_thread(deliver)
        else:
            deliver()

    def send_frame(self, payload: bytes, pid: int = 0, process_type: int = 0, options: int = 0) -> None:
        frame = bytearray(v4_frame(payload, pid=pid, process_type=process_type, options=options))
        if self._rng.random() < 0.3:
            frame[16] = FLAG_ACK_REQUESTED
        self.notify(COMMAND, bytes(frame))

    def stream(self) -> None:
        if self._collecting:
            self.send_frame(SESSION, pid=COLLECT_PID, process_type=COLLECT)
        if self._syncing:
            # NEXT_PACKAGE with the remaining size.
            self.send_frame(SESSION, pid=SYNC_PID, process_type=SYNC, options=(3 << 32) | 1000)
        self.notify(BATTERY, bytes((self._rng.randrange(101),)))

    def release_acks(self) -> None:
        while self._withheld_acks:
            self._withheld_acks -= 1
            self.notify(COMMAND, ACK)

    def _receive(self, chunk: bytes) -> None:
        if not self._frame and chunk[:2] != b"\x04\x0a":
            # The host's ACK of a device frame.
            return
        self._frame += chunk
        size = 20 + int.from_bytes(self._frame[3:5], "little")
        if len(self._frame) < size:
            return
        frame, self._frame = bytes(self._frame), bytearray()
        if len(frame) != size:
            raise AssertionError(f"frame of {size} bytes received with {len(frame) - size} more")
        roll = self._rng.random()
        if roll < 0.05:
            self.notify(COMMAND, NAK)
            return
        pid = int.from_bytes(frame[5:7], "little")
        replies = self._replies(frame[20:].rstrip(b"\0").decode()) if pid == 0 else []
        if roll < 0.25 and self.withhold_acks:
            self._withheld_acks += 1
        elif roll < 0.6:
            self.notify(COMMAND, ACK)
        else:
            replies.append(ACK)
        for reply in replies:
            if reply == ACK:
                self.notify(COMMAND, ACK)
            else:
                self.send_frame(reply)

    def _replies(self, command: str) -> list[bytes]:
        busy = bytes((6,))
        if command.startswith("collect flags"):
            if self._rng.random() < 0.1:
                return [lifecycle(1, 0, COLLECT) + busy]
            self._collecting = True
            return [lifecycle(0, COLLECT_PID, COLLECT)]
        if command == "collect off":
            self._collecting = False
            return [lifecycle(0, COLLECT_PID, COLLECT)]
        if command == "sync fast":
            if self._syncing:
                return [lifecycle(1, 0, SYNC) + busy]
            self._syncing = True
            return [lifecycle(0, SYNC_PID, SYNC)]
        if command == "sync stop":
            if not self._syncing:
                return [lifecycle(0, 0, SYNC)]
            self._syncing = False
            return [lifecycle(0, SYNC_PID, SYNC), lifecycle(2, SYNC_PID, SYNC) + b"\0"]
        if command == "sync clear":
            if self._syncing:
                return [lifecycle(1, 0, SYNC) + busy]
            return [lifecycle(0, CLEAR_PID, SYNC), lifecycle(2, CLEAR_PID, SYNC) + b"\0"]
        # A built-in, such as `set`.
        return [lifecycle(0, 2, 3), lifecycle(2, 2, 3) + b"\0"]


class Observer(DeviceDelegate):
    """Records a session; a callback outside did_connect..did_disconnect, or a lost link that is up, is a violation."""

    def __init__(self, violations: list[str]) -> None:
        self.connections = 0
        self.disconnections: list[DisconnectReason] = []
        self._violations = violations
        for name in dir(DeviceDelegate):
            if name.startswith(("did_receive_", "sync_state_", "process_did_")):
                setattr(self, name, partial(self._callback, name))

    def did_connect(self, device: Device) -> None:
        self.connections += 1

    def did_disconnect(self, device: Device, reason: DisconnectReason) -> None:
        self.disconnections.append(reason)
        link = device._transport._client  # type: ignore[union-attr]
        if reason == DisconnectReason.DEVICE_DISCONNECTED and link.connected:
            self._violations.append("did_disconnect reports a lost link that is up")

    def _callback(self, name: str, device: Device | None, *values: Any) -> None:
        # Optional streams may fail during connect, before did_connect.
        if self.disconnections or (self.connections == 0 and name != "did_receive_error"):
            self._violations.append(f"{name} outside the session")
        # The simulated device sends only valid frames.
        if name == "did_receive_error" and isinstance(values[0], ProtocolViolationError):
            self._violations.append(f"protocol error: {values[0].message}")


def _operations(rng: random.Random) -> dict[str, Callable[[Device], Any]]:
    return {
        "collect": lambda device: device.collect(
            rng.sample(LIVE, rng.randrange(len(LIVE))), rng.sample(LIVE, rng.randrange(3)), rng.sample(EVENTS, 2)
        ),
        "stop_collect": lambda device: device.stop_collect(),
        "start_synchronization": lambda device: device.start_synchronization(),
        "stop_synchronization": lambda device: device.stop_synchronization(),
        "clear_synchronization": lambda device: device.clear_synchronization(),
        "send": lambda device: device.send(rng.randbytes(rng.randrange(1, 300)), process_id=rng.randrange(1, 0x10000)),
        "send_shell": lambda device: device.send("set led_brght 10"),
        "get_time": lambda device: device.get_time(),
        "set_time": lambda device: device.set_time(1_700_000_000),
        "disconnect": lambda device: device.disconnect(),
    }


class DeviceStressTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.rng = random.Random(SEED)
        self.air = Air(self.rng)
        self.native = NativeLedger(Device(ADDRESS)._load_aidlab_sdk())
        self.devices: weakref.WeakSet[Device] = weakref.WeakSet()
        for patcher in (
            mock.patch.object(Device, "_load_aidlab_sdk", lambda _device: self.native),
            mock.patch("aidlab._bleak_adapter.BleakClient", self.air.client),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        # The SDK logs every injected link failure; the cycles check the outcome.
        logging.disable(logging.ERROR)
        self.addCleanup(logging.disable, logging.NOTSET)
        # Exercise both shared and per-connection transports.
        self.shared_transport = BleakTransport(ADDRESS)

    async def test_random_lifecycles_leave_nothing_behind(self) -> None:
        await self.run_cycles(CYCLES)

    @unittest.skipUnless(SOAK, "set AIDLAB_STRESS_SOAK=1 for the soak run")
    async def test_soak(self) -> None:
        warmup = max(CYCLES // 5, 1)
        # Include warm-up allocations in the baseline so replacing a cached object counts its release too.
        tracemalloc.start()
        try:
            await self.run_cycles(warmup)
            gc.collect()
            baseline = tracemalloc.take_snapshot()
            await self.run_cycles(CYCLES - warmup)
            gc.collect()
            growth = tracemalloc.take_snapshot().compare_to(baseline, "lineno")
        finally:
            tracemalloc.stop()
        grown = sum(stat.size_diff for stat in growth)
        print(f"\n{CYCLES} cycles, {self.native.created} native instances, memory growth {grown} B after warm-up")
        for stat in growth[:5]:
            print(stat)
        self.assertLess(grown, 64 * 1024)

    async def run_cycles(self, cycles: int) -> None:
        unhandled: list[str] = []
        # An exception that reaches the loop, e.g. of a future nobody retrieved, is printed to the app's console.
        asyncio.get_running_loop().set_exception_handler(lambda _loop, context: unhandled.append(context["message"]))
        for cycle in range(cycles):
            violations = await self.cycle()
            gc.collect()
            violations += unhandled
            unhandled.clear()
            self.assertEqual([], violations, f"seed {SEED}, cycle {cycle}")
        # The loop holds its last callback, here the wakeup by the last connect, until it runs another.
        await asyncio.sleep(0)
        gc.collect()
        self.assertEqual(0, len(self.devices), "Device objects outlive their sessions")
        self.assertEqual(set(), self.native.alive)

    async def spin(self, iterations: int) -> None:
        for _ in range(iterations):
            await asyncio.sleep(0)

    async def cycle(self) -> list[str]:
        rng = self.rng
        violations: list[str] = []
        observer = Observer(violations)
        self.air.fault_rate = rng.choice((0.0, 0.01, 0.05))
        transport = self.shared_transport if rng.random() < 0.5 else BleakTransport(ADDRESS)
        device = Device(ADDRESS, transport=transport)
        # ACKs come when the simulation releases them; an ACK timer would make the run depend on wall time.
        device._FRAME_ACK_TIMEOUT = 10.0
        self.devices.add(device)
        for name, stream in vars(device.measurements).items():
            stream.subscribe(partial(observer._callback, name, None))

        connecting = asyncio.create_task(device.connect(observer))
        if rng.random() < 0.15:
            await self.spin(rng.randrange(60))
            connecting.cancel()
            if rng.random() < 0.3:
                # The cleanup of the cancelled attempt is cancelled too, as a task group shutting down does.
                await self.spin(rng.randrange(10))
                connecting.cancel()
        with contextlib.suppress(LinkError, TimeoutError, AidlabError, RuntimeError, asyncio.CancelledError):
            await connecting

        if device.is_connected:
            await self.exercise(device, violations)
        await device.disconnect()

        while len(self.air.late_reports) > 2:
            self.air.late_reports.pop(0)[1]()
        others = asyncio.all_tasks() - {asyncio.current_task()}
        if others:
            _, pending = await asyncio.wait(others, timeout=1.0)
            violations += [f"task left running: {task.get_coro()!r}" for task in pending]
        self.check(device, observer, violations)
        return violations

    async def exercise(self, device: Device, violations: list[str]) -> None:
        rng = self.rng
        link = device._transport._client  # type: ignore[union-attr]
        operations = _operations(rng)
        names = rng.choices(list(operations), k=rng.randrange(1, 8))
        tasks = {asyncio.create_task(operations[name](device)): name for name in names}
        for _ in range(rng.randrange(60)):
            await asyncio.sleep(0)
            roll = rng.random()
            if roll < 0.03:
                rng.choice(list(tasks)).cancel()
            elif roll < 0.05:
                link.lose_link()
            elif roll < 0.3:
                link.stream()
            elif roll < 0.4:
                link.release_acks()
        link.withhold_acks = False
        link.release_acks()
        self.air.deliver_reports(link)
        done, pending = await asyncio.wait(tasks, timeout=5.0)
        violations += [f"{tasks[task]} hangs" for task in pending]
        for task in done:
            error = None if task.cancelled() else task.exception()
            # The simulated device answers every command it receives, so none times out.
            if error is not None and not isinstance(error, (AidlabError, RuntimeError, LinkError)):
                violations.append(f"{tasks[task]} raised {error!r}")

    def check(self, device: Device, observer: Observer, violations: list[str]) -> None:
        if device.is_connected or device._aidlab_sdk_ptr is not None:
            violations.append("the session outlives disconnect()")
        if ADDRESS in Device._connected_addresses:
            violations.append("the address is left connected")
        leftovers = {
            "notify tasks": device._notify_tasks,
            "legacy notify tasks": device._legacy_notify_tasks,
            "ACK sends": device._unobserved_ble_send_tasks,
            "payload waiters": device._payload_waiters,
            "lifecycle waiters": device._lifecycle_waiters,
            "active processes": device._active_process_pids,
        }
        violations += [f"{name} left: {left}" for name, left in leftovers.items() if left]
        if device._pending_process_command is not None:
            violations.append("a pending process command is left")
        if device._frame_confirmation is not None and not device._frame_confirmation.done():
            violations.append("a frame awaits its ACK")
        if observer.connections > 1 or len(observer.disconnections) != observer.connections:
            violations.append(f"{observer.connections} did_connect, {observer.disconnections} did_disconnect")
        if any(peripheral.connected for peripheral in self.air.peripherals):
            violations.append("a link is left open")
        self.air.peripherals.clear()
        for transport in (self.shared_transport, device._transport):
            for uuid, slot in transport._notify_slots.items():  # type: ignore[union-attr]
                if slot._active or slot._queues:
                    violations.append(f"notifications of {uuid} left subscribed")
        violations += self.native.violations
        self.native.violations.clear()
        if self.native.alive:
            violations.append(f"{len(self.native.alive)} native instances alive")
            self.native.alive.clear()


if __name__ == "__main__":
    unittest.main()
