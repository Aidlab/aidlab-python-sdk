import asyncio
import os
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from bleak.backends.device import BLEDevice
from test_device_core import (
    LEGACY_ACTIVITY,
    SESSION,
    FakeTransport,
    lifecycle,
    v4_frame,
)

from aidlab import (
    Acquisition,
    ActivityEvent,
    ActivityType,
    Aidlab,
    AidlabError,
    AidlabMeasurement,
    AlreadyConnectedError,
    CollectionMode,
    DisconnectReason,
    EventType,
    HeartRate,
    InvalidArgumentError,
    InvalidDataError,
    OxygenSaturation,
    Period,
    ProcessOutput,
    Pulsoximeter,
    PulsoximeterMeasurement,
    TimeOrigin,
    TransportError,
    scan,
)
from aidlab._device import _version
from aidlab._streams import _profile


class StreamsTest(unittest.IsolatedAsyncioTestCase):
    async def test_scan_identifies_sensors_in_one_pass(self) -> None:
        def advertisement(address: str, name: str | None, *services: str, device_name: str | None = None):
            return BLEDevice(address, device_name, None), SimpleNamespace(
                local_name=name, service_uuids=services, rssi=-ord(address)
            )

        heart_rate = "0000180d-0000-1000-8000-00805f9b34fb"
        nearby = {
            "a": advertisement("a", "", Aidlab._SERVICE.upper()),
            "b": advertisement("b", "Aidmed One", heart_rate),
            "c": advertisement("c", "Pulsoximeter"),
            "d": advertisement("d", "Other monitor", heart_rate),
            "e": advertisement("e", "BerryMed"),
            "f": advertisement("f", "AIDLAB 2", heart_rate, device_name="Aidlab"),
            "g": advertisement("g", None, heart_rate, device_name="aidlab"),
        }
        with patch("aidlab._streams.BleakScanner.discover", return_value=nearby) as discover:
            sensors = await scan(timeout=2)
        discover.assert_awaited_once_with(timeout=2, return_adv=True)
        self.assertEqual(
            {key: type(value) for key, value in sensors.items()},
            {"a": Aidlab, "b": Aidlab, "c": Pulsoximeter, "e": Pulsoximeter, "f": Aidlab, "g": Aidlab},
        )
        self.assertEqual(
            {key: value.name for key, value in sensors.items()},
            {"a": None, "b": "Aidmed One", "c": "Pulsoximeter", "e": "BerryMed", "f": "AIDLAB 2", "g": "aidlab"},
        )
        self.assertIsNone(Aidlab("a").name)
        self.assertIsNone(Pulsoximeter("c").name)
        self.assertIsNone(Aidlab("a").rssi)
        for address, sensor in sensors.items():
            self.assertEqual(address, sensor.device_id)
            self.assertEqual(-ord(address), sensor.rssi)

    def test_capabilities_match_the_table_shared_by_all_sdks(self) -> None:
        # Replays the shared cross-platform capability table when present in a parent checkout.
        override = os.environ.get("AIDLAB_CAPABILITIES")
        table = Path(override) if override else Path(__file__).resolve().parents[3] / "tests/fixtures/capabilities.txt"
        if not override and not table.exists():
            self.skipTest("Set AIDLAB_CAPABILITIES to replay the cross-platform capability table.")

        def names(members: frozenset[AidlabMeasurement] | frozenset[EventType]) -> str:
            return ",".join(sorted(member.name.lower() for member in members)) or "-"

        rows = [line.split() for line in table.read_text().splitlines() if line and not line.startswith("#")]
        self.assertTrue(rows)
        for firmware, live, store, events in rows:
            with self.subTest(firmware=firmware):
                found = _profile(_version(firmware))
                self.assertEqual((live, store, events), (names(found.live), names(found.store), names(found.events)))

    async def test_same_address_cannot_connect_twice_with_different_casing(self) -> None:
        first = Aidlab("AA:BB:CC:DD:EE:FF", transport=FakeTransport())
        second = Aidlab("aa:bb:cc:dd:ee:ff", transport=FakeTransport())
        async with first.connect():
            with self.assertRaises(AlreadyConnectedError):
                async with second.connect():
                    self.fail("Opened a second connection to the same device")
        async with second.connect():
            self.assertEqual(second.device_id, "aa:bb:cc:dd:ee:ff")

    async def test_a_failed_connection_releases_its_waiters(self) -> None:
        class Unreachable(FakeTransport):
            async def connect(self) -> None:
                await asyncio.sleep(0)
                raise OSError("unreachable")

        aidlab = Aidlab("unreachable", transport=Unreachable())

        async def connect() -> None:
            async with aidlab.connect():
                self.fail("connection should have failed")

        attempt = asyncio.create_task(connect())
        await asyncio.sleep(0)
        self.assertEqual(DisconnectReason.UNKNOWN_ERROR, await asyncio.wait_for(aidlab.wait_closed(), 1))
        with self.assertRaisesRegex(TransportError, "unreachable"):
            await attempt

    async def test_native_session_and_pulsoximeter(self) -> None:
        transport = FakeTransport("4.0.18")
        aidlab = Aidlab("aidlab", transport=transport)
        async with aidlab.connect(set_time_on_connect=False):
            pulsoximeter = Pulsoximeter("finger")
            self.assertEqual("4.0.18", aidlab.firmware_revision)
            self.assertEqual("Aidlab", aidlab.hardware_revision)
            self.assertEqual("Aidlab", aidlab.serial_number)
            self.assertFalse(hasattr(pulsoximeter, "firmware_revision"))
            self.assertFalse(hasattr(pulsoximeter, "hardware_revision"))
            self.assertTrue(aidlab.supports(AidlabMeasurement.HEART_RATE))
            self.assertTrue(aidlab.supports(AidlabMeasurement.HEART_RATE, mode=CollectionMode.STORE))
            self.assertTrue(aidlab.supports(EventType.ACTIVITY))
            self.assertFalse(hasattr(aidlab.measurements, "spo2"))
            self.assertTrue(pulsoximeter.supports(PulsoximeterMeasurement.SPO2))
            self.assertFalse(pulsoximeter.supports(PulsoximeterMeasurement.SPO2, mode=CollectionMode.STORE))

            pulses: list[HeartRate] = []
            live: list[HeartRate] = []
            history: asyncio.Queue[Period[ActivityEvent]] = asyncio.Queue()
            for source in (aidlab, pulsoximeter):
                source.measurements.heart_rate.subscribe(pulses.append)
                source.measurements.heart_rate.subscribe(live.append, acquisition=Acquisition.LIVE)
            aidlab.events.activity.subscribe(history.put_nowait)
            self.assertEqual([], transport.writes)

            # Replay an existing Aidlab 2 fixture through the actual Python binding and native core.
            transport.notify(v4_frame(lifecycle(0, 514, 8)))
            transport.notify(v4_frame(SESSION, pid=514))
            transport.notify(v4_frame(lifecycle(0, 513, 7)))
            transport.notify(v4_frame(SESSION, pid=513, options=(3 << 32) | 1000))
            activity = await asyncio.wait_for(history.get(), timeout=2)
            self.assertEqual(("aidlab", 1700000000000, ActivityEvent, ActivityType.WALKING), activity.id)
            self.assertEqual(
                (1700000000000, None, Acquisition.SYNC, TimeOrigin.DEVICE),
                (activity.start_ms, activity.end_ms, activity.acquisition, activity.time_origin),
            )
            self.assertEqual(ActivityType.WALKING, activity.details.activity)
            pulsoximeter.measurements.heart_rate.subscribe(lambda hr: print(hr.device_id, hr.bpm))
            with redirect_stdout(StringIO()) as output:
                pulsoximeter._receive(bytes([0, 32, 0x40, 2, 98]), received_ms=1000)
            self.assertEqual("finger 130", output.getvalue().strip())
            self.assertEqual(
                [
                    HeartRate("aidlab", 1700000000000, Acquisition.LIVE, TimeOrigin.DEVICE, 72),
                    HeartRate("aidlab", 1700000000000, Acquisition.SYNC, TimeOrigin.DEVICE, 72),
                    HeartRate("finger", 1000, Acquisition.LIVE, TimeOrigin.HOST, 130),
                ],
                pulses,
            )
            self.assertEqual([pulses[0], pulses[2]], live)
        self.assertFalse(aidlab.supports(AidlabMeasurement.HEART_RATE))

    async def test_reconnect_keeps_subscriptions_and_sends_no_collect(self) -> None:
        transport = FakeTransport("4.0.18")
        sensor = Aidlab("aidlab", transport=transport)
        pulses: asyncio.Queue[HeartRate] = asyncio.Queue()
        sensor.measurements.heart_rate.subscribe(pulses.put_nowait, acquisition=Acquisition.LIVE)
        async with sensor.connect(set_time_on_connect=False):
            collected = asyncio.create_task(sensor.collect(live=[], store=[AidlabMeasurement.HEART_RATE]))
            while not transport.command_bytes:
                await asyncio.sleep(0.001)
            transport.notify(v4_frame(lifecycle(0, 514, 8)))
            transport.notify(b"\x06")
            await asyncio.wait_for(collected, timeout=2)
            transport.notify(v4_frame(SESSION, pid=514))
            await asyncio.wait_for(pulses.get(), timeout=2)
        self.assertFalse(sensor.supports(AidlabMeasurement.HEART_RATE))

        async with sensor.connect(set_time_on_connect=False):
            # The device keeps its recording selection. A new connection sends nothing until collect.
            self.assertEqual([], transport.writes)
            self.assertTrue(sensor.supports(AidlabMeasurement.HEART_RATE))
            transport.notify(v4_frame(lifecycle(0, 514, 8)))
            transport.notify(v4_frame(SESSION, pid=514))
            await asyncio.wait_for(pulses.get(), timeout=2)

    async def test_process_stderr_is_separate_from_stdout_and_sdk_errors(self) -> None:
        transport = FakeTransport("4.0.18")
        sensor = Aidlab("aidlab", transport=transport)
        stdout: list[ProcessOutput] = []
        stderr: list[ProcessOutput] = []
        errors: asyncio.Queue[AidlabError] = asyncio.Queue()
        sensor.processes.stdout.subscribe(stdout.append)
        sensor.processes.stderr.subscribe(stderr.append)
        sensor.errors.subscribe(errors.put_nowait)
        async with sensor.connect(set_time_on_connect=False):
            transport.notify(v4_frame(b"output", pid=42, options=7))
            warning = bytearray(v4_frame(b"warning", pid=42, options=8))
            warning[15] = 1  # V4 process stream: stderr.
            transport.notify(bytes(warning))
            transport.notify(ConnectionError("link lost"))

            error = await asyncio.wait_for(errors.get(), timeout=2)
            self.assertIsInstance(error, TransportError)
            self.assertIn("link lost", str(error))
            self.assertTrue(errors.empty())
            self.assertEqual(stdout, [ProcessOutput(42, b"output", 7)])
            self.assertEqual(stderr, [ProcessOutput(42, b"warning", 8)])

    async def test_legacy_collect_and_period_update(self) -> None:
        transport = FakeTransport("2.1.0")
        aidlab = Aidlab("legacy", transport=transport)
        async with aidlab.connect():
            self.assertFalse(aidlab.supports(AidlabMeasurement.HEART_RATE))
            self.assertTrue(aidlab.supports(EventType.ACTIVITY))
            self.assertFalse(aidlab.supports(EventType.ACTIVITY, mode=CollectionMode.STORE))
            history: asyncio.Queue[Period[ActivityEvent]] = asyncio.Queue()
            aidlab.events.activity.subscribe(history.put_nowait)
            await aidlab.collect(live=[], store=[], events=[EventType.ACTIVITY])
            await transport.notifications(LEGACY_ACTIVITY)
            transport.notify(bytes([ActivityType.WALKING]), LEGACY_ACTIVITY)
            transport.notify(bytes([ActivityType.STILL]), LEGACY_ACTIVITY)
            opened = await asyncio.wait_for(history.get(), timeout=2)
            closed = await asyncio.wait_for(history.get(), timeout=2)
            self.assertEqual((Acquisition.LIVE, TimeOrigin.HOST), (opened.acquisition, opened.time_origin))
            self.assertEqual(opened.id, closed.id)
            self.assertIsNone(opened.end_ms)
            self.assertIsNotNone(closed.end_ms)

    def test_one_failure_does_not_interrupt_other_listeners(self) -> None:
        finger = Pulsoximeter("finger")
        pulse: list[HeartRate] = []

        def chart(sample: HeartRate) -> None:
            subscription.cancel()
            raise ValueError("Chart closed")

        subscription = finger.measurements.heart_rate.subscribe(chart)
        finger.measurements.heart_rate.subscribe(pulse.append)
        with self.assertLogs("aidlab._readings", level="ERROR") as errors:
            for ms in (10, 20):
                finger._receive(bytes([0, 1, 0, 87, 97]), received_ms=ms)
        self.assertEqual(1, len(errors.records))
        self.assertEqual([10, 20], [sample.timestamp_ms for sample in pulse])

    async def test_supports_events_for_store_mode_and_validates_mode(self) -> None:
        sensor = Aidlab("aidlab", transport=FakeTransport("4.0.18"))
        async with sensor.connect():
            for event in (EventType.ACTIVITY, EventType.ECG, EventType.SLEEP):
                self.assertTrue(sensor.supports(event, mode=CollectionMode.STORE))
            for event in (
                EventType.WEAR_STATE,
                EventType.PRESSURE_WEAR_STATE,
                EventType.USER,
                EventType.EXERCISE,
            ):
                self.assertFalse(sensor.supports(event, mode=CollectionMode.STORE))
            with self.assertRaises(InvalidArgumentError):
                sensor.supports(EventType.ECG, mode="store")  # type: ignore[arg-type]

        older = Aidlab("older", transport=FakeTransport("3.7.117"))
        async with older.connect():
            self.assertTrue(older.supports(EventType.ACTIVITY, mode=CollectionMode.STORE))
            self.assertFalse(older.supports(EventType.ECG, mode=CollectionMode.STORE))
            self.assertFalse(older.supports(EventType.SLEEP, mode=CollectionMode.STORE))
            self.assertFalse(older.supports(EventType.PRESSURE_WEAR_STATE, mode=CollectionMode.STORE))

    def test_quality_flags_and_independent_cancellation(self) -> None:
        finger = Pulsoximeter("finger")
        saturation: list[OxygenSaturation] = []
        pulse: list[HeartRate] = []
        finger.measurements.heart_rate.subscribe(pulse.append)
        spo2 = finger.measurements.spo2
        first = spo2.subscribe(saturation.append)
        spo2.subscribe(saturation.append)
        first.cancel()
        first.cancel()
        for packet in ([0x20, 1, 0, 90, 97], [0, 1, 0x10, 90, 97], [0, 1, 0x40, 127, 127], [0, 1, 0x20, 99, 98]):
            finger._receive(bytes(packet), received_ms=20)
        self.assertEqual([OxygenSaturation("finger", 20, Acquisition.LIVE, TimeOrigin.HOST, 98.0)], saturation)
        self.assertIsInstance(saturation[0].percent, float)
        self.assertEqual([], pulse)

    def test_error_hierarchy_does_not_inherit_from_runtime_error(self) -> None:
        self.assertTrue(issubclass(AidlabError, Exception))
        self.assertFalse(issubclass(AidlabError, RuntimeError))
        self.assertTrue(issubclass(InvalidArgumentError, AidlabError))
        self.assertTrue(issubclass(InvalidArgumentError, ValueError))
        self.assertFalse(issubclass(InvalidArgumentError, RuntimeError))
        self.assertTrue(issubclass(TransportError, AidlabError))
        self.assertTrue(issubclass(TransportError, ConnectionError))
        self.assertFalse(issubclass(TransportError, RuntimeError))

    async def test_is_connected_and_failed_reconnect_resets_device_info(self) -> None:
        class ToggleTransport(FakeTransport):
            def __init__(self, firmware: str) -> None:
                super().__init__(firmware)
                self.fail_connect = False

            async def connect(self) -> None:
                if self.fail_connect:
                    raise OSError("unreachable")
                await super().connect()

        transport = ToggleTransport("4.0.18")
        aidlab = Aidlab("aidlab", transport=transport)
        self.assertFalse(aidlab.is_connected)
        async with aidlab.connect(set_time_on_connect=False):
            self.assertTrue(aidlab.is_connected)
            self.assertEqual("4.0.18", aidlab.firmware_revision)
            self.assertEqual("Aidlab", aidlab.hardware_revision)
            self.assertEqual("Aidlab", aidlab.serial_number)
            transport.drop()
            self.assertEqual(DisconnectReason.DEVICE_DISCONNECTED, await asyncio.wait_for(aidlab.wait_closed(), 1))
            self.assertFalse(aidlab.is_connected)
        self.assertFalse(aidlab.is_connected)

        transport.fail_connect = True
        with self.assertRaisesRegex(TransportError, "unreachable"):
            async with aidlab.connect(set_time_on_connect=False):
                self.fail("reconnection should have failed")
        self.assertFalse(aidlab.is_connected)
        self.assertIsNone(aidlab.firmware_revision)
        self.assertIsNone(aidlab.hardware_revision)
        self.assertIsNone(aidlab.serial_number)

    async def test_multi_device_drop_pulsoximeter_and_reconnect(self) -> None:
        t1 = FakeTransport("4.0.18")
        t2 = FakeTransport("4.0.18")
        aidlab1 = Aidlab("aidlab-1", transport=t1)
        aidlab2 = Aidlab("aidlab-2", transport=t2)
        pulsoximeter = Pulsoximeter("pulsoximeter-1")

        hr1: asyncio.Queue[HeartRate] = asyncio.Queue()
        hr2: asyncio.Queue[HeartRate] = asyncio.Queue()
        hr_pulse: asyncio.Queue[HeartRate] = asyncio.Queue()
        spo2: asyncio.Queue[OxygenSaturation] = asyncio.Queue()
        err1: list[AidlabError] = []
        err2: list[AidlabError] = []
        err_pulse: list[AidlabError] = []
        seen_hr1: list[HeartRate] = []
        seen_hr2: list[HeartRate] = []

        def record(queue: asyncio.Queue[HeartRate], seen: list[HeartRate]):
            def push(sample: HeartRate) -> None:
                seen.append(sample)
                queue.put_nowait(sample)

            return push

        aidlab1.measurements.heart_rate.subscribe(record(hr1, seen_hr1))
        aidlab2.measurements.heart_rate.subscribe(record(hr2, seen_hr2))
        aidlab1.errors.subscribe(err1.append)
        aidlab2.errors.subscribe(err2.append)
        pulsoximeter.measurements.heart_rate.subscribe(hr_pulse.put_nowait)
        pulsoximeter.measurements.spo2.subscribe(spo2.put_nowait)
        pulsoximeter.errors.subscribe(err_pulse.append)

        async def start_collect(sensor: Aidlab, transport: FakeTransport, store: list[AidlabMeasurement]) -> None:
            before = len(transport.writes)
            task = asyncio.create_task(sensor.collect(live=[AidlabMeasurement.HEART_RATE], store=store))
            while len(transport.writes) == before:
                await asyncio.sleep(0.001)
            transport.notify(b"\x06")
            transport.notify(v4_frame(lifecycle(0, 514, 8)))
            await asyncio.wait_for(task, 2)

        async def stop_live_cleanly(sensor: Aidlab, transport: FakeTransport) -> None:
            before = len(transport.writes)
            task = asyncio.create_task(sensor.stop_live())
            while len(transport.writes) == before:
                await asyncio.sleep(0.001)
            transport.notify(b"\x06")
            transport.notify(v4_frame(lifecycle(0, 514, 8)))
            await asyncio.wait_for(task, 2)

        async with aidlab1.connect(set_time_on_connect=False):
            async with aidlab2.connect(set_time_on_connect=False):
                await start_collect(aidlab1, t1, [AidlabMeasurement.HEART_RATE])
                await start_collect(aidlab2, t2, [AidlabMeasurement.HEART_RATE])
                t1.notify(v4_frame(SESSION, pid=514))
                t2.notify(v4_frame(SESSION, pid=514))
                t1.notify(v4_frame(lifecycle(0, 513, 7)))
                t1.notify(v4_frame(SESSION, pid=513, options=(3 << 32) | 1000))
                await asyncio.wait_for(hr1.get(), 2)
                await asyncio.wait_for(hr1.get(), 2)
                await asyncio.wait_for(hr2.get(), 2)

                t2.drop()
                self.assertEqual(DisconnectReason.DEVICE_DISCONNECTED, await asyncio.wait_for(aidlab2.wait_closed(), 1))
                self.assertFalse(aidlab2.is_connected)
                self.assertTrue(aidlab1.is_connected)

            t1.notify(v4_frame(SESSION, pid=514))
            await asyncio.wait_for(hr1.get(), 2)

            with patch("aidlab._streams.BleakClient", autospec=True) as client_factory:
                client = client_factory.return_value
                client.__aenter__.return_value = client
                async with pulsoximeter.connect():
                    target, notify = client.start_notify.await_args.args
                    notify(target, bytearray([0, 40, 0, 76, 98]))
                    t1.notify(v4_frame(SESSION, pid=514))
                    pulse_hr = await asyncio.wait_for(hr_pulse.get(), 2)
                    pulse_spo2 = await asyncio.wait_for(spo2.get(), 2)
                    await asyncio.wait_for(hr1.get(), 2)
                    self.assertEqual("pulsoximeter-1", pulse_hr.device_id)
                    self.assertEqual(76, pulse_hr.bpm)
                    self.assertEqual(TimeOrigin.HOST, pulse_hr.time_origin)
                    self.assertEqual(98.0, pulse_spo2.percent)

            async with aidlab2.connect(set_time_on_connect=False):
                self.assertTrue(aidlab2.is_connected)
                await start_collect(aidlab2, t2, [])
                t2.notify(v4_frame(SESSION, pid=514))
                await asyncio.wait_for(hr2.get(), 2)
                await stop_live_cleanly(aidlab2, t2)

            await stop_live_cleanly(aidlab1, t1)

        self.assertFalse(aidlab1.is_connected)
        self.assertFalse(aidlab2.is_connected)
        self.assertFalse(pulsoximeter.is_connected)
        self.assertEqual(
            [Acquisition.LIVE, Acquisition.SYNC, Acquisition.LIVE, Acquisition.LIVE],
            [sample.acquisition for sample in seen_hr1],
        )
        self.assertTrue(all(sample.device_id == "aidlab-1" for sample in seen_hr1))
        self.assertEqual([Acquisition.LIVE, Acquisition.LIVE], [sample.acquisition for sample in seen_hr2])
        self.assertTrue(all(sample.device_id == "aidlab-2" for sample in seen_hr2))
        self.assertEqual([], err1)
        self.assertEqual([], err2)
        self.assertEqual([], err_pulse)


class PulsoximeterConnectionTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        # Keep the whole Bleak boundary offline, including discovery.
        patcher = patch("aidlab._streams.BleakClient", autospec=True)
        self.client_factory = patcher.start()
        self.addCleanup(patcher.stop)
        self.client = self.client_factory.return_value
        self.client.__aenter__.return_value = self.client
        self.sensor = Pulsoximeter("finger")

    async def test_real_subscription_route_disconnect_and_stale_callbacks(self) -> None:
        pulse: list[HeartRate] = []
        self.sensor.measurements.heart_rate.subscribe(pulse.append)
        async with self.sensor.connect():
            service = self.client.services.get_service
            service.assert_called_once_with("49535343-fe7d-4ae5-8fa9-9fafd205e455")
            characteristic = service.return_value.get_characteristic
            characteristic.assert_called_once_with("49535343-1e4d-4bd9-ba61-23c647249616")
            target, notify = self.client.start_notify.await_args.args
            self.assertIs(target, characteristic.return_value)
            with patch("aidlab._streams.time_ns", return_value=1234000000):
                notify(target, bytearray([0, 40, 0, 75, 96]))
            drop = self.client_factory.call_args.kwargs["disconnected_callback"]
            drop(self.client)
            self.assertEqual(DisconnectReason.DEVICE_DISCONNECTED, await asyncio.wait_for(self.sensor.wait_closed(), 1))
        self.client.__aexit__.assert_awaited_once()
        async with self.sensor.connect():
            notify(target, bytearray([0, 40, 0, 80, 95]))
            drop(self.client)
            self.client_factory.call_args.kwargs["disconnected_callback"](self.client)
            await asyncio.wait_for(self.sensor.wait_closed(), 1)
        self.assertEqual([HeartRate("finger", 1234, Acquisition.LIVE, TimeOrigin.HOST, 75)], pulse)

    async def test_leaving_the_connection_reports_an_app_disconnect(self) -> None:
        async with self.sensor.connect():
            closed = asyncio.create_task(self.sensor.wait_closed())
            await asyncio.sleep(0)
        self.assertEqual(DisconnectReason.APP_DISCONNECTED, await asyncio.wait_for(closed, 1))

    async def test_truncated_packet_does_not_stop_the_next_reading(self) -> None:
        readings: list[OxygenSaturation] = []
        self.sensor.measurements.spo2.subscribe(readings.append)
        async with self.sensor.connect():
            target, notify = self.client.start_notify.await_args.args
            errors: list[AidlabError] = []
            self.sensor.errors.subscribe(errors.append)
            notify(target, bytearray([0]))
            notify(target, bytearray([0, 40, 0, 74, 98]))
            self.client_factory.call_args.kwargs["disconnected_callback"](self.client)
            await asyncio.wait_for(self.sensor.wait_closed(), 1)
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], InvalidDataError)
        self.assertEqual([98], [sample.percent for sample in readings])

    async def test_missing_service_fails_during_setup(self) -> None:
        self.client.services.get_service.return_value = None
        with self.assertRaisesRegex(ConnectionError, "characteristic missing"):
            async with self.sensor.connect():
                self.fail("connection should have failed")
        self.client.start_notify.assert_not_awaited()
        self.client.__aexit__.assert_awaited_once()

    async def test_setup_failure_preserves_error_when_teardown_fails(self) -> None:
        errors: list[AidlabError] = []
        self.sensor.errors.subscribe(errors.append)
        self.client.services.get_service.return_value = None
        self.client.__aexit__.side_effect = OSError("teardown failed")
        with self.assertRaisesRegex(TransportError, "characteristic missing"):
            async with self.sensor.connect():
                self.fail("connection should have failed")
        self.client.__aexit__.assert_awaited_once()
        self.assertEqual(1, len(errors))
        self.assertIsInstance(errors[0], TransportError)
        self.assertIn("teardown failed", str(errors[0]))

    async def test_is_connected_reflects_session_and_remote_disconnect(self) -> None:
        self.assertFalse(self.sensor.is_connected)
        async with self.sensor.connect():
            self.assertTrue(self.sensor.is_connected)
            self.client_factory.call_args.kwargs["disconnected_callback"](self.client)
            self.assertEqual(DisconnectReason.DEVICE_DISCONNECTED, await asyncio.wait_for(self.sensor.wait_closed(), 1))
            self.assertFalse(self.sensor.is_connected)
        self.assertFalse(self.sensor.is_connected)

    async def test_teardown_error_does_not_mask_body_exception(self) -> None:
        errors: list[AidlabError] = []
        self.sensor.errors.subscribe(errors.append)
        self.client.__aexit__.side_effect = OSError("teardown failed")
        with self.assertRaisesRegex(ValueError, "app boom"):
            async with self.sensor.connect():
                raise ValueError("app boom")
        self.assertFalse(self.sensor.is_connected)
        self.assertEqual(1, len(errors))
        self.assertIsInstance(errors[0], TransportError)
        self.assertIn("teardown failed", str(errors[0]))

    async def test_teardown_error_after_clean_body_raises_transport_error(self) -> None:
        self.client.__aexit__.side_effect = OSError("close failed")
        with self.assertRaisesRegex(TransportError, "close failed"):
            async with self.sensor.connect():
                pass
        self.assertFalse(self.sensor.is_connected)
