"""List devices, inspect an Aidlab or listen to a Pulsoximeter."""

import argparse
import asyncio

from aidlab import Acquisition, Aidlab, AidlabMeasurement, CollectionMode, EventType, Pulsoximeter, scan


async def record(device: Aidlab) -> None:
    device.processes.stderr.subscribe(lambda msg: print("stderr", msg.pid, msg.data))
    device.synchronization.subscribe(lambda update: print("History", update.state.name, update.remaining_bytes))
    device.measurements.heart_rate.subscribe(lambda hr: print(hr.acquisition.name, hr.timestamp_ms, hr.bpm))
    device.measurements.ecg.subscribe(
        lambda sample: print(sample.timestamp_ms, sample.volts), acquisition=Acquisition.LIVE
    )
    device.events.activity.subscribe(
        lambda event: print(event.acquisition.name, event.details.activity.name, event.start_ms, event.end_ms)
    )

    async with device.connect():
        requested = (AidlabMeasurement.HEART_RATE, AidlabMeasurement.ECG)
        live = [kind for kind in requested if device.supports(kind)]
        store = (
            [AidlabMeasurement.HEART_RATE]
            if device.supports(AidlabMeasurement.HEART_RATE, mode=CollectionMode.STORE)
            else []
        )
        events = [EventType.ACTIVITY] if device.supports(EventType.ACTIVITY) else []
        if not live:
            raise SystemExit("Neither heart rate nor ECG is available.")
        await device.collect(live=live, store=store, events=events)
        await device.wait_closed()


async def main(address: str | None, start_recording: bool) -> None:
    devices = await scan()
    if address is None:
        if not devices:
            print("No compatible devices found.")
        for key, device in devices.items():
            print(key, type(device).__name__)
        return

    selected = next((device for key, device in devices.items() if key.casefold() == address.casefold()), None)
    if selected is None:
        raise SystemExit(f"No compatible device found at {address}.")
    selected.errors.subscribe(lambda error: print("SDK", error))
    if isinstance(selected, Pulsoximeter):
        if start_recording:
            raise SystemExit("Pulsoximeter supports live readings only.")
        selected.measurements.heart_rate.subscribe(lambda hr: print(hr.bpm, "bpm"))
        selected.measurements.spo2.subscribe(lambda sample: print(f"{sample.percent:g}% SpO₂"))
        async with selected.connect():
            await selected.wait_closed()
    elif start_recording:
        await record(selected)
    else:
        async with selected.connect():
            print("Firmware", selected.firmware_revision, "Hardware", selected.hardware_revision)
            print("Heart rate available", selected.supports(AidlabMeasurement.HEART_RATE))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("address", nargs="?", help="BLE address or macOS peripheral UUID as shown by scan")
    parser.add_argument("--record", action="store_true", help="Replace the Aidlab recording selection")
    args = parser.parse_args()
    if args.record and args.address is None:
        parser.error("--record requires an address")
    asyncio.run(main(args.address, args.record))
