"""Publish live Aidlab measurements to Lab Streaming Layer, one outlet per signal and device."""

import argparse
import asyncio
import sys

from pylsl import IRREGULAR_RATE, StreamInfo, StreamOutlet, cf_float32, local_clock

from aidlab import Acquisition, Aidlab, AidlabMeasurement, scan


def outlet(serial: str, signal: str, unit: str, labels: tuple[str, ...]) -> StreamOutlet:
    info = StreamInfo(
        f"Aidlab {signal} {serial}", signal, len(labels), IRREGULAR_RATE, cf_float32, f"aidlab-{serial}-{signal}"
    )
    channels = info.desc().append_child("channels")
    for label in labels:
        channel = channels.append_child("channel")
        channel.append_child_value("label", label)
        channel.append_child_value("unit", unit)
    return StreamOutlet(info)


async def stream(device: Aidlab) -> None:
    requested = (
        AidlabMeasurement.ECG,
        AidlabMeasurement.RESPIRATION,
        AidlabMeasurement.HEART_RATE,
        AidlabMeasurement.RR,
        AidlabMeasurement.ACCELEROMETER,
    )
    device.errors.subscribe(lambda e: print(f"{device.device_id}: {e}", file=sys.stderr))
    async with device.connect():
        if not device.serial_number:
            raise SystemExit(f"Missing serial number for {device.device_id}.")
        live = [m for m in requested if device.supports(m)]
        if not live:
            raise SystemExit(f"No requested measurements supported by {device.device_id}.")
        subscribe(device, device.serial_number)
        await device.collect(live=live, store=[])
        await device.wait_closed()


def subscribe(device: Aidlab, serial: str) -> None:
    ecg = outlet(serial, "ECG", "volts", ("ECG",))
    respiration = outlet(serial, "Respiration", "ohms", ("Respiration",))
    pulse = outlet(serial, "HeartRate", "bpm", ("HeartRate",))
    rr = outlet(serial, "RR", "milliseconds", ("RR",))
    motion = outlet(serial, "Accelerometer", "g", ("X", "Y", "Z"))

    offset: float | None = None
    batch: list[tuple[StreamOutlet, int, list[float]]] = []

    def flush(arrival: float) -> None:
        nonlocal batch, offset
        ready, batch = batch, []
        # Align the newest sample of the first batch with its arrival on the LSL clock.
        if offset is None:
            offset = arrival - max(timestamp for _, timestamp, _ in ready) / 1000
        for target, timestamp, values in ready:
            target.push_sample(values, timestamp / 1000 + offset)

    def push(target: StreamOutlet, timestamp: int, values: list[float]) -> None:
        if not batch:
            asyncio.get_running_loop().call_soon(flush, local_clock())
        batch.append((target, timestamp, values))

    measurements = device.measurements
    measurements.ecg.subscribe(lambda r: push(ecg, r.timestamp_ms, [r.volts]), acquisition=Acquisition.LIVE)
    measurements.respiration.subscribe(
        lambda r: push(respiration, r.timestamp_ms, [r.ohms]), acquisition=Acquisition.LIVE
    )
    measurements.heart_rate.subscribe(lambda r: push(pulse, r.timestamp_ms, [r.bpm]), acquisition=Acquisition.LIVE)
    measurements.rr.subscribe(lambda r: push(rr, r.timestamp_ms, [r.milliseconds]), acquisition=Acquisition.LIVE)
    measurements.accelerometer.subscribe(
        lambda r: push(motion, r.timestamp_ms, [r.x_g, r.y_g, r.z_g]), acquisition=Acquisition.LIVE
    )


async def main(addresses: list[str]) -> None:
    available = await scan()
    devices = {key: device for key, device in available.items() if isinstance(device, Aidlab)}
    if not devices:
        raise SystemExit("No Aidlab found.")
    by_key = {key.casefold(): key for key in devices}
    selected: list[str] = []
    for address in addresses:
        key = by_key.get(address.casefold())
        if key is None:
            raise SystemExit(f"No Aidlab found at {address}.")
        selected.append(key)
    await asyncio.gather(*(stream(devices[key]) for key in dict.fromkeys(selected or devices)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("addresses", nargs="*", help="If omitted, use every Aidlab found")
    asyncio.run(main(parser.parse_args().addresses))
