"""Record ten seconds of live ECG and respiration to a CSV file."""

import argparse
import asyncio
from contextlib import suppress
from pathlib import Path

import pandas as pd

from aidlab import Acquisition, Aidlab, AidlabMeasurement


async def main(address: str, output: Path) -> None:
    if output.exists():
        raise SystemExit(f"{output} already exists. Choose a new file with --output.")
    device = Aidlab(address)
    ecg: list[tuple[int, float]] = []
    respiration: list[tuple[int, float]] = []
    device.measurements.ecg.subscribe(lambda r: ecg.append((r.timestamp_ms, r.volts)), acquisition=Acquisition.LIVE)
    device.measurements.respiration.subscribe(
        lambda r: respiration.append((r.timestamp_ms, r.ohms)), acquisition=Acquisition.LIVE
    )

    async with device.connect():
        await device.collect(live=[AidlabMeasurement.ECG, AidlabMeasurement.RESPIRATION], store=[])
        with suppress(asyncio.TimeoutError):
            await asyncio.wait_for(device.wait_closed(), timeout=10)

    if not ecg or not respiration:
        raise SystemExit("Missing ECG or respiration samples. Check device contact.")
    volts = pd.DataFrame(ecg, columns=pd.Index(["timestamp_ms", "ecg_volts"]))
    ohms = pd.DataFrame(respiration, columns=pd.Index(["timestamp_ms", "respiration_ohms"]))
    # Match each ECG sample with the most recent respiration sample.
    data = pd.merge_asof(volts.sort_values("timestamp_ms"), ohms.sort_values("timestamp_ms"), on="timestamp_ms")
    data.to_csv(output, index=False, mode="x")
    print(f"Saved {len(data)} samples to {output}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("address")
    parser.add_argument("--output", type=Path, default=Path("output.csv"))
    args = parser.parse_args()
    asyncio.run(main(args.address, args.output))
