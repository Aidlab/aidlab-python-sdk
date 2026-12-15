"""Stream respiration from two Aidlabs at once."""

import argparse
import asyncio

from aidlab import Acquisition, Aidlab, AidlabMeasurement, Respiration


def show(sample: Respiration) -> None:
    print(sample.device_id, sample.timestamp_ms, sample.ohms)


async def main(first: str, second: str) -> None:
    if first.casefold() == second.casefold():
        raise SystemExit("Choose two different devices.")

    left, right = Aidlab(first), Aidlab(second)
    for device in (left, right):
        device.measurements.respiration.subscribe(show, acquisition=Acquisition.LIVE)

    async with left.connect(), right.connect():
        for device in (left, right):
            await device.collect(live=[AidlabMeasurement.RESPIRATION], store=[])
        await asyncio.gather(left.wait_closed(), right.wait_closed())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("first")
    parser.add_argument("second")
    args = parser.parse_args()
    asyncio.run(main(args.first, args.second))
