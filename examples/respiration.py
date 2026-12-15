"""Print live respiration samples from one Aidlab."""

import argparse
import asyncio

from aidlab import Acquisition, Aidlab, AidlabMeasurement, Respiration


def show(sample: Respiration) -> None:
    print(sample.timestamp_ms, sample.ohms)


async def main(address: str) -> None:
    device = Aidlab(address)
    device.measurements.respiration.subscribe(show, acquisition=Acquisition.LIVE)
    async with device.connect():
        await device.collect(live=[AidlabMeasurement.RESPIRATION], store=[])
        await device.wait_closed()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("address")
    asyncio.run(main(parser.parse_args().address))
