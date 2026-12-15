"""Print sleep stages as the device reports them."""

import argparse
import asyncio

from aidlab import Aidlab, AidlabMeasurement, EventType, Period, SleepEvent


def show(event: Period[SleepEvent]) -> None:
    print(event.acquisition.name, event.details.period.name, event.start_ms, event.end_ms)


async def main(address: str) -> None:
    device = Aidlab(address)
    device.events.sleep.subscribe(show)
    async with device.connect():
        if not device.supports(EventType.SLEEP):
            raise SystemExit("Sleep stages require firmware 4.0 or later.")
        # Without a live measurement the detector stores its events for later synchronization.
        await device.collect(live=[AidlabMeasurement.HEART_RATE], store=[], events=[EventType.SLEEP])
        await device.wait_closed()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("address")
    asyncio.run(main(parser.parse_args().address))
