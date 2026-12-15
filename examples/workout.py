"""Print exercise events as the SDK detects them."""

import argparse
import asyncio

from aidlab import Acquisition, Aidlab, EventType, ExerciseEvent, Period


def show(event: Period[ExerciseEvent]) -> None:
    # A plank produces a second update when it ends.
    if event.end_ms in (None, event.start_ms):
        print(event.start_ms, event.details.exercise.name)


async def main(address: str) -> None:
    device = Aidlab(address)
    device.events.exercise.subscribe(show, acquisition=Acquisition.LIVE)
    async with device.connect():
        if not device.supports(EventType.EXERCISE):
            raise SystemExit("This firmware does not support exercise detection.")
        await device.collect(live=[], store=[], events=[EventType.EXERCISE])
        await device.wait_closed()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("address")
    asyncio.run(main(parser.parse_args().address))
