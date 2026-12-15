"""Plot the latest 750 live ECG samples in millivolts."""

import argparse
import asyncio
from collections import deque
from contextlib import suppress

import matplotlib.pyplot as plt

from aidlab import Acquisition, Aidlab, AidlabMeasurement


async def main(address: str) -> None:
    device = Aidlab(address)
    samples: deque[float] = deque(maxlen=750)
    device.measurements.ecg.subscribe(lambda sample: samples.append(sample.volts * 1000), acquisition=Acquisition.LIVE)

    async with device.connect():
        await device.collect(live=[AidlabMeasurement.ECG], store=[])
        fig, axis = plt.subplots()
        axis.set(xlabel="Sample", ylabel="ECG (mV)", xlim=(0, samples.maxlen))
        (line,) = axis.plot([], [])
        plt.show(block=False)
        closed = asyncio.create_task(device.wait_closed())
        try:
            while plt.fignum_exists(fig.number) and not closed.done():
                line.set_data(range(len(samples)), list(samples))
                axis.relim()
                axis.autoscale_view(scalex=False)
                fig.canvas.draw_idle()
                fig.canvas.flush_events()
                await asyncio.sleep(1 / 20)  # Draw at most 20 frames per second.
        finally:
            plt.close(fig)
            closed.cancel()
            with suppress(asyncio.CancelledError):
                await closed


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("address")
    asyncio.run(main(parser.parse_args().address))
