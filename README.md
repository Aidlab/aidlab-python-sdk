# Aidlab SDK for Python

Stream measurements and device events from Aidlab, Aidlab 2, Aidmed One, and Pulsoximeter over Bluetooth.

## Installation

Requires Python 3.10 or later:

```sh
python -m pip install aidlabsdk
```

Prebuilt native libraries are included for macOS 11+ (`universal2`), Windows x86-64, Linux x86-64/AArch64 (`glibc 2.28+`), and Linux ARMv7 (`glibc 2.31+`).

## Quick start

Run `python examples/streams.py` from a checkout to list nearby devices, then pass an address (or macOS peripheral UUID) to stream live ECG:

```python
import asyncio
import sys

from aidlab import Acquisition, Aidlab, AidlabMeasurement, ECGSample


def show(sample: ECGSample) -> None:
    print(sample.timestamp_ms, sample.volts)


async def main(address: str) -> None:
    device = Aidlab(address)
    device.measurements.ecg.subscribe(show, acquisition=Acquisition.LIVE)
    async with device.connect():
        await device.collect(live=[AidlabMeasurement.ECG], store=[])
        await device.wait_closed()


asyncio.run(main(sys.argv[1]))
```

Each call to `collect` replaces the live, offline recording, and event selections. See [examples/README.md](https://github.com/Aidlab/aidlab-python-sdk/blob/master/examples/README.md) for scanning, recording, plotting, CSV export, multi-device, and LSL examples.

## Documentation

- [Aidlab Developer Documentation](https://www.aidlab.com/developer/docs/)
- [Python installation & setup](https://www.aidlab.com/developer/docs/installation/python)
- [Migrating to SDK 3.0](https://www.aidlab.com/developer/docs/migration-3)

## Development

```sh
python -m pip install -e . -r requirements-dev.txt
python -m unittest discover -s tests
ruff check . && ruff format --check aidlab tests examples setup.py
mypy && pyright
python -m build
```

Released under the [MIT License](https://github.com/Aidlab/aidlab-python-sdk/blob/master/LICENSE.md).
