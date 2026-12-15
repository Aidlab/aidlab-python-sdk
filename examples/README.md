# Python examples

Run `python examples/streams.py` to list nearby devices, then replace `ADDRESS` with the printed Bluetooth address or macOS peripheral UUID.

| Command | Description |
| --- | --- |
| `python examples/streams.py ADDRESS` | Print Aidlab firmware and capabilities, or stream from a Pulsoximeter. |
| `python examples/streams.py --record ADDRESS` | Stream ECG and heart rate, record heart rate, and enable activity detection. |
| `python examples/respiration.py ADDRESS` | Print live respiration samples. |
| `python examples/two_devices.py FIRST SECOND` | Stream respiration from two devices at once. |
| `python examples/workout.py ADDRESS` | Print exercise events. |
| `python examples/sleep.py ADDRESS` | Print sleep stages (firmware 4.0+). |
| `python examples/ecg_chart.py ADDRESS` | Plot live ECG with Matplotlib. |
| `python examples/export_csv.py ADDRESS` | Save 10 seconds of ECG and respiration to CSV (`--output data.csv`). |
| `python examples/lsl.py [ADDRESS ...]` | Stream live measurements to Lab Streaming Layer. |

`ecg_chart.py`, `export_csv.py`, and `lsl.py` require extra packages: `python -m pip install -r examples/requirements.txt`.
