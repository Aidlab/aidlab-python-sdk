from collections.abc import Awaitable

from ._aidlab_error import AidlabError
from ._device import Device
from ._device_event import DeviceEvent
from ._disconnect_reason import DisconnectReason
from ._sync_state import SyncState


class DeviceDelegate:
    """Receives the session lifecycle of a Device. Readings go to Device.measurements."""

    def did_connect(self, device: Device) -> Awaitable[None] | None: ...

    def did_disconnect(self, device: Device, reason: DisconnectReason) -> None: ...

    def did_receive_error(self, device: Device, error: AidlabError) -> None: ...

    def did_receive_battery_level(self, device: Device, state_of_charge: int) -> None: ...

    def did_receive_event(
        self, device: Device, start_ms: int, end_ms: int | None, is_past: bool, event: DeviceEvent
    ) -> None: ...

    def did_receive_process_output(self, device: Device, pid: int, payload: bytes, options: int = 0) -> None: ...

    def did_receive_process_error(self, device: Device, pid: int, payload: bytes, options: int = 0) -> None: ...

    def process_did_exit(self, device: Device, pid: int, exit_status: int | None) -> None: ...

    def sync_state_did_change(self, device: Device, sync_state: SyncState) -> None: ...

    def did_receive_unsynchronized_size(
        self, device: Device, unsynchronized_size: int, sync_bytes_per_second: float
    ) -> None: ...
