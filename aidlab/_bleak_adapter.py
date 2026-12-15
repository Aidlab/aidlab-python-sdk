from __future__ import annotations

import asyncio
from contextlib import suppress
from typing import AsyncIterator, TypeVar

from bleak import BleakClient
from bleak.backends.characteristic import BleakGATTCharacteristic
from bleak.backends.device import BLEDevice

from ._transport import AidlabTransport


class BleakTransport(AidlabTransport):
    def __init__(self, device: str | BLEDevice):
        self._device = device
        self._client: BleakClient | None = None
        self._disconnect_queue: asyncio.Queue[None] = asyncio.Queue()
        self._notify_slots: dict[str, _NotifySlot] = {}

    @property
    def mtu_size(self) -> int:
        client = self._client
        if client is None:
            return 20
        return min(512, max(20, getattr(client, "mtu_size", 23) - 3))

    async def connect(self) -> None:
        await self._reset_notifications()
        loop = asyncio.get_running_loop()
        # Each connection reports into its own queue: the platform may report an earlier one, such as an attempt that
        # timed out, only after this one started, and that report must not end it.
        disconnects: asyncio.Queue[None] = asyncio.Queue()
        self._disconnect_queue = disconnects

        def _on_disconnect(_client: BleakClient) -> None:
            if not loop.is_closed():
                loop.call_soon_threadsafe(disconnects.put_nowait, None)

        client = BleakClient(self._device, disconnected_callback=_on_disconnect)
        self._client = client
        # Windows needs up to 10 s for the link alone to a strap that advertises every 417.5 ms; GATT discovery follows.
        await client.connect(timeout=20)
        # BlueZ reports the minimum MTU until it is acquired; the other backends know it once connected.
        acquire_mtu = getattr(client._backend, "_acquire_mtu", None)
        if acquire_mtu is not None:
            with suppress(Exception):
                await acquire_mtu()

    async def disconnect(self) -> None:
        try:
            await self._require_client().disconnect()
        finally:
            await self._reset_notifications()

    def has_characteristic(self, uuid: str) -> bool:
        return self._require_client().services.get_characteristic(uuid) is not None

    async def read_char(self, uuid: str) -> bytes:
        return bytes(await self._require_client().read_gatt_char(uuid))

    async def write_char(self, uuid: str, data: bytes, response: bool = True) -> None:
        client = self._require_client()
        characteristic = client.services.get_characteristic(uuid)
        if characteristic is None:
            raise RuntimeError(f"BLE characteristic {uuid} is unavailable")

        properties = characteristic.properties
        if response:
            if "write" not in properties:
                raise RuntimeError(f"BLE characteristic {uuid} does not support writes with response")
        elif "write-without-response" not in properties:
            raise RuntimeError(f"BLE characteristic {uuid} does not support writes without response")

        await client.write_gatt_char(characteristic, data, response)

    async def notifications(self, uuid: str) -> AsyncIterator[bytes]:
        slot = self._notify_slots.get(uuid)
        if slot is None:
            slot = _NotifySlot(uuid=uuid, transport=self)
            self._notify_slots[uuid] = slot
        return await slot.subscribe()

    async def disconnections(self) -> AsyncIterator[None]:
        return _queue_iter(self._disconnect_queue)

    def _require_client(self) -> BleakClient:
        client = self._client
        if client is None:
            raise RuntimeError("BLE client is not connected")
        return client

    async def _reset_notifications(self) -> None:
        slots = list(self._notify_slots.values())
        self._notify_slots.clear()
        for slot in slots:
            await slot.close()


_QueueItem = TypeVar("_QueueItem")


async def _queue_iter(queue: asyncio.Queue[_QueueItem]) -> AsyncIterator[_QueueItem]:
    while True:
        item = await queue.get()
        yield item


class _NotifySlot:
    def __init__(self, uuid: str, transport: BleakTransport):
        self._uuid = uuid
        self._transport = transport
        self._queues: list[asyncio.Queue[bytes]] = []
        self._active = False
        self._lock = asyncio.Lock()

    async def subscribe(self) -> AsyncIterator[bytes]:
        queue: asyncio.Queue[bytes] = asyncio.Queue()
        async with self._lock:
            self._queues.append(queue)
            if not self._active:
                client = self._transport._require_client()
                loop = asyncio.get_running_loop()

                def _on_data(_sender: BleakGATTCharacteristic, data: bytearray) -> None:
                    loop.call_soon_threadsafe(self._deliver_payload, bytes(data))

                # Active before the start completes: the first notification may precede its return.
                self._active = True
                try:
                    await client.start_notify(self._uuid, _on_data)
                except BaseException:
                    # A failed start leaves the slot inactive, so the next subscriber starts it again.
                    self._active = False
                    self._queues.remove(queue)
                    raise

        async def _gen() -> AsyncIterator[bytes]:
            try:
                while True:
                    yield await queue.get()
            finally:
                await self._remove_queue(queue)

        return _gen()

    def _deliver_payload(self, payload: bytes) -> None:
        if not self._active:
            return
        for q in self._queues:
            q.put_nowait(payload)

    async def _remove_queue(self, queue: asyncio.Queue[bytes]) -> None:
        async with self._lock:
            with suppress(ValueError):
                self._queues.remove(queue)
            if not self._queues:
                await self._stop()

    async def close(self) -> None:
        async with self._lock:
            self._queues.clear()
            await self._stop()

    async def _stop(self) -> None:
        """Stops notifications once no subscriber is left; the caller holds the lock."""
        if not self._active:
            return
        self._active = False
        client = self._transport._client
        if client is None:
            return
        with suppress(Exception):
            await client.stop_notify(self._uuid)
