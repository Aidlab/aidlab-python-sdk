import asyncio
import unittest
from collections.abc import AsyncGenerator, Callable
from unittest.mock import patch

from aidlab._bleak_adapter import BleakTransport


class _Characteristic:
    properties = ["write", "write-without-response"]


class _Services:
    def get_characteristic(self, uuid):
        return _Characteristic() if uuid == "test-characteristic" else None


class _FakeBlueZBackend:
    def __init__(self, client):
        self._client = client

    async def _acquire_mtu(self):
        self._client.mtu_size = 247


class _FakeBleakClient:
    def __init__(self, device, disconnected_callback):
        self.device = device
        self.disconnected_callback = disconnected_callback
        self.services = _Services()
        # BlueZ reports the minimum MTU until it is acquired.
        self._backend = _FakeBlueZBackend(self)
        self.mtu_size = 23
        self.writes = []
        self.notify_callback: Callable[[_Characteristic, bytearray], None] | None = None
        self.stopped_notifications = []

    async def connect(self, timeout):
        if timeout != 20:
            raise AssertionError(f"unexpected connect timeout: {timeout}")

    async def disconnect(self):
        self.disconnected_callback(self)

    async def read_gatt_char(self, uuid):
        return bytearray(b"read")

    async def write_gatt_char(self, characteristic, data, response):
        self.writes.append((bytes(data), response))

    async def start_notify(self, uuid, callback):
        self.notify_callback = callback

    async def stop_notify(self, uuid):
        self.stopped_notifications.append(uuid)


class BleakTransportTest(unittest.IsolatedAsyncioTestCase):
    async def test_bleak_3_transport_lifecycle(self):
        clients: list[_FakeBleakClient] = []

        def create_client(device, disconnected_callback):
            client = _FakeBleakClient(device, disconnected_callback)
            clients.append(client)
            return client

        with patch("aidlab._bleak_adapter.BleakClient", create_client):
            transport = BleakTransport("test-device")
            await transport.connect()
            (client,) = clients

            self.assertEqual(transport.mtu_size, 244)
            self.assertEqual(await transport.read_char("test-characteristic"), b"read")

            await transport.write_char("test-characteristic", b"payload")
            self.assertEqual(client.writes, [(b"payload", True)])

            notifications = await transport.notifications("test-characteristic")
            assert isinstance(notifications, AsyncGenerator)
            pending_notification = asyncio.ensure_future(anext(notifications))
            assert client.notify_callback is not None
            client.notify_callback(_Characteristic(), bytearray(b"notification"))
            self.assertEqual(await asyncio.wait_for(pending_notification, timeout=1), b"notification")
            await notifications.aclose()

            disconnections = await transport.disconnections()
            pending_disconnect = asyncio.ensure_future(anext(disconnections))
            await transport.disconnect()
            await asyncio.wait_for(pending_disconnect, timeout=1)

    async def test_a_late_report_of_an_earlier_connection_does_not_end_the_next(self):
        clients = []

        class TimingOutClient(_FakeBleakClient):
            def __init__(self, device, disconnected_callback):
                super().__init__(device, disconnected_callback)
                clients.append(self)

            async def connect(self, timeout):
                if len(clients) == 1:
                    raise TimeoutError("connect timed out")

        with patch("aidlab._bleak_adapter.BleakClient", TimingOutClient):
            transport = BleakTransport("test-device")
            with self.assertRaises(TimeoutError):
                await transport.connect()
            await transport.connect()
            disconnections = await transport.disconnections()
            pending_disconnect = asyncio.ensure_future(anext(disconnections))

            # The platform reports the attempt that timed out only now.
            clients[0].disconnected_callback(clients[0])
            for _ in range(3):
                await asyncio.sleep(0)
            self.assertFalse(pending_disconnect.done())

            await transport.disconnect()
            await asyncio.wait_for(pending_disconnect, timeout=1)


if __name__ == "__main__":
    unittest.main()
