import asyncio
import math

import pytest
from fake_hislip import FakeHislip, fake_hislip
from servers import HOST

from lxi_client import DeviceError, connect_hislip
from lxi_client.hislip.messages import Message, MessageType

MAX_WAIT = 0.05


async def test_exclusive_lock(hislip_port: int) -> None:
    async with (
        connect_hislip(HOST, port=hislip_port) as first,
        connect_hislip(HOST, port=hislip_port) as second,
    ):
        async with first.lock():
            await first.write("*ESE 5")
            query = asyncio.create_task(second.query("*OPC?"))
            with pytest.raises(TimeoutError, match="locked"):
                async with second.lock(max_wait=MAX_WAIT):
                    pass
            with pytest.raises(DeviceError, match="already"):
                async with first.lock():
                    pass
            assert not query.done()
        assert await query == "1"
        async with second.lock(max_wait=MAX_WAIT):
            pass


async def test_shared_lock(hislip_port: int) -> None:
    async with (
        connect_hislip(HOST, port=hislip_port) as first,
        connect_hislip(HOST, port=hislip_port) as second,
        connect_hislip(HOST, port=hislip_port) as third,
    ):
        async with first.lock(shared_key="rack"), second.lock(shared_key="rack"):
            with pytest.raises(TimeoutError):
                async with third.lock(shared_key="other", max_wait=MAX_WAIT):
                    pass
            async with first.lock():
                with pytest.raises(TimeoutError):
                    async with second.lock(max_wait=MAX_WAIT):
                        pass
            async with second.lock(max_wait=MAX_WAIT):
                pass
        async with third.lock(shared_key="other", max_wait=MAX_WAIT):
            pass


async def test_error_in_block(hislip_port: int) -> None:
    async with (
        connect_hislip(HOST, port=hislip_port) as first,
        connect_hislip(HOST, port=hislip_port) as second,
    ):
        with pytest.raises(ValueError):
            async with first.lock():
                raise ValueError
        async with second.lock(max_wait=MAX_WAIT):
            pass


async def test_cancelled_request(hislip_port: int) -> None:
    async with (
        connect_hislip(HOST, port=hislip_port) as first,
        connect_hislip(HOST, port=hislip_port) as second,
    ):
        async with first.lock():
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(MAX_WAIT), second.lock():
                    pass
            # The device does not wait for this one any more
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(MAX_WAIT), second.lock(max_wait=2 * MAX_WAIT):
                    pass
        # The second client gives the lock back that it gets now
        async with first.lock(max_wait=1):
            pass
        async with second.lock(max_wait=1):
            pass


async def test_end_of_connection_while_waiting(hislip_port: int) -> None:
    async with connect_hislip(HOST, port=hislip_port) as first, first.lock():
        async with connect_hislip(HOST, port=hislip_port) as second:

            async def lock() -> None:
                async with second.lock():
                    pass

            task = asyncio.create_task(lock())
            await asyncio.sleep(0.05)
        with pytest.raises(ConnectionAbortedError, match="closed"):
            await task


async def test_lost_connection_in_block() -> None:
    async def script(device: FakeHislip) -> None:
        message = await device.asynchronous.receive()
        assert message == Message(MessageType.ASYNC_LOCK, 1, 0xFFFFFFFF)
        device.asynchronous.write(Message(MessageType.ASYNC_LOCK_RESPONSE, 1))
        await device.expect(b"A?\n")
        device.synchronous.abort()

    async with fake_hislip(script) as port, connect_hislip(HOST, port=port) as device:
        with pytest.raises(ConnectionAbortedError):
            async with device.lock(max_wait=math.inf):
                await device.query("A?")


async def test_clear() -> None:
    async def script(device: FakeHislip) -> None:
        await device.asynchronous.receive()
        # A device clear ends the request, and the device does not say so
        assert (await device.asynchronous.receive()).type == MessageType.ASYNC_DEVICE_CLEAR
        device.asynchronous.write(Message(MessageType.ASYNC_DEVICE_CLEAR_ACKNOWLEDGE))
        await device.synchronous.receive()
        device.synchronous.write(Message(MessageType.DEVICE_CLEAR_ACKNOWLEDGE))

    async with fake_hislip(script) as port, connect_hislip(HOST, port=port) as device:

        async def lock() -> None:
            async with device.lock():
                pass

        task = asyncio.create_task(lock())
        await asyncio.sleep(0.05)
        await device.clear()
        with pytest.raises(DeviceError, match="cleared"):
            await task


async def test_error_while_waiting(caplog: pytest.LogCaptureFixture) -> None:
    async def script(device: FakeHislip) -> None:
        for _ in range(3):
            await device.asynchronous.receive()
        # These are for the newer requests, because the lock can take a while
        device.asynchronous.write(Message(MessageType.ERROR, payload=b"no status"))
        device.asynchronous.write(Message(MessageType.ERROR, payload=b"no panel"))
        device.asynchronous.write(Message(MessageType.ERROR, payload=b"no lock"))
        device.asynchronous.write(Message(MessageType.ERROR, payload=b"nothing"))

    async with fake_hislip(script) as port, connect_hislip(HOST, port=port) as device:

        async def lock() -> None:
            async with device.lock():
                pass

        task = asyncio.create_task(lock())
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await device.read_status()
        with pytest.raises(DeviceError, match="no panel"):
            await device.go_to_local()
        with pytest.raises(DeviceError, match="no lock"):
            await task
        await asyncio.sleep(0.05)
    assert "type 3" in caplog.text
