import asyncio
import logging

import pytest
from fake_hislip import FIRST_ID, FakeHislip, fake_hislip
from servers import HOST

from lxi_client import DeviceError, connect_hislip
from lxi_client.hislip.messages import Message, MessageType

MESSAGE_AVAILABLE = 0x10
QUESTIONABLE = 0x08
SERVICE_REQUEST = 0x40
BEFORE_FIRST_ID = FIRST_ID - 2


async def test_read_status(hislip_port: int) -> None:
    async with connect_hislip(HOST, port=hislip_port) as device:
        assert await device.read_status() == 0
        await device.write("*ESE?")
        await asyncio.sleep(0.05)
        assert await device.read_status() == MESSAGE_AVAILABLE
        assert await device.query("*ESE?") == "0"
        assert await device.read_status() & MESSAGE_AVAILABLE == 0
        # It does not wait for the query
        query = asyncio.create_task(device.query("WAIT?"))
        await asyncio.sleep(0.05)
        await device.read_status()
        assert not query.done()
        assert await query == "late"


async def test_service_requests(hislip_port: int) -> None:
    async with connect_hislip(HOST, port=hislip_port) as device:
        await device.write(f"*SRE {QUESTIONABLE | MESSAGE_AVAILABLE};:STAT:QUES:ENAB 1")
        # The trigger sets a bit there
        await device.trigger()
        await asyncio.sleep(0.05)
        statuses = []
        async for status in device.service_requests():
            statuses.append(status)
            # The bit for the request is reset
            assert await device.read_status() == status & ~SERVICE_REQUEST
            if len(statuses) == 2:
                break
            await device.write("*ESE?")
    assert statuses == [
        SERVICE_REQUEST | QUESTIONABLE,
        SERVICE_REQUEST | QUESTIONABLE | MESSAGE_AVAILABLE,
    ]


async def test_service_request_at_the_end(hislip_port: int) -> None:
    async with connect_hislip(HOST, port=hislip_port) as device:
        request = asyncio.create_task(device.wait_for_service_request())
        await asyncio.sleep(0.05)
    with pytest.raises(ConnectionAbortedError, match="closed"):
        await request
    with pytest.raises(ConnectionAbortedError, match="closed"):
        await device.wait_for_service_request()


async def test_clear(hislip_port: int) -> None:
    async with connect_hislip(HOST, port=hislip_port) as device:
        query = asyncio.create_task(device.query("WAIT?"))
        next_query = asyncio.create_task(device.query("*ESE?"))
        await asyncio.sleep(0.05)
        await device.clear()
        with pytest.raises(DeviceError, match="cleared"):
            await query
        assert await next_query == "0"
        # Here, nothing is running
        await device.clear()
        assert await device.query("SYST:ERR?") == '0,"No error"'


async def test_cancelled_clear() -> None:
    async def script(device: FakeHislip) -> None:
        old = await device.expect(b"A?\n")
        assert (await device.asynchronous.receive()).type == MessageType.ASYNC_DEVICE_CLEAR
        await asyncio.sleep(0.1)
        # These are on their way while the device is cleared
        device.answer(old, b"old\n")
        device.synchronous.write(Message(MessageType.INTERRUPTED))
        device.asynchronous.write(Message(MessageType.ASYNC_DEVICE_CLEAR_ACKNOWLEDGE))
        assert await device.synchronous.receive() == Message(MessageType.DEVICE_CLEAR_COMPLETE)
        device.synchronous.write(Message(MessageType.DEVICE_CLEAR_ACKNOWLEDGE))
        message_id = await device.expect(b"B?\n")
        assert message_id == FIRST_ID
        device.answer(message_id, b"new\n")

    async with fake_hislip(script) as port, connect_hislip(HOST, port=port) as device:
        await device.write("A?")
        for _ in range(2):
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(0.02):
                    await device.clear()
        assert await device.query("B?") == "new"


async def test_lost_connection_while_clearing() -> None:
    async def script(device: FakeHislip) -> None:
        await device.asynchronous.receive()
        device.asynchronous.write(Message(MessageType.ASYNC_DEVICE_CLEAR_ACKNOWLEDGE))
        await device.synchronous.receive()
        device.synchronous.abort()

    async with fake_hislip(script) as port, connect_hislip(HOST, port=port) as device:
        with pytest.raises(ConnectionAbortedError):
            await device.clear()


async def test_overlapped_mode() -> None:
    """A device that only has this mode, in which the answers have numbers of their own."""

    async def clear(device: FakeHislip) -> None:
        assert (await device.asynchronous.receive()).type == MessageType.ASYNC_DEVICE_CLEAR
        device.asynchronous.write(Message(MessageType.ASYNC_DEVICE_CLEAR_ACKNOWLEDGE, 1))
        assert await device.synchronous.receive() == Message(MessageType.DEVICE_CLEAR_COMPLETE)
        device.synchronous.write(Message(MessageType.DEVICE_CLEAR_ACKNOWLEDGE, 1))

    async def script(device: FakeHislip) -> None:
        await clear(device)
        await device.expect(b"*CLS\n")
        await device.expect(b"A?\n")
        device.answer(FIRST_ID, b"1\n")
        query = await device.asynchronous.receive()
        assert query == Message(MessageType.ASYNC_STATUS_QUERY, 1, FIRST_ID)
        device.asynchronous.write(Message(MessageType.ASYNC_STATUS_RESPONSE, 5))
        # The client can't recognize the answer to a cancelled query, so it clears the device
        await device.expect(b"B?\n")
        await clear(device)
        await device.expect(b"C?\n")
        device.answer(FIRST_ID, b"3\n")

    async with (
        fake_hislip(script, control_code=1) as port,
        connect_hislip(HOST, port=port) as device,
    ):
        await device.write("*CLS")
        assert await device.query("A?") == "1"
        assert await device.read_status() == 5
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await device.query("B?")
        assert await device.query("C?") == "3"


async def test_panel() -> None:
    async def script(device: FakeHislip) -> None:
        last_id = await device.expect(b"*CLS\n")
        for code in (3, 5, 2):
            message = await device.asynchronous.receive()
            assert message == Message(MessageType.ASYNC_REMOTE_LOCAL_CONTROL, code, last_id)
            device.asynchronous.write(Message(MessageType.ASYNC_REMOTE_LOCAL_RESPONSE))

    async with fake_hislip(script) as port, connect_hislip(HOST, port=port) as device:
        await device.write("*CLS")
        await device.go_to_remote()
        await device.go_to_remote(lock_panel=True)
        await device.go_to_local()


async def test_refused_request(caplog: pytest.LogCaptureFixture) -> None:
    async def script(device: FakeHislip) -> None:
        await device.asynchronous.receive()
        device.asynchronous.write(Message(MessageType.ERROR, 1, payload=b"unknown"))
        # The answer to this one comes too late
        await device.asynchronous.receive()
        await asyncio.sleep(0.05)
        device.asynchronous.write(Message(MessageType.ASYNC_STATUS_RESPONSE, 1))
        await device.asynchronous.receive()
        device.asynchronous.write(Message(MessageType.ASYNC_REMOTE_LOCAL_RESPONSE))
        device.asynchronous.write(Message(MessageType.ASYNC_STATUS_RESPONSE, 2))

    with caplog.at_level(logging.WARNING):
        async with fake_hislip(script) as port, connect_hislip(HOST, port=port) as device:
            with pytest.raises(DeviceError, match="unknown"):
                await device.go_to_local()
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(0.02):
                    await device.read_status()
            assert await device.read_status() == 2
    assert "type 11" in caplog.text
