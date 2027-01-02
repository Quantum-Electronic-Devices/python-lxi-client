import asyncio
import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import pytest
from fake_hislip import FIRST_ID, FakeHislip, fake_hislip
from servers import HOST

from lxi_client import DeviceError, HislipAddress, connect, connect_hislip
from lxi_client.hislip.messages import Message, MessageType


@asynccontextmanager
async def answering(answer: bytes) -> AsyncGenerator[int]:
    """Start a device that only sends these bytes to each client. Yields its port."""

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writer.write(answer)
        # Until the client closes the connection
        await reader.read()
        writer.close()

    async with await asyncio.start_server(serve, HOST, 0) as server:
        yield server.sockets[0].getsockname()[1]


async def test_connect(hislip_port: int) -> None:
    async with connect(f"TCPIP::{HOST}::hislip0,{hislip_port}::INSTR") as device:
        assert await device.query("*IDN?") == "Maker,Model 1,42,1.0"
        await device.write("*ESE 5")
        assert await device.query(b"*ESE?") == "5"


async def test_unknown_sub_address(hislip_port: int) -> None:
    with pytest.raises(ConnectionResetError, match="There is no instrument"):
        async with connect_hislip(HOST, "hislip9", hislip_port):
            pass


async def test_end_of_block(hislip_port: int) -> None:
    async with connect_hislip(HOST, port=hislip_port) as device:
        query = asyncio.create_task(device.query("WAIT?"))
        await asyncio.sleep(0.05)
    with pytest.raises(ConnectionAbortedError, match="closed"):
        await query
    with pytest.raises(ConnectionAbortedError, match="closed"):
        await device.write("*CLS")


@pytest.mark.parametrize("data", [b"", b"\n", bytes(range(256)) * 1000])
async def test_binary_data(hislip_port: int, data: bytes) -> None:
    size = str(len(data)).encode()
    block = b"#%d%s%s" % (len(size), size, data)
    async with connect_hislip(HOST, port=hislip_port) as device:
        assert await device.query_bytes(b"ECHO:DATA? " + block) == block


async def test_several_tasks(hislip_port: int) -> None:
    async with connect_hislip(HOST, port=hislip_port) as device:
        late, zero, one = await asyncio.gather(
            device.query("WAIT?"), device.query("*ESE?"), device.query("*OPC?")
        )
    assert (late, zero, one) == ("late", "0", "1")


@pytest.mark.parametrize("seconds", [0.05, 0.3])
async def test_cancelled_query(hislip_port: int, seconds: float) -> None:
    async with connect_hislip(HOST, port=hislip_port) as device:
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await device.query("WAIT?")
        # The old answer arrives after the next query or before it
        await asyncio.sleep(seconds - 0.05)
        assert await device.query("*ESE?") == "0"
        assert (await device.query("SYST:ERR?")).startswith("-410,")
        assert await device.query("SYST:ERR?") == '0,"No error"'


async def test_long_message() -> None:
    async def script(device: FakeHislip) -> None:
        first = await device.synchronous.receive()
        last = await device.synchronous.receive()
        assert first == Message(MessageType.DATA, 0, FIRST_ID, b"12345")
        assert last == Message(MessageType.DATA_END, 0, FIRST_ID + 2, b"67\n")
        # The parts of an answer can leave out the number
        for message_id in (last.parameter, 0xFFFFFFFF):
            device.synchronous.write(Message(MessageType.DATA, 0, message_id, b"ab"))
        device.answer(last.parameter, b"c\n")
        # The client tells once that the answer has arrived
        for is_delivered in (1, 0):
            assert (await device.synchronous.receive()).control_code == is_delivered

    async with (
        fake_hislip(script, max_part=5) as port,
        connect_hislip(HOST, port=port) as device,
    ):
        assert await device.query("1234567") == "ababc"
        await device.write("1")
        await device.write("2")


async def test_termination() -> None:
    async def script(device: FakeHislip) -> None:
        device.answer(await device.expect(b"A?\r"), b"1\r\n")

    async with fake_hislip(script) as port:
        address = HislipAddress(HOST, port=port)
        async with connect(address, write_termination="\r", read_termination="\r\n") as device:
            assert await device.query_bytes("A?") == b"1"


async def test_late_answer() -> None:
    async def script(device: FakeHislip) -> None:
        old = await device.expect(b"A?\n")
        new = await device.expect(b"B?\n")
        device.synchronous.write(Message(MessageType.DATA, 0, 0xFFFFFFFF, b"ol"))
        device.answer(old, b"d\n")
        device.synchronous.write(Message(MessageType.DATA, 0, new, b"in"))
        # The device starts again
        device.synchronous.write(Message(MessageType.INTERRUPTED))
        device.asynchronous.write(Message(MessageType.ASYNC_INTERRUPTED))
        device.answer(new, b"new\n")

    async with fake_hislip(script) as port, connect_hislip(HOST, port=port) as device:
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await device.query("A?")
        assert await device.query("B?") == "new"


async def test_answer_without_query() -> None:
    async def script(device: FakeHislip) -> None:
        device.answer(await device.expect(b"A?\n"), b"1\n")
        device.answer(await device.expect(b"B?\n"), b"2\n")

    async with fake_hislip(script) as port, connect_hislip(HOST, port=port) as device:
        await device.write("A?")
        await asyncio.sleep(0.05)
        assert await device.query("B?") == "2"


async def test_read() -> None:
    async def script(device: FakeHislip) -> None:
        for answer in (b"1\n", b"2\n", b"3\n"):
            device.answer(await device.expect(b"READ?\n"), answer)
        await device.expect(b"*CLS\n")
        # Until the client closes the connection
        with pytest.raises(OSError):
            await device.synchronous.receive()

    async with fake_hislip(script) as port, connect_hislip(HOST, port=port) as device:
        await device.write("READ?")
        # The answer arrives before someone waits for it, or after that
        await asyncio.sleep(0.05)
        assert await device.read() == "1"
        await device.write("READ?")
        assert await device.read_bytes() == b"2"
        await device.write("READ?")
        await asyncio.sleep(0.05)
        await device.write("*CLS")
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await device.read()
    with pytest.raises(ConnectionAbortedError, match="closed"):
        await device.read()


async def test_read_after_cancelled_query(hislip_port: int) -> None:
    async with connect_hislip(HOST, port=hislip_port) as device:
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await device.query("WAIT?")
        assert await device.read() == "late"
        await device.check_errors()


@pytest.mark.parametrize("is_lost", [False, True])
async def test_interrupted(is_lost: bool) -> None:
    async def script(device: FakeHislip) -> None:
        await device.expect(b"A?\n")
        device.synchronous.write(Message(MessageType.INTERRUPTED))
        # Until both messages have arrived, the client has to wait
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.1):
                await device.synchronous.receive()
        if is_lost:
            device.asynchronous.abort()
            return
        device.asynchronous.write(Message(MessageType.ASYNC_INTERRUPTED))
        device.answer(await device.expect(b"B?\n"), b"1\n")

    async with fake_hislip(script) as port, connect_hislip(HOST, port=port) as device:
        await device.write("A?")
        await asyncio.sleep(0.05)
        if is_lost:
            with pytest.raises(ConnectionAbortedError):
                await device.query("B?")
        else:
            assert await device.query("B?") == "1"


async def test_errors(caplog: pytest.LogCaptureFixture) -> None:
    async def script(device: FakeHislip) -> None:
        await device.expect(b"A?\n")
        device.synchronous.write(Message(MessageType.ERROR, 4, payload=b"too large"))
        await device.expect(b"B\n")
        device.synchronous.write(Message(MessageType.ERROR, 130))
        device.synchronous.write(Message(200))
        device.answer(await device.expect(b"C?\n"), b"1\n")

    async with fake_hislip(script) as port, connect_hislip(HOST, port=port) as device:
        with pytest.raises(DeviceError, match="too large"):
            await device.query("A?")
        with caplog.at_level(logging.WARNING):
            await device.write("B")
            await asyncio.sleep(0.05)
            assert await device.query("C?") == "1"
        assert "error 130" in caplog.text
        assert "type 200" in caplog.text


async def test_lost_connection() -> None:
    async def script(device: FakeHislip) -> None:
        await device.expect(b"A?\n")
        device.asynchronous.write(Message(MessageType.FATAL_ERROR, payload=b"too hot"))

    async with fake_hislip(script) as port, connect_hislip(HOST, port=port) as device:
        for _ in range(2):
            with pytest.raises(ConnectionAbortedError, match="too hot"):
                await device.query("A?")


@pytest.mark.parametrize(
    ("response", "error", "text"),
    [
        (b"SSH-2.0-OpenSSH_10.0\r\n", ConnectionAbortedError, "does not use HiSLIP"),
        (Message(MessageType.ERROR, payload=b"no"), ConnectionRefusedError, "refuses .*: no"),
        (Message(MessageType.DATA), ConnectionAbortedError, "too early"),
    ],
)
async def test_refused_connection(response: Message, error: type[Exception], text: str) -> None:
    async with answering(bytes(response)) as port:
        with pytest.raises(error, match=text):
            async with connect_hislip(HOST, port=port):
                pass


async def test_connect_timeout() -> None:
    async with answering(b"") as port:
        with pytest.raises(TimeoutError, match="does not answer"):
            async with connect_hislip(HOST, port=port, connect_timeout=0.05):
                pass
