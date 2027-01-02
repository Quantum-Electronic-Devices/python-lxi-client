import asyncio
import contextlib
import socket
from asyncio.trsock import TransportSocket
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Coroutine
from contextlib import asynccontextmanager

import pytest
from lxi_host.scpi import Instrument, TcpServer
from servers import HOST, running

from lxi_client import SocketAddress, connect, connect_socket


@pytest.fixture
async def port(instrument: Instrument) -> AsyncIterator[int]:
    async with running(TcpServer(instrument, HOST, 0, max_message_length=1 << 20)) as port:
        yield port


@asynccontextmanager
async def fake_device(
    serve: Callable[[asyncio.StreamReader, asyncio.StreamWriter], Coroutine[None, None, None]],
) -> AsyncGenerator[int]:
    """Start a device that does what lxi-host never does. Yields its port."""
    server = await asyncio.start_server(serve, HOST, 0)
    try:
        yield server.sockets[0].getsockname()[1]
    finally:
        server.close()
        server.abort_clients()
        await server.wait_closed()


@asynccontextmanager
async def answering(answer: bytes) -> AsyncGenerator[int]:
    """Start a device that answers everything with these bytes, and then closes the connection."""

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.readline()
        # In two parts, because an answer can arrive like this too
        for part in (answer[:5], answer[5:]):
            writer.write(part)
            await asyncio.sleep(0.01)
        writer.close()

    async with fake_device(serve) as port:
        yield port


@pytest.mark.parametrize("as_text", [True, False])
async def test_connect(port: int, as_text: bool) -> None:
    address = f"TCPIP::{HOST}::{port}::SOCKET" if as_text else SocketAddress(HOST, port)
    async with connect(address) as device:
        assert await device.query("*IDN?") == "Maker,Model 1,42,1.0"
        await device.write("*ESE 5\n")
        assert await device.query(b"*ESE?") == "5"


async def test_end_of_block(port: int) -> None:
    async with connect_socket(HOST, port) as device:
        pass
    with pytest.raises(ConnectionError, match="closed"):
        await device.write("*CLS")


@pytest.mark.parametrize("data", [b"", b"\n", b"a\n#15\n\"'", bytes(range(256)) * 1000])
async def test_binary_data(port: int, data: bytes) -> None:
    size = str(len(data)).encode()
    block = b"#%d%s%s" % (len(size), size, data)
    async with connect_socket(HOST, port) as device:
        assert await device.query_bytes(b"ECHO:DATA? " + block) == block
        assert await device.query("*OPC?") == "1"


@pytest.mark.parametrize(
    "answer",
    [
        b'"#15",1',
        b'-113,"Undefined header;""#19"""',
        b'12,#15a\nb"c,#11\n,"#19"',
        b"#H7F",
        b"CURV #12\n\n",
        # Neither of them is a block
        b"#9123",
        b"Model#19",
        b"x" * 200_000,
    ],
)
async def test_answer(answer: bytes) -> None:
    async with answering(answer + b"\n") as port, connect_socket(HOST, port) as device:
        assert await device.query_bytes("X?") == answer


@pytest.mark.parametrize(
    ("write", "read", "end"),
    [
        ("\r\n", "\r\n", b"\r\n"),
        ("\r\n", "\r\n", b"\n"),
        ("\r", "\r", b"\r"),
        ("\r", "\r\n", b"\r\n"),
        ("", "\n", b"\n"),
    ],
)
async def test_termination(write: str, read: str, end: bytes) -> None:
    answers = [b"1", b'"a\nb"' if read == "\r" else b'"a"', b"#13\n\r\r,2", b"#13a\n\r"]

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        for answer in answers:
            assert await reader.read(100) == b"X?" + write.encode()
            writer.write(answer + end)
        writer.close()

    async with fake_device(serve) as port:
        address = SocketAddress(HOST, port)
        async with connect(address, write_termination=write, read_termination=read) as device:
            assert [await device.query_bytes("X?") for _ in answers] == answers


@pytest.mark.parametrize("termination", ["", "\n\n"])
async def test_wrong_termination(termination: str) -> None:
    with pytest.raises(ValueError, match="termination|twice"):
        async with connect_socket(HOST, read_termination=termination):
            pass


@pytest.mark.parametrize("answer", [b"", b"1", b"#15ab\n"])
async def test_incomplete_answer(answer: bytes) -> None:
    async with answering(answer) as port, connect_socket(HOST, port) as device:
        with pytest.raises(ConnectionResetError):
            await device.query("X?")
        with pytest.raises(ConnectionAbortedError):
            await device.query("X?")


async def test_several_tasks(port: int) -> None:
    async with connect_socket(HOST, port) as device:
        late, zero, one = await asyncio.gather(
            device.query("WAIT?"), device.query("*ESE?"), device.query("*OPC?")
        )
    assert (late, zero, one) == ("late", "0", "1")


async def test_read() -> None:
    """A device that sends data on its own, and answers a message later."""

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writer.write(b"1\n2\n")
        assert await reader.readline() == b"READ?\n"
        writer.write(b"3\n")
        await reader.read()
        writer.close()

    async with fake_device(serve) as port, connect_socket(HOST, port) as device:
        assert await device.read() == "1"
        assert await device.read_bytes() == b"2"
        await device.write("READ?")
        assert await device.read() == "3"
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await device.read()
        with pytest.raises(ConnectionAbortedError, match="cancelled"):
            await device.read()


async def test_cancelled_query() -> None:
    received: asyncio.Queue[bytes] = asyncio.Queue()

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        while line := await reader.readline():
            received.put_nowait(line)

    async with fake_device(serve) as port, connect_socket(HOST, port) as device:
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await device.query("WAIT?")
        with pytest.raises(ConnectionAbortedError, match="cancelled"):
            await device.query("*OPC?")
        await device.write("OUTPut OFF")
        assert [await received.get(), await received.get()] == [b"WAIT?\n", b"OUTPut OFF\n"]


async def test_cancelled_long_answer() -> None:
    """A device that can't receive anything until it has sent its answer."""
    received: list[bytes] = []

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        while line := await reader.readline():
            received.append(line)
            if line == b"CURVe?\n":
                await asyncio.sleep(0.1)
                writer.write(bytes(30_000_000))
                await writer.drain()
        writer.close()

    def find_tasks() -> list[asyncio.Task[object]]:
        return [task for task in asyncio.all_tasks() if "_drop_answers" in repr(task)]

    async with fake_device(serve) as port:
        async with connect_socket(HOST, port) as device:
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(0.05):
                    await device.query("CURVe?")
            await device.write("OUTPut OFF")
            assert len(find_tasks()) == 1
        assert received == [b"CURVe?\n", b"OUTPut OFF\n"]
        assert not find_tasks()


async def test_cancelled_before_its_turn(port: int) -> None:
    async with connect_socket(HOST, port) as device:
        first = asyncio.create_task(device.query("WAIT?"))
        await asyncio.sleep(0)
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await device.query("*ESE?")
        assert await first == "late"
        assert await device.query("*OPC?") == "1"


async def test_refused_connection() -> None:
    async with answering(b"") as port:
        pass
    with pytest.raises(OSError):
        async with connect_socket(HOST, port):
            pass


async def test_connect_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    async def never(host: str, port: int) -> None:
        await asyncio.sleep(10)

    monkeypatch.setattr(asyncio, "open_connection", never)
    with pytest.raises(TimeoutError, match="does not answer"):
        async with connect_socket(HOST, connect_timeout=0.01):
            pass


async def test_close_without_reader(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("lxi_client._streams._CLOSE_TIMEOUT", 0.05)

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        # It reads nothing, so what was sent never leaves the computer
        await asyncio.sleep(10)
        writer.close()

    async with fake_device(serve) as port, asyncio.timeout(1):
        async with connect_socket(HOST, port) as device:
            # Windows takes everything at once, and Linux waits for the device
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(0.05):
                    await device.write(bytes(50_000_000))


async def test_lost_device(port: int, monkeypatch: pytest.MonkeyPatch) -> None:
    """The system has to ask a silent device whether it is still there."""
    options: list[tuple[int, int, int]] = []
    monkeypatch.setattr(TransportSocket, "setsockopt", lambda _, *option: options.append(option))
    monkeypatch.delattr(socket, "TCP_USER_TIMEOUT", raising=False)
    async with connect_socket(HOST, port):
        pass
    assert (socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1) in options
    assert (socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 3) in options
