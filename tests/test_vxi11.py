import asyncio
import contextlib
import ipaddress
from collections.abc import AsyncGenerator, Callable, Coroutine
from contextlib import asynccontextmanager

import pytest
from lxi_host.scpi import Instrument
from lxi_host.vxi11 import Vxi11Server
from lxi_host.vxi11.rpc import (
    AcceptStatus,
    Call,
    pack_opaque,
    pack_record,
    pack_unsigned,
    read_record,
)
from servers import HOST, running

from lxi_client import (
    DeviceError,
    ScpiError,
    Tls,
    Vxi11Address,
    connect,
    connect_vxi11,
    create_block,
)
from lxi_client.vxi11.interrupts import InterruptListener

MAX_WAIT = 0.05
QUESTIONABLE = 0x08
MESSAGE_AVAILABLE = 0x10
SERVICE_REQUEST = 0x40


@pytest.fixture(autouse=True)
def _short_waits(monkeypatch: pytest.MonkeyPatch) -> None:
    """The calls have to be repeated in the tests too."""
    monkeypatch.setattr("lxi_client.vxi11.connection._WAIT", 20)


async def test_connect(instrument: Instrument, monkeypatch: pytest.MonkeyPatch) -> None:
    server = Vxi11Server({"inst0": instrument}, HOST, port_mapper_port=0)
    async with running(server):
        assert server.port_mapper is not None
        port = server.port_mapper.port
        monkeypatch.setattr("lxi_client.vxi11.connection.PORT_MAPPER_PORT", port)
        async with connect(f"TCPIP::{HOST}::INSTR") as device:
            assert await device.query("*IDN?") == "Maker,Model 1,42,1.0"
        with pytest.raises(ConnectionRefusedError, match="does not have such an instrument"):
            async with connect(Vxi11Address(HOST, "inst1")):
                pass


async def test_no_vxi11(monkeypatch: pytest.MonkeyPatch) -> None:
    async def serve(call: Call) -> bytes:
        return call.reply(pack_unsigned(0))

    async with fake_device(serve) as port:
        monkeypatch.setattr("lxi_client.vxi11.connection.PORT_MAPPER_PORT", port)
        with pytest.raises(ConnectionRefusedError, match="does not support VXI-11"):
            async with connect_vxi11(HOST):
                pass


def test_no_encryption() -> None:
    with pytest.raises(ValueError, match="encryption"):
        connect(Vxi11Address(HOST), tls=Tls())


async def test_long_messages(vxi11_port: int) -> None:
    """They have several parts, and the command takes longer than a call may wait."""
    data = bytes(range(256)) * 1000
    async with connect_vxi11(HOST, port=vxi11_port) as device:
        assert await device.query_block(b"ECHO:DATA? " + create_block(data)) == data
        assert await device.query("WAIT?") == "late"
        await device.write("WAIT?")
        await device.write("*ESE 5")
        assert await device.query("*ESE?") == "5"


async def test_several_tasks(vxi11_port: int) -> None:
    async with connect_vxi11(HOST, port=vxi11_port) as device:
        answers = await asyncio.gather(*(device.query(f"*ESE {i};*ESE?") for i in range(20)))
    assert answers == [str(i) for i in range(20)]


async def test_cancelled_query(vxi11_port: int) -> None:
    async with connect_vxi11(HOST, port=vxi11_port) as device:
        for _ in range(2):
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(0.05):
                    await device.query("WAIT?")
            assert await device.query("*ESE?") == "0"


async def test_read(vxi11_port: int) -> None:
    async with connect_vxi11(HOST, port=vxi11_port) as device:
        await device.write("WAIT?")
        assert await device.read() == "late"
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await device.read_bytes()
        assert await device.query("*ESE?") == "0"


async def test_cancelled_write(vxi11_port: int) -> None:
    """The message is sent anyway, as with the other protocols."""
    async with connect_vxi11(HOST, port=vxi11_port) as device:
        await device.write("WAIT?")
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await device.write("*ESE 5")
        assert await device.query("*ESE?") == "5"
        with pytest.raises(ScpiError, match="-410"):
            await device.check_errors()


async def test_status_and_trigger(vxi11_port: int) -> None:
    async with connect_vxi11(HOST, port=vxi11_port) as device:
        await device.write("*ESE?")
        await asyncio.sleep(0.05)
        assert await device.read_status() == MESSAGE_AVAILABLE
        query = asyncio.create_task(device.query("WAIT?"))
        await asyncio.sleep(0.05)
        await device.read_status()
        assert not query.done()
        assert await query == "late"
        await device.trigger()
        assert await device.query("STAT:QUES:COND?") == "1"
        await device.go_to_remote()
        await device.go_to_local()


async def test_clear(vxi11_port: int) -> None:
    async with connect_vxi11(HOST, port=vxi11_port) as device:
        query = asyncio.create_task(device.query("WAIT?"))
        next_query = asyncio.create_task(device.query("*ESE?"))
        await asyncio.sleep(0.05)
        await device.clear()
        with pytest.raises(DeviceError, match="cleared"):
            await query
        assert await next_query == "0"


async def test_lock(vxi11_port: int) -> None:
    async with (
        connect_vxi11(HOST, port=vxi11_port) as first,
        connect_vxi11(HOST, port=vxi11_port) as second,
    ):
        async with first.lock():
            query = asyncio.create_task(second.query("*OPC?"))
            status = asyncio.create_task(second.read_status())
            with pytest.raises(TimeoutError, match="locked"):
                async with second.lock(max_wait=MAX_WAIT):
                    pass
            with pytest.raises(DeviceError, match="already"):
                async with first.lock():
                    pass
            assert not query.done()
            assert not status.done()
        assert await query == "1"
        await status
        async with second.lock(max_wait=MAX_WAIT):
            pass


async def test_cancelled_lock(vxi11_port: int) -> None:
    async with (
        connect_vxi11(HOST, port=vxi11_port) as first,
        connect_vxi11(HOST, port=vxi11_port) as second,
    ):
        async with first.lock():
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(0.03), second.lock():
                    pass
        async with first.lock(max_wait=MAX_WAIT):
            pass


async def test_closed_connection(vxi11_port: int) -> None:
    async with connect_vxi11(HOST, port=vxi11_port) as device:
        query = asyncio.create_task(device.query("WAIT?"))
        await asyncio.sleep(0.05)
    for task in query, device.write("*CLS"):
        with pytest.raises(ConnectionAbortedError, match="is closed"):
            await task


async def test_service_requests(vxi11_port: int) -> None:
    async def ask_later() -> None:
        await asyncio.sleep(0.05)
        await device.write("*ESE?")

    async with connect_vxi11(HOST, port=vxi11_port) as device, asyncio.TaskGroup() as tasks:
        await device.write(f"*SRE {QUESTIONABLE | MESSAGE_AVAILABLE};:STAT:QUES:ENAB 1")
        # This request comes before the program waits for one. The trigger sets a bit there.
        await device.trigger()
        await asyncio.sleep(0.05)
        statuses = []
        async for status in device.service_requests():
            statuses.append(status)
            if len(statuses) == 2:
                break
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(0.05):
                    await device.wait_for_service_request()
            tasks.create_task(ask_later())
    assert statuses == [
        SERVICE_REQUEST | QUESTIONABLE,
        SERVICE_REQUEST | QUESTIONABLE | MESSAGE_AVAILABLE,
    ]


async def test_cancelled_wait_for_service_request(vxi11_port: int) -> None:
    """The device may not tell a second time what it wants."""
    async with connect_vxi11(HOST, port=vxi11_port) as device:
        await device.write(f"*SRE {QUESTIONABLE};:STAT:QUES:ENAB 1;*TRG;:WAIT?")
        status = 0
        for _ in range(50):
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(0):
                    status = await device.wait_for_service_request()
                    break
            await asyncio.sleep(0.02)
        assert status & (SERVICE_REQUEST | QUESTIONABLE) == SERVICE_REQUEST | QUESTIONABLE


async def test_service_request_at_the_end(vxi11_port: int) -> None:
    async with connect_vxi11(HOST, port=vxi11_port) as device:
        request = asyncio.create_task(device.wait_for_service_request())
        await asyncio.sleep(0.05)
    async with connect_vxi11(HOST, port=vxi11_port) as other_device:
        pass
    for task in request, device.wait_for_service_request(), other_device.wait_for_service_request():
        with pytest.raises(ConnectionAbortedError, match="is closed"):
            await task


async def test_service_requests_with_firewall() -> None:
    answers = {10: (0, 1, 0, 0), 25: (6,)}

    async def serve(call: Call) -> bytes:
        return call.reply(pack_unsigned(*answers.get(call.procedure, (0, 0))))

    async with fake_device(serve) as port, connect_vxi11(HOST, port=port) as device:
        for _ in range(2):
            with pytest.raises(DeviceError, match="can't connect to this computer"):
                await device.wait_for_service_request()


async def test_lost_service_requests() -> None:
    async def serve(call: Call) -> bytes:
        if call.procedure == 10:
            return create_link(call)
        if call.procedure == 25:
            address, port = call.arguments.unsigned(), call.arguments.unsigned()
            _, writer = await asyncio.open_connection(str(ipaddress.ip_address(address)), port)
            writer.close()
        return call.reply(pack_unsigned(0, 0))

    async with fake_device(serve) as port, connect_vxi11(HOST, port=port) as device:
        with pytest.raises(ConnectionAbortedError, match="has closed"):
            await device.wait_for_service_request()
        # Everything else still works
        assert await device.read_status() == 0


async def test_service_request_that_got_lost(monkeypatch: pytest.MonkeyPatch) -> None:
    """The device does not call this computer, and is gone in the end."""
    monkeypatch.setattr("lxi_client.vxi11.connection._POLL_INTERVAL", 0.05)
    statuses = [0, 0, SERVICE_REQUEST, 0]

    async def serve(call: Call) -> bytes | None:
        if call.procedure == 10:
            return create_link(call)
        if call.procedure == 13:
            return call.reply(pack_unsigned(0, statuses.pop(0))) if statuses else None
        return call.reply(pack_unsigned(0))

    async with fake_device(serve) as port, connect_vxi11(HOST, port=port) as device:
        assert await device.wait_for_service_request() == SERVICE_REQUEST
        with pytest.raises(ConnectionResetError):
            await device.wait_for_service_request()


async def test_wrong_status_after_service_request() -> None:
    async def serve(call: Call) -> bytes:
        return create_link(call) if call.procedure == 10 else call.reply(pack_unsigned(0))

    async with fake_device(serve) as port, connect_vxi11(HOST, port=port) as device:
        for _ in range(2):
            with pytest.raises(DeviceError, match="too short"):
                await device.wait_for_service_request()


async def test_service_request_from_stranger() -> None:
    listener = InterruptListener("192.0.2.1")
    _, port = await listener.start(HOST)
    reader, writer = await asyncio.open_connection(HOST, port)
    assert await reader.read() == b""
    writer.close()
    await listener.close()


@asynccontextmanager
async def fake_device(
    answer: Callable[[Call], Coroutine[None, None, bytes | None]],
) -> AsyncGenerator[int]:
    """Start a device that does what lxi-host never does. Yields its port.

    It closes the connection if there is no answer.
    """

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        with contextlib.suppress(OSError):
            while record := await read_record(reader, 1 << 20):
                reply = await answer(Call.from_bytes(record))
                if reply is None:
                    break
                writer.write(pack_record(reply))
        writer.close()

    server = await asyncio.start_server(serve, HOST, 0)
    try:
        yield server.sockets[0].getsockname()[1]
    finally:
        server.close()
        server.abort_clients()
        await server.wait_closed()


def create_link(call: Call) -> bytes:
    return call.reply(pack_unsigned(0, 1, 0, 0))


async def test_slow_device() -> None:
    """A device that takes the message in parts, and reports timeouts in between."""
    received = bytearray()
    answers = [(15, 0, b""), (0, 1, b"1.5"), (15, 0, b"E"), (0, 4, b"3\n")]

    async def serve(call: Call) -> bytes:
        match call.procedure:
            case 10:
                return create_link(call)
            case 11:
                for _ in range(4):
                    call.arguments.unsigned()
                data = call.arguments.opaque()
                received.extend(data[:10])
                return call.reply(pack_unsigned(0 if len(data) <= 10 else 15, len(data[:10])))
            case 12:
                error, reason, data = answers.pop(0)
                return call.reply(pack_unsigned(error, reason) + pack_opaque(data))
        return call.reply(pack_unsigned(0))

    async with fake_device(serve) as port, connect_vxi11(HOST, port=port) as device:
        assert await device.query_number("MEASure:VOLTage?") == 1500
    assert received == b"MEASure:VOLTage?\n"


async def test_termination() -> None:
    received: list[bytes] = []

    async def serve(call: Call) -> bytes:
        match call.procedure:
            case 10:
                return create_link(call)
            case 11:
                for _ in range(4):
                    call.arguments.unsigned()
                received.append(call.arguments.opaque())
                return call.reply(pack_unsigned(0, len(received[-1])))
            case 12:
                return call.reply(pack_unsigned(0, 4) + pack_opaque(b"1\r\n"))
        return call.reply(pack_unsigned(0))

    async with (
        fake_device(serve) as port,
        connect_vxi11(HOST, port=port, write_termination="\r", read_termination="\r\n") as device,
    ):
        await device.write("A")
        assert await device.query_bytes("B?") == b"1"
    assert received == [b"A\r", b"B?\r"]


@pytest.mark.parametrize(
    ("reply", "error", "text"),
    [
        (lambda call: None, ConnectionResetError, "has closed"),
        (lambda call: call.reply(b""), DeviceError, "too short"),
        (lambda call: call._replace(id=0).reply(b""), ConnectionAbortedError, "something else"),
        (lambda call: bytes(1 << 24) + b"1", ConnectionAbortedError, "too long"),
        (lambda call: pack_unsigned(call.id, 1, 1), DeviceError, "refuses"),
        (lambda call: call.reply(b"", AcceptStatus.PROCEDURE_UNAVAILABLE), DeviceError, "support"),
        (lambda call: call.reply(pack_unsigned(17, 0)), DeviceError, "Input or output error"),
        (lambda call: call.reply(pack_unsigned(99, 0)), DeviceError, "Error 99"),
    ],
)
async def test_wrong_reply(
    reply: Callable[[Call], bytes | None], error: type[Exception], text: str
) -> None:
    async def serve(call: Call) -> bytes | None:
        return create_link(call) if call.procedure == 10 else reply(call)

    async with fake_device(serve) as port, connect_vxi11(HOST, port=port) as device:
        with pytest.raises(error, match=text):
            await device.read_status()
        if issubclass(error, OSError):
            with pytest.raises(ConnectionAbortedError, match="is closed"):
                await device.read_status()
