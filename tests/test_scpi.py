import math
from collections.abc import AsyncIterator

import pytest
from lxi_host.scpi import Instrument, TcpServer, add_format_commands
from servers import HOST, running

from lxi_client import Connection, ErrorEntry, ScpiError, connect_socket, create_block
from lxi_client.scpi import parse_block, parse_error, parse_number

NUMBERS = [1.5, -2, 1e-3, math.inf]


@pytest.fixture
async def device(instrument: Instrument) -> AsyncIterator[Connection]:
    add_format_commands(instrument)
    async with (
        running(TcpServer(instrument, HOST, 0)) as port,
        connect_socket(HOST, port) as device,
    ):
        yield device


async def test_number(device: Connection) -> None:
    await device.write("*ESE 5")
    assert await device.query_number("*ESE?") == 5


@pytest.mark.parametrize(
    ("text", "number"),
    [
        ("+1.50E-03", 0.0015),
        ("#H1f", 31),
        ("#Q17", 15),
        ("#B101", 5),
        ("9.9E+37", math.inf),
        ("-9.900000E37", -math.inf),
        ("NINF", -math.inf),
    ],
)
def test_parse_number(text: str, number: float) -> None:
    assert parse_number(text) == number


def test_not_a_number() -> None:
    assert math.isnan(parse_number("9.91E37"))
    with pytest.raises(ValueError):
        parse_number("ON")


@pytest.mark.parametrize(
    ("command", "data_format"),
    [
        ("FORMat ASCii", None),
        ("FORMat REAL,64", ">d"),
        ("FORMat REAL,32;:FORMat:BORDer SWAPped", "<f"),
    ],
)
async def test_numbers(device: Connection, command: str, data_format: str | None) -> None:
    await device.write(command)
    assert await device.query_numbers("TRACe?", data_format) == pytest.approx(NUMBERS)


async def test_numbers_with_wrong_format(device: Connection) -> None:
    await device.write("FORMat REAL,32")
    with pytest.raises(ValueError, match="does not have the format >3d"):
        await device.query_numbers("TRACe?", ">3d")


async def test_block(device: Connection) -> None:
    data = bytes(range(256))
    assert await device.query_block(b"ECHO:DATA? " + create_block(data)) == data


def test_block_without_length() -> None:
    assert parse_block(b"#0a\nb") == b"a\nb"


@pytest.mark.parametrize("answer", [b"", b"1", b"#", b"#x", b"#3", b"#15Hell", b"#15Hello!"])
def test_wrong_block(answer: bytes) -> None:
    with pytest.raises(ValueError, match="not a block"):
        parse_block(answer)


def test_block_is_too_long(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("lxi_client.scpi._MAX_BLOCK_LENGTH", 3)
    with pytest.raises(ValueError):
        create_block(b"1234")


async def test_check_errors(device: Connection) -> None:
    await device.check_errors()
    await device.write("WRONG")
    await device.write("*ESE 1000")
    with pytest.raises(ScpiError, match="-113, .*; -222, ") as caught:
        await device.check_errors()
    assert [error.code for error in caught.value.errors] == [-113, -222]
    await device.check_errors()


@pytest.mark.parametrize(
    ("answer", "error"),
    [
        ('-100, "Say ""please"", or not"', ErrorEntry(-100, 'Say "please", or not')),
        ('+0,"No error"', ErrorEntry(0, "No error")),
        ("0", ErrorEntry(0, "")),
    ],
)
def test_parse_error(answer: str, error: ErrorEntry) -> None:
    assert parse_error(answer) == error


def test_wrong_error() -> None:
    with pytest.raises(ValueError, match="not an entry"):
        parse_error("No error")
