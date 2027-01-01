"""A client for the remote procedure calls of ONC RPC, which VXI-11 uses (RFC 5531 and 4506)."""

import asyncio
import itertools
import struct
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import NamedTuple

from .._background import Background
from .._streams import open_stream
from ..connection import DeviceError

_RPC_VERSION = 2
_IS_REPLY = 1
# This bit of the length marks the last part of a message
_IS_LAST = 1 << 31
_MAX_LENGTH = 1 << 24


class Program(NamedTuple):
    """A group of procedures."""

    number: int
    version: int


class Results:
    """Reads what a procedure returns, one value after the other."""

    def __init__(self, data: bytes) -> None:
        self._data = data

    def read_number(self) -> int:
        return int.from_bytes(self._take(4), "big")

    def read_bytes(self) -> bytes:
        length = self.read_number()
        data = self._take(length)
        self._take(-length % 4)
        return data

    def _take(self, size: int) -> bytes:
        if size > len(self._data):
            raise DeviceError("The device has sent an answer that is too short")
        data, self._data = self._data[:size], self._data[size:]
        return data


@asynccontextmanager
async def connect_program(
    host: str, port: int, program: Program
) -> AsyncGenerator["ProgramConnection"]:
    """Connect, and close the connection at the end of the block. Raises an OSError."""
    async with Background() as background, open_stream(host, port) as (reader, writer):
        yield ProgramConnection(reader, writer, program, background)


class ProgramConnection:
    """Calls procedures one after the other."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        program: Program,
        background: Background,
    ) -> None:
        self._reader = reader
        self._writer = writer
        self._program = program
        self.background = background
        """For everything that uses this connection."""
        self._ids = itertools.count(1)
        self._lock = asyncio.Lock()

    @property
    def is_busy(self) -> bool:
        return self._lock.locked()

    @property
    def hosts(self) -> tuple[str, str]:
        """The IP addresses of this computer and of the device."""
        this_host: str = self._writer.get_extra_info("sockname")[0]
        device: str = self._writer.get_extra_info("peername")[0]
        return this_host, device

    async def call(self, procedure: int, *numbers: int, data: bytes | None = None) -> Results:
        """Call a procedure with the numbers and the data.

        If this is cancelled, the call still runs to its end, and the next one waits for it. Raises
        an OSError if the connection is lost, or a DeviceError if there is no such procedure.
        """
        arguments = struct.pack(f"!{len(numbers)}I", *numbers)
        if data is not None:
            arguments += struct.pack("!I", len(data)) + data + bytes(-len(data) % 4)
        return await self.background.run(self._lock, lambda: self._call(procedure, arguments))

    async def _call(self, procedure: int, arguments: bytes) -> Results:
        if self._writer.is_closing():
            raise ConnectionAbortedError("The connection is closed")
        call_id = next(self._ids) & 0xFFFFFFFF
        call = pack_call(call_id, self._program, procedure, arguments)
        try:
            self._writer.write(struct.pack("!I", _IS_LAST | len(call)) + call)
            await self._writer.drain()
            return open_reply(await read_record(self._reader), call_id)
        except asyncio.IncompleteReadError:
            if self._writer.is_closing():
                raise ConnectionAbortedError("The connection is closed") from None
            self._writer.transport.abort()
            raise ConnectionResetError("The device has closed the connection") from None
        except OSError:
            self._writer.transport.abort()
            raise


def pack_call(call_id: int, program: Program, procedure: int, arguments: bytes) -> bytes:
    # The zeros mean that this is a call, and at the end that there is no login
    header = struct.pack("!10I", call_id, 0, _RPC_VERSION, *program, procedure, 0, 0, 0, 0)
    return header + arguments


def open_reply(reply: bytes, call_id: int) -> Results:
    """Return the results of a call. Raises a DeviceError if there are none."""
    results = Results(reply)
    if (results.read_number(), results.read_number()) != (call_id, _IS_REPLY):
        raise ConnectionAbortedError("The device has answered something else")
    if results.read_number() != 0:
        raise DeviceError("The device refuses the call")
    # Nothing is known about the identity of the device
    results.read_number()
    results.read_bytes()
    if results.read_number() != 0:
        raise DeviceError("The device does not support this")
    return results


async def read_record(reader: asyncio.StreamReader) -> bytes:
    """Return the next message of a connection. It can have several parts."""
    record = bytearray()
    is_last = False
    while not is_last:
        header = int.from_bytes(await reader.readexactly(4), "big")
        is_last = bool(header & _IS_LAST)
        length = header & ~_IS_LAST
        if len(record) + length > _MAX_LENGTH:
            raise ConnectionAbortedError("The device has sent a message that is too long")
        record += await reader.readexactly(length)
    return bytes(record)
