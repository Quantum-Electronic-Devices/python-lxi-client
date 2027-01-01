"""SCPI over a raw TCP connection: each line is a message, and each answer is a line."""

import asyncio
import re
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager
from typing import override

from ._streams import limit_connecting, open_stream
from .addresses import SCPI_PORT
from .connection import Connection, encode
from .tls import Tls

# A string, or the start of a block of binary data such as #15Hello. 1 is the number of digits in
# the length 5. Blocks without a length (#0) end at the first newline, like all other answers.
_STRING_OR_BLOCK = re.compile(rb'"[^"\n]*"|(?<![^\x00-\x20,(])#([1-9])')


@asynccontextmanager
async def connect_socket(
    host: str, port: int = SCPI_PORT, *, tls: Tls | None = None, connect_timeout: float = 10
) -> AsyncGenerator["SocketConnection"]:
    """Connect to an instrument, and close the connection at the end of the block.

    With tls, the connection is encrypted. Devices usually have another port for it.

    Raises an OSError if this is not possible, or a TimeoutError after this number of seconds.
    """
    async with AsyncExitStack() as stack:
        async with limit_connecting(host, port, connect_timeout):
            reader, writer = await stack.enter_async_context(open_stream(host, port, tls))
        yield SocketConnection(reader, writer)


class SocketConnection(Connection):
    """A connection from connect_socket().

    Nothing shows to which query an answer belongs. So if a query is cancelled, for example by a
    timeout, the connection is closed. Otherwise, the next query could get the old answer.
    """

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._reader = reader
        self._writer = writer
        self._lock = asyncio.Lock()
        self._was_cancelled = False

    @override
    async def write(self, message: str | bytes) -> None:
        async with self._lock:
            await self._send(message)

    @override
    async def query_bytes(self, message: str | bytes) -> bytes:
        async with self._lock:
            try:
                await self._send(message)
                return await self._read_answer()
            except asyncio.CancelledError:
                self._was_cancelled = True
                raise
            finally:
                if self._was_cancelled:
                    self._writer.transport.abort()

    async def _send(self, message: str | bytes) -> None:
        if self._was_cancelled:
            raise ConnectionAbortedError("The connection was closed, because a query was cancelled")
        if self._writer.is_closing():
            raise ConnectionAbortedError("The connection is closed")
        self._writer.write(encode(message))
        await self._writer.drain()

    async def _read_answer(self) -> bytes:
        answer = bytearray()
        position = 0
        try:
            while True:
                answer += await self._read_line()
                position = _find_last_block_end(answer, position)
                if position < len(answer):
                    return bytes(answer[:-1])
                # The newline belongs to the block
                answer += await self._reader.readexactly(position - len(answer))
        except asyncio.IncompleteReadError:
            self._writer.transport.abort()
            raise ConnectionResetError("The device has closed the connection") from None

    async def _read_line(self) -> bytes:
        line = bytearray()
        while True:
            try:
                return bytes(line + await self._reader.readuntil(b"\n"))
            except asyncio.LimitOverrunError as error:
                # It is longer than the buffer, which is not a problem
                line += await self._reader.readexactly(error.consumed)


def _find_last_block_end(answer: bytearray, position: int) -> int:
    """Return where the last block or string ends. This can be after the end of the answer.

    The search starts at the position.
    """
    while match := _STRING_OR_BLOCK.search(answer, position):
        position = match.end()
        if match[1]:
            digits = bytes(answer[position : position + int(match[1])])
            if digits.isdigit() and len(digits) == int(match[1]):
                position += len(digits) + int(digits)
    return position
