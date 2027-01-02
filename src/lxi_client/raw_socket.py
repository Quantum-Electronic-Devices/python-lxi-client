"""SCPI over a raw TCP connection: each line is a message, and each answer is a line."""

import asyncio
import contextlib
import re
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager
from typing import override

from ._background import Background
from ._streams import limit_connecting, open_stream
from ._termination import Termination
from .addresses import SCPI_PORT
from .connection import Connection
from .tls import Tls

# A string, or the start of a block of binary data such as #15Hello. 1 is the number of digits in
# the length 5. Blocks without a length (#0) end like all other answers.
_STRING_OR_BLOCK = re.compile(rb'"[^"]*"|(?<![^\x00-\x20,(])#([1-9])')

# How many bytes of an old answer to keep in memory until they are dropped
_MAX_PART = 1 << 16
# How long a device may need at the end to receive a command that came after a cancelled query
_DELIVERY_TIMEOUT = 2


@asynccontextmanager
async def connect_socket(
    host: str,
    port: int = SCPI_PORT,
    *,
    tls: Tls | None = None,
    write_termination: str = "\n",
    read_termination: str = "\n",
    connect_timeout: float = 10,
) -> AsyncGenerator["SocketConnection"]:
    """Connect to an instrument, and close the connection at the end of the block.

    With tls, the connection is encrypted. Devices usually have another port for it.

    The write termination is added to each message, and the read termination is removed from each
    answer. Its last character ends the answer, so if it is CR LF, the answer can also end with LF.

    Raises a ValueError if the read termination is empty or has its last character twice, an OSError
    if the connection is not possible, or a TimeoutError after this number of seconds.
    """
    termination = Termination(write_termination, read_termination)
    async with AsyncExitStack() as stack:
        async with limit_connecting(host, port, connect_timeout):
            # It waits for its task, which ends when the stream is closed
            background = await stack.enter_async_context(Background())
            reader, writer = await stack.enter_async_context(open_stream(host, port, tls))
        connection = SocketConnection(reader, writer, background, termination)
        try:
            yield connection
        finally:
            await connection.end()


class SocketConnection(Connection):
    """A connection from connect_socket().

    Nothing shows to which query an answer belongs. So after a query was cancelled, for example by a
    timeout, all other queries raise an OSError, because they could get the old answer. Messages
    without an answer can still be sent, for example to switch an output off. The end of the block
    then waits up to 2 seconds for the device to receive them.
    """

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        background: Background,
        termination: Termination,
    ) -> None:
        self._reader = reader
        self._writer = writer
        self._background = background
        self._termination = termination
        self._lock = asyncio.Lock()
        self._dropping: asyncio.Task[None] | None = None
        """Drops all answers after a query was cancelled."""
        self._is_delivering = False
        """Whether a command was sent since then."""

    async def end(self) -> None:
        """Let the device receive the last command, even if it is still sending an old answer.

        If the connection was closed immediately, the device could lose the command.
        """
        if self._dropping is None or not self._is_delivering:
            return
        with contextlib.suppress(OSError, TimeoutError):
            if self._writer.can_write_eof():
                # The device closes the connection when it has received everything
                self._writer.write_eof()
            async with asyncio.timeout(_DELIVERY_TIMEOUT):
                await asyncio.shield(self._dropping)

    @override
    async def write(self, message: str | bytes) -> None:
        async with self._lock:
            self._is_delivering = self._dropping is not None
            await self._send(message)

    @override
    async def query_bytes(self, message: str | bytes) -> bytes:
        return await self._exchange(message)

    @override
    async def read_bytes(self) -> bytes:
        return await self._exchange(None)

    async def _exchange(self, message: str | bytes | None) -> bytes:
        """Send the message if there is one, and return the next answer."""
        async with self._lock:
            if self._dropping is not None:
                raise ConnectionAbortedError("There are no more answers, as a query was cancelled")
            try:
                if message is not None:
                    await self._send(message)
                return await self._read_answer()
            except asyncio.CancelledError:
                self._dropping = self._background.start(self._drop_answers())
                raise

    async def _send(self, message: str | bytes) -> None:
        if self._writer.is_closing():
            raise ConnectionAbortedError("The connection is closed")
        self._writer.write(self._termination.encode(message))
        await self._writer.drain()

    async def _drop_answers(self) -> None:
        """Otherwise, the device can get stuck with a long answer and ignore all commands."""
        while await self._reader.read(_MAX_PART):
            pass
        self._writer.transport.abort()

    async def _read_answer(self) -> bytes:
        answer = bytearray()
        position = 0
        try:
            while True:
                answer += await self._read_line()
                position = _find_last_block_end(answer, position)
                if position < len(answer):
                    # The data of a block can end like the termination
                    rest = self._termination.remove(bytes(answer[position:]))
                    return bytes(answer[:position]) + rest
                # The end of the line belongs to the block
                answer += await self._reader.readexactly(position - len(answer))
        except asyncio.IncompleteReadError:
            self._writer.transport.abort()
            raise ConnectionResetError("The device has closed the connection") from None

    async def _read_line(self) -> bytes:
        line = bytearray()
        while True:
            try:
                return bytes(line + await self._reader.readuntil(self._termination.last))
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
