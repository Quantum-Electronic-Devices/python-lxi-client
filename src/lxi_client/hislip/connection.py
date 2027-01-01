"""A HiSLIP client."""

import asyncio
import logging
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager
from typing import override

from .._streams import limit_connecting, open_stream
from ..addresses import HISLIP_PORT
from ..connection import Connection, DeviceError, encode
from .messages import HEADER_SIZE, Channel, Message, MessageType

# Major and minor version
_PROTOCOL_VERSION = 0x0200
# Two letters for the manufacturer of the client. These belong to nobody.
_VENDOR = int.from_bytes(b"XX")
# The control code of InitializeResponse
_PREFERS_OVERLAPPED = 1
_ENCRYPTION_IS_REQUIRED = 0b110

_FIRST_ID = 0xFFFFFF00
# Stands for the last message before the first one
_BEFORE_FIRST_ID = _FIRST_ID - 2
# The device may use it for all parts of an answer but the last one
_UNKNOWN_ID = 0xFFFFFFFF
# The longest part of an answer that the device may send at once
_MAX_PART = 1 << 20

_logger = logging.getLogger(__name__)


@asynccontextmanager
async def connect_hislip(
    host: str,
    sub_address: str = "hislip0",
    port: int = HISLIP_PORT,
    *,
    connect_timeout: float = 10,
) -> AsyncGenerator["HislipConnection"]:
    """Connect to an instrument, and close the connection at the end of the block.

    Raises an OSError if this is not possible, or a TimeoutError after this number of seconds.
    """
    async with AsyncExitStack() as stack:
        async with limit_connecting(host, port, connect_timeout):
            synchronous = Channel(*await stack.enter_async_context(open_stream(host, port)))
            message = Message(
                MessageType.INITIALIZE,
                parameter=_PROTOCOL_VERSION << 16 | _VENDOR,
                payload=sub_address.encode("ascii"),
            )
            response = await synchronous.ask(message, MessageType.INITIALIZE_RESPONSE)
            if response.control_code & _ENCRYPTION_IS_REQUIRED:
                raise NotImplementedError("The device requires encryption")
            if response.control_code & _PREFERS_OVERLAPPED:
                raise NotImplementedError("The device requires the overlapped mode")
            session = response.parameter & 0xFFFF
            asynchronous = Channel(*await stack.enter_async_context(open_stream(host, port)))
            await asynchronous.ask(
                Message(MessageType.ASYNC_INITIALIZE, parameter=session),
                MessageType.ASYNC_INITIALIZE_RESPONSE,
            )
            response = await asynchronous.ask(
                Message(
                    MessageType.ASYNC_MAXIMUM_MESSAGE_SIZE, payload=_MAX_PART.to_bytes(8, "big")
                ),
                MessageType.ASYNC_MAXIMUM_MESSAGE_SIZE_RESPONSE,
            )
        # Whether the size includes the header is not clear, so assume the worse case
        max_part = max(int.from_bytes(response.payload, "big") - HEADER_SIZE, 1)
        connection = HislipConnection(synchronous, asynchronous, max_part)
        async with connection.run():
            yield connection


class HislipConnection(Connection):
    """A connection from connect_hislip().

    If a query is cancelled, for example by a timeout, its answer is dropped when it arrives. The
    device reports that as the error -410, "Query INTERRUPTED".
    """

    # A task reads each of the channels. So answers that nobody waits for any more don't get in the
    # way, and a lost connection is noticed at once.

    def __init__(self, synchronous: Channel, asynchronous: Channel, max_part: int) -> None:
        self._synchronous = synchronous
        self._asynchronous = asynchronous
        self._max_part = max_part
        self._closed_because = ""
        """Empty while the connection is open."""

        # Each message needs the channel for itself until its answer has arrived
        self._exchange = asyncio.Lock()
        self._next_id = _FIRST_ID
        self._last_id = _BEFORE_FIRST_ID
        self._answer: asyncio.Future[bytes] | None = None
        self._answer_parts = bytearray()
        self._has_new_answer = False
        """Whether the device doesn't know yet that the last answer has arrived."""

        # If the device has dropped an answer, it says so on both channels
        self._interruptions = 0
        """How many of these messages are missing on the asynchronous channel."""
        self._may_send = asyncio.Event()
        self._may_send.set()

    @asynccontextmanager
    async def run(self) -> AsyncGenerator[None]:
        """Receive messages until the end of the block."""
        tasks = [
            asyncio.create_task(self._receive_from(self._synchronous)),
            asyncio.create_task(self._receive_from(self._asynchronous)),
        ]
        try:
            yield
        finally:
            self._end("The connection is closed")
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    @override
    async def write(self, message: str | bytes) -> None:
        async with self._exchange:
            await self._send(encode(message))
            await self._synchronous.drain()

    @override
    async def query_bytes(self, message: str | bytes) -> bytes:
        async with self._exchange:
            await self._send(encode(message))
            self._answer = asyncio.get_running_loop().create_future()
            try:
                answer = await self._answer
            finally:
                self._answer = None
            self._has_new_answer = True
            return answer.removesuffix(b"\n")

    async def _send(self, data: bytes) -> None:
        """Send the whole message. Nothing is sent if this is cancelled."""
        self._check_open()
        await self._may_send.wait()
        self._check_open()
        self._answer_parts.clear()
        while True:
            part, data = data[: self._max_part], data[self._max_part :]
            self._last_id = self._next_id
            self._next_id = (self._next_id + 2) & 0xFFFFFFFF
            message_type = MessageType.DATA if data else MessageType.DATA_END
            self._synchronous.write(
                Message(message_type, self._take_delivered(), self._last_id, part)
            )
            if not data:
                return

    def _take_delivered(self) -> int:
        """Return 1 once after each answer. It tells the device that the answer has arrived."""
        delivered, self._has_new_answer = self._has_new_answer, False
        return int(delivered)

    def _check_open(self) -> None:
        if self._closed_because:
            raise ConnectionAbortedError(self._closed_because)

    async def _receive_from(self, channel: Channel) -> None:
        try:
            while True:
                self._handle(await channel.receive())
        except OSError as error:
            self._end(str(error))
            self._synchronous.abort()
            self._asynchronous.abort()

    def _handle(self, message: Message) -> None:
        match message.type:
            case MessageType.DATA | MessageType.DATA_END:
                self._receive_answer(message)
            case MessageType.INTERRUPTED:
                self._answer_parts.clear()
                self._count_interruption(1)
            case MessageType.ASYNC_INTERRUPTED:
                self._count_interruption(-1)
            case MessageType.ERROR if self._answer is not None and not self._answer.done():
                self._answer.set_exception(DeviceError(message.text))
            case MessageType.ERROR:
                _logger.warning("The device reports an error: %s", message.text)
            case _:
                _logger.warning("The device sent an unknown message of type %s", message.type)

    def _receive_answer(self, message: Message) -> None:
        is_end = message.type == MessageType.DATA_END
        if message.parameter != self._last_id and (is_end or message.parameter != _UNKNOWN_ID):
            # It belongs to a query that was cancelled
            self._answer_parts.clear()
            return
        self._answer_parts += message.payload
        if is_end:
            if self._answer is not None and not self._answer.done():
                self._answer.set_result(bytes(self._answer_parts))
            self._answer_parts.clear()

    def _count_interruption(self, difference: int) -> None:
        self._interruptions += difference
        if self._interruptions > 0:
            self._may_send.clear()
        else:
            self._may_send.set()

    def _end(self, reason: str) -> None:
        """Let everyone know who waits for something."""
        self._closed_because = self._closed_because or reason
        self._may_send.set()
        if self._answer is not None and not self._answer.done():
            self._answer.set_exception(ConnectionAbortedError(reason))
