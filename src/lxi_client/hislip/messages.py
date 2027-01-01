"""The messages of HiSLIP and their format on the network (IVI-6.1, chapter 2)."""

import asyncio
import struct
from dataclasses import dataclass
from enum import IntEnum

_PROLOGUE = b"HS"
# Prologue, message type, control code, message parameter and payload length
_HEADER = struct.Struct("!2sBBIQ")
HEADER_SIZE = _HEADER.size


class MessageType(IntEnum):
    INITIALIZE = 0
    INITIALIZE_RESPONSE = 1
    FATAL_ERROR = 2
    ERROR = 3
    ASYNC_LOCK = 4
    ASYNC_LOCK_RESPONSE = 5
    DATA = 6
    DATA_END = 7
    DEVICE_CLEAR_COMPLETE = 8
    DEVICE_CLEAR_ACKNOWLEDGE = 9
    ASYNC_REMOTE_LOCAL_CONTROL = 10
    ASYNC_REMOTE_LOCAL_RESPONSE = 11
    TRIGGER = 12
    INTERRUPTED = 13
    ASYNC_INTERRUPTED = 14
    ASYNC_MAXIMUM_MESSAGE_SIZE = 15
    ASYNC_MAXIMUM_MESSAGE_SIZE_RESPONSE = 16
    ASYNC_INITIALIZE = 17
    ASYNC_INITIALIZE_RESPONSE = 18
    ASYNC_DEVICE_CLEAR = 19
    ASYNC_SERVICE_REQUEST = 20
    ASYNC_STATUS_QUERY = 21
    ASYNC_STATUS_RESPONSE = 22
    ASYNC_DEVICE_CLEAR_ACKNOWLEDGE = 23


@dataclass(frozen=True)
class Message:
    """One message in either direction."""

    type: int
    """A MessageType, or a number that this library does not know."""
    control_code: int = 0
    parameter: int = 0
    payload: bytes = b""

    def __bytes__(self) -> bytes:
        header = _HEADER.pack(
            _PROLOGUE, self.type, self.control_code, self.parameter, len(self.payload)
        )
        return header + self.payload

    @property
    def text(self) -> str:
        """What an error says."""
        return self.payload.decode("latin-1") or f"error {self.control_code}"


class Channel:
    """One of the two TCP connections to the device."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._reader = reader
        self._writer = writer

    def write(self, message: Message) -> None:
        """Send a message as a whole, even if the task that calls this is cancelled later."""
        self._writer.write(bytes(message))

    async def drain(self) -> None:
        """Wait until the device has received enough of what was sent."""
        await self._writer.drain()

    async def receive(self) -> Message:
        """Return the next message. Raises a ConnectionError if there are no more.

        If this is cancelled, the channel can't be used any more.
        """
        try:
            header = await self._reader.readexactly(HEADER_SIZE)
            prologue, type_number, control_code, parameter, size = _HEADER.unpack(header)
            if prologue != _PROLOGUE:
                raise ConnectionAbortedError("The device does not use HiSLIP")
            payload = await self._reader.readexactly(size)
        except asyncio.IncompleteReadError:
            raise ConnectionResetError("The device has closed the connection") from None
        message = Message(type_number, control_code, parameter, payload)
        if message.type == MessageType.FATAL_ERROR:
            raise ConnectionResetError(f"The device has closed the connection: {message.text}")
        return message

    async def ask(self, message: Message, answer_type: MessageType) -> Message:
        """Send a message and return its answer. Only for a channel that nobody else reads."""
        self.write(message)
        answer = await self.receive()
        if answer.type == MessageType.ERROR:
            raise ConnectionRefusedError(f"The device refuses the connection: {answer.text}")
        if answer.type != answer_type:
            raise ConnectionAbortedError(f"The device sent message {answer.type} too early")
        return answer

    def abort(self) -> None:
        """Close the connection at once."""
        self._writer.transport.abort()
