"""What the connections of all protocols have in common."""

from abc import ABC, abstractmethod


class DeviceError(Exception):
    """The device refuses what the program wants. The connection can still be used."""


class Connection(ABC):
    """A connection to an instrument.

    Several tasks can use it at the same time. Their messages wait for each other, so that each
    query gets its own answer.

    All methods raise an OSError if the connection is lost. It stays closed then. asyncio.timeout()
    limits how long they wait.
    """

    @abstractmethod
    async def write(self, message: str | bytes) -> None:
        """Send a message that has no answer. The newline at its end is added."""

    @abstractmethod
    async def query_bytes(self, message: str | bytes) -> bytes:
        """Send a message and return its answer, without the newline at the end."""

    async def query(self, message: str | bytes) -> str:
        """Send a message and return its answer, without the white space around it."""
        return (await self.query_bytes(message)).decode("latin-1").strip()


def encode(message: str | bytes) -> bytes:
    """Return what to send for a message."""
    if isinstance(message, str):
        message = message.rstrip("\r\n").encode("latin-1")
    return message + b"\n"
