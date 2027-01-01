"""What the connections of all protocols have in common."""

from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager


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


class InstrumentConnection(Connection):
    """A connection with HiSLIP or VXI-11, which can do more than send messages.

    These calls don't wait for a query that is running, with the exception of trigger().
    """

    @abstractmethod
    async def read_status(self) -> int:
        """Return the status byte, and reset the bit 6 in it (a serial poll)."""

    @abstractmethod
    async def wait_for_service_request(self) -> int:
        """Wait until the instrument wants something (SRQ), and return its status byte.

        The program enables the reasons for it with *SRE. A request that comes before this call is
        not lost. Only one task should wait.
        """

    async def service_requests(self) -> AsyncGenerator[int]:
        """Yield the status byte of each service request."""
        while True:
            yield await self.wait_for_service_request()

    @abstractmethod
    async def clear(self) -> None:
        """Drop everything that the instrument has not done yet, and its answers (device clear).

        A query that is running raises a DeviceError.
        """

    @abstractmethod
    def lock(self, *, max_wait: float = 10) -> AbstractAsyncContextManager[None]:
        """Keep all other clients away from the instrument until the end of the block.

        Raises a TimeoutError if another client still has the lock after this number of seconds.
        The tasks that share this connection share its lock too. Raises a DeviceError if the
        connection has the lock already.
        """

    @abstractmethod
    async def trigger(self) -> None:
        """Trigger the instrument, like *TRG. It waits for its turn."""

    @abstractmethod
    async def go_to_remote(self, *, lock_panel: bool = False) -> None:
        """Disable the front panel, and with lock_panel also its key to enable it again."""

    @abstractmethod
    async def go_to_local(self) -> None:
        """Enable the front panel."""


def encode(message: str | bytes) -> bytes:
    """Return what to send for a message."""
    if isinstance(message, str):
        message = message.rstrip("\r\n").encode("latin-1")
    return message + b"\n"
