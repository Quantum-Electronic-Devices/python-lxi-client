"""What the connections of all protocols have in common."""

from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager

from .scpi import ErrorEntry, parse_block, parse_error, parse_number, parse_numbers


class DeviceError(Exception):
    """The device refuses what the program wants. The connection can still be used."""


class ScpiError(DeviceError):
    """There were errors in the error queue of the instrument."""

    def __init__(self, errors: list[ErrorEntry]) -> None:
        super().__init__("; ".join(f"{error.code}, {error.text}" for error in errors))
        self.errors = errors
        """The oldest comes first."""


class Connection(ABC):
    """A connection to an instrument.

    Several tasks can use it at the same time. Their messages wait for each other, so that each
    query gets its own answer.

    All methods raise an OSError if the connection is lost. It stays closed then. asyncio.timeout()
    limits how long they wait.

    If the device is gone without closing the connection, for example after a power cut, this is
    noticed after about 25 seconds. Systems other than Linux can need longer if a message was just
    sent. On Linux, the connection is also lost if the device doesn't read a message for so long.
    """

    @abstractmethod
    async def write(self, message: str | bytes) -> None:
        """Send a message that has no answer. The write termination is added to it."""

    @abstractmethod
    async def query_bytes(self, message: str | bytes) -> bytes:
        """Send a message and return its answer, without the read termination."""

    @abstractmethod
    async def read_bytes(self) -> bytes:
        """Wait for an answer without sending a message, and return it without the read termination.

        It is for the answer to a message from write(), and for instruments that send data on their
        own. Each answer has to be read before the next query, which could get it otherwise.
        """

    async def read(self) -> str:
        """Do the same as read_bytes(), but return text without the white space around it."""
        return _decode(await self.read_bytes())

    async def query(self, message: str | bytes) -> str:
        """Send a message and return its answer, without the white space around it."""
        return _decode(await self.query_bytes(message))

    async def query_number(self, message: str | bytes) -> float:
        """Send a message and return the number in its answer.

        SCPI has special numbers for infinity and for "not a number". They become math.inf and
        math.nan. Raises a ValueError if the answer is not a number.
        """
        return parse_number(await self.query(message))

    async def query_numbers(
        self, message: str | bytes, data_format: str | None = None
    ) -> list[float]:
        """Send a message and return the numbers in its answer.

        Without a data format, they are text with commas in between. Otherwise, they are a block of
        binary data, and the format is the one of a single number in the module struct:

        - ">f" for FORMat REAL,32
        - ">d" for FORMat REAL,64
        - ">h" for FORMat INTeger,16

        With "<" instead of ">", the low byte comes first (FORMat:BORDer SWAPped). Raises a
        ValueError if the answer has another format.
        """
        return parse_numbers(await self.query_bytes(message), data_format)

    async def query_block(self, message: str | bytes) -> bytes:
        """Send a message and return the binary data in its answer.

        Raises a ValueError if the answer is not a block such as #15Hello.
        """
        return parse_block(await self.query_bytes(message))

    async def check_errors(self) -> None:
        """Empty the error queue of the instrument. Raises a ScpiError if there was an error.

        Commands don't have an answer, so this is how to find out that one was wrong. After a
        cancelled query, the queue can have the error -410.
        """
        errors: list[ErrorEntry] = []
        while (error := parse_error(await self.query("SYSTem:ERRor?"))).code != 0:
            errors.append(error)
        if errors:
            raise ScpiError(errors)


class InstrumentConnection(Connection):
    """A connection with HiSLIP or VXI-11, which can do more than send messages.

    With the exception of trigger(), these calls don't wait for the end of a query that is running.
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


def _decode(answer: bytes) -> str:
    return answer.decode("latin-1").strip()
