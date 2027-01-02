"""A VXI-11 client (TCP/IP Instrument Protocol 1.0)."""

import asyncio
import contextlib
import secrets
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager
from enum import IntEnum
from typing import override

from .._streams import limit_connecting
from .._termination import Termination
from ..connection import DeviceError, InstrumentConnection
from .interrupts import INTERRUPT, InterruptListener
from .rpc import Program, ProgramConnection, Results, connect_program

PORT_MAPPER = Program(100000, 2)
PORT_MAPPER_PORT = 111
GET_PORT = 3
TCP = 6
_MAX_PORT = 0xFFFF

CORE = Program(0x0607AF, 1)
# The way that the device uses to call this computer
_INTERRUPT_OVER_TCP = 0
# The flags of a call
_WAIT_FOR_LOCK = 1
_IS_END = 8
# Why a part of an answer ends
_ANSWER_IS_COMPLETE = 4

# How many milliseconds a call waits in the device. Then it is repeated, to let other calls through,
# because they can't overtake each other.
_WAIT = 1000
_CLOSE_TIMEOUT = 2
# How often to read the status while waiting for a service request, because the request or the whole
# device can get lost. The system needs 25 seconds to notice that the device is gone.
_POLL_INTERVAL = 30
# The longest part of an answer that the device may send at once
_MAX_PART = 1 << 20
# Every device accepts parts of this size
_MIN_PART = 1024
# The bit of the status byte for a service request
_REQUESTS_SERVICE = 0x40

_LOCKED_BY_OTHER = 11
_TIMEOUT = 15
_ERRORS = {
    1: "Syntax error",
    3: "The device does not have such an instrument",
    4: "The device has closed the link",
    5: "Wrong parameter",
    6: "The device can't connect to this computer, which service requests need",
    8: "The device does not support this",
    9: "The device has no capacity left",
    12: "The connection does not have the lock",
    17: "Input or output error",
    21: "Wrong address",
    23: "The call was aborted",
    29: "There is a channel for service requests already",
}


class _Procedure(IntEnum):
    CREATE_LINK = 10
    WRITE = 11
    READ = 12
    READ_STATUS_BYTE = 13
    TRIGGER = 14
    CLEAR = 15
    REMOTE = 16
    LOCAL = 17
    LOCK = 18
    UNLOCK = 19
    ENABLE_SERVICE_REQUESTS = 20
    DESTROY_LINK = 23
    CREATE_INTERRUPT_CHANNEL = 25


@asynccontextmanager
async def connect_vxi11(
    host: str,
    device: str = "inst0",
    *,
    port: int | None = None,
    write_termination: str = "\n",
    read_termination: str = "\n",
    connect_timeout: float = 10,
) -> AsyncGenerator["Vxi11Connection"]:
    """Connect to an instrument, and close the connection at the end of the block.

    Without a port, the device tells which one it uses. VXI-11 has neither encryption nor a login.

    The write termination is added to each message, and the read termination is removed from each
    answer. The protocol marks their end too, so most instruments don't need another one.

    Raises a ValueError if the read termination is empty or has its last character twice, an OSError
    if the connection is not possible, or a TimeoutError after this number of seconds.
    """
    termination = Termination(write_termination, read_termination)
    loop = asyncio.get_running_loop()
    end = loop.time() + connect_timeout
    async with AsyncExitStack() as stack:
        try:
            if port is None:
                async with limit_connecting(host, PORT_MAPPER_PORT, connect_timeout):
                    port = await _find_port(host)
            async with limit_connecting(host, port, end - loop.time()):
                program = await stack.enter_async_context(connect_program(host, port, CORE))
                connection = await stack.enter_async_context(
                    _create_link(program, device, termination)
                )
        except DeviceError as error:
            raise ConnectionRefusedError(str(error)) from None
        yield connection


async def _find_port(host: str) -> int:
    """Ask the port mapper of the device."""
    async with connect_program(host, PORT_MAPPER_PORT, PORT_MAPPER) as port_mapper:
        port = (await port_mapper.call(GET_PORT, *CORE, TCP, 0)).read_number()
    if not 0 < port <= _MAX_PORT:
        raise DeviceError("The device does not support VXI-11")
    return port


@asynccontextmanager
async def _create_link(
    program: ProgramConnection, device: str, termination: Termination
) -> AsyncGenerator["Vxi11Connection"]:
    """Open the link to one of the instruments of the device, and close it in the end."""
    # A number for the client, and that it doesn't want a lock
    numbers = (secrets.randbits(31), 0, 0)
    results = await program.call(_Procedure.CREATE_LINK, *numbers, data=device.encode("ascii"))
    if error := results.read_number():
        raise DeviceError(_describe(error))
    link = results.read_number()
    # The port to abort calls
    results.read_number()
    max_part = max(results.read_number(), _MIN_PART)
    connection = Vxi11Connection(program, link, max_part, termination)
    try:
        yield connection
    finally:
        await connection.end()
        # Otherwise, the device closes the link when it notices the end of the connection
        if not program.is_busy:
            with contextlib.suppress(OSError, DeviceError):
                async with asyncio.timeout(_CLOSE_TIMEOUT):
                    await program.call(_Procedure.DESTROY_LINK, link)


class Vxi11Connection(InstrumentConnection):
    """A connection from connect_vxi11().

    The device carries out one call after the other. So while a query waits for its answer, other
    calls such as read_status() can take a second.

    If a query is cancelled, for example by a timeout, the next message clears the device first, so
    that it can't get the old answer.
    """

    def __init__(
        self, program: ProgramConnection, link: int, max_part: int, termination: Termination
    ) -> None:
        self._program = program
        self._link = link
        self._max_part = max_part
        self._termination = termination
        self._background = program.background
        # Each message needs the link for itself until its answer has arrived
        self._exchange = asyncio.Lock()
        self._is_incomplete = False
        """Whether the last message was sent only in part, or its answer can still come."""
        self._clears = 0
        self._is_locked = False
        self._this_host, device = program.hosts
        self._interrupts = InterruptListener(device)
        self._enabling: asyncio.Task[None] | None = None
        self._polling: asyncio.Task[int] | None = None

    async def end(self) -> None:
        """Stop to wait for service requests."""
        await self._interrupts.close()

    @override
    async def write(self, message: str | bytes) -> None:
        data = self._termination.encode(message)
        await self._background.run(self._exchange, lambda: self._write(data))

    async def _write(self, data: bytes) -> None:
        await self._prepare()
        self._is_incomplete = True
        await self._send(data)
        self._is_incomplete = False

    @override
    async def query_bytes(self, message: str | bytes) -> bytes:
        return await self._get_answer(self._termination.encode(message))

    @override
    async def read_bytes(self) -> bytes:
        return await self._get_answer(b"")

    async def _get_answer(self, data: bytes) -> bytes:
        """Send the data if there is some, and return the next answer."""
        async with self._exchange:
            await self._prepare()
            self._is_incomplete = True
            await self._send(data)
            answer = await self._read_answer()
            self._is_incomplete = False
            return self._termination.remove(answer)

    @override
    async def trigger(self) -> None:
        async with self._exchange:
            await self._prepare()
            await self._run(_Procedure.TRIGGER)

    @override
    async def read_status(self) -> int:
        return (await self._run(_Procedure.READ_STATUS_BYTE)).read_number()

    @override
    async def wait_for_service_request(self) -> int:
        """Wait until the instrument wants something (SRQ), and return its status byte.

        The device needs a connection to this computer for it, on any free port. The first call
        opens it. Raises a DeviceError if that is not possible, for example because of a firewall.

        Don't call read_status() in the meantime, because this resets the bit for the request.
        """
        # If this is cancelled, the next call gets the results
        if self._enabling is None:
            self._enabling = self._background.start(self._enable_service_requests())
        try:
            await asyncio.shield(self._enabling)
        except (OSError, DeviceError):
            self._enabling = None
            raise
        while True:
            if self._polling is None:
                self._polling = self._background.start(self.read_status())
            try:
                status = await asyncio.shield(self._polling)
            except (OSError, DeviceError):
                self._polling = None
                raise
            self._polling = None
            if status & _REQUESTS_SERVICE:
                return status
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(_POLL_INTERVAL):
                    await self._interrupts.wait()

    async def _enable_service_requests(self) -> None:
        address, port = await self._interrupts.start(self._this_host)
        results = await self._program.call(
            _Procedure.CREATE_INTERRUPT_CHANNEL, address, port, *INTERRUPT, _INTERRUPT_OVER_TCP
        )
        if error := results.read_number():
            raise DeviceError(_describe(error))
        # The device sends the data with each request. Here, there is only one link to ask for.
        await self._call(_Procedure.ENABLE_SERVICE_REQUESTS, 1, data=b"SRQ")

    @override
    async def clear(self) -> None:
        self._clears += 1
        await self._run(_Procedure.CLEAR)
        self._is_incomplete = False

    @override
    async def go_to_remote(self, *, lock_panel: bool = False) -> None:
        """Disable the front panel. With VXI-11, the device decides what lock_panel would do."""
        await self._run(_Procedure.REMOTE)

    @override
    async def go_to_local(self) -> None:
        await self._run(_Procedure.LOCAL)

    @override
    @asynccontextmanager
    async def lock(self, *, max_wait: float = 10) -> AsyncGenerator[None]:
        if self._is_locked:
            raise DeviceError("The connection has this lock already")
        self._is_locked = True
        try:
            try:
                await self._acquire_lock(max_wait)
            except asyncio.CancelledError:
                # The device can still give the lock to this connection
                self._background.start(self._release_lock())
                raise
            try:
                yield
            finally:
                await asyncio.shield(self._background.start(self._release_lock()))
        finally:
            self._is_locked = False

    async def _acquire_lock(self, max_wait: float) -> None:
        loop = asyncio.get_running_loop()
        end = loop.time() + max_wait
        while True:
            milliseconds = min(max(int((end - loop.time()) * 1000), 0), _WAIT)
            error, _ = await self._call(_Procedure.LOCK, _WAIT_FOR_LOCK, milliseconds)
            if not error:
                return
            if loop.time() >= end:
                raise TimeoutError("Another client has locked the instrument")

    async def _release_lock(self) -> None:
        # The lock is gone too if the connection is lost
        with contextlib.suppress(OSError, DeviceError):
            await self._call(_Procedure.UNLOCK)

    async def _prepare(self) -> None:
        if self._is_incomplete:
            await self.clear()

    async def _send(self, data: bytes) -> None:
        clears = self._clears
        while data:
            part = data[: self._max_part]
            flags = _WAIT_FOR_LOCK | (_IS_END if len(part) == len(data) else 0)
            _, results = await self._call(_Procedure.WRITE, _WAIT, _WAIT, flags, data=part)
            data = data[results.read_number() :]
            self._check_clears(clears)

    async def _read_answer(self) -> bytes:
        clears = self._clears
        answer = bytearray()
        while True:
            _, results = await self._call(
                _Procedure.READ, _MAX_PART, _WAIT, _WAIT, _WAIT_FOR_LOCK, 0
            )
            reason = results.read_number()
            answer += results.read_bytes()
            if reason & _ANSWER_IS_COMPLETE:
                return bytes(answer)
            self._check_clears(clears)

    async def _run(self, procedure: _Procedure) -> Results:
        """Call a procedure that has only the common parameters, until it is successful."""
        clears = self._clears
        while True:
            error, results = await self._call(procedure, _WAIT_FOR_LOCK, _WAIT, _WAIT)
            if not error:
                return results
            self._check_clears(clears)

    def _check_clears(self, clears: int) -> None:
        if self._clears != clears:
            raise DeviceError("The device was cleared")

    async def _call(
        self, procedure: _Procedure, *numbers: int, data: bytes | None = None
    ) -> tuple[int, Results]:
        """Return the error and the results.

        The error is 0, or one that only means that the device needs more time.
        """
        results = await self._program.call(procedure, self._link, *numbers, data=data)
        error = results.read_number()
        if error not in (0, _LOCKED_BY_OTHER, _TIMEOUT):
            raise DeviceError(_describe(error))
        return error, results


def _describe(error: int) -> str:
    return _ERRORS.get(error, f"Error {error} of VXI-11")
