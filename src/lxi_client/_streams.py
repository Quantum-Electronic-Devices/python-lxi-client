"""Opens and closes TCP connections."""

import asyncio
import contextlib
import socket
import ssl
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from .tls import Tls, get_server_name

_CLOSE_TIMEOUT = 2
# A device that is gone is noticed after 25 seconds. Not all systems have all of these options.
_KEEPALIVE_OPTIONS = {
    "TCP_KEEPIDLE": 10,
    # The name of the first one on macOS
    "TCP_KEEPALIVE": 10,
    "TCP_KEEPINTVL": 5,
    "TCP_KEEPCNT": 3,
    # The same for a message that the device has not confirmed or does not read, in milliseconds
    "TCP_USER_TIMEOUT": 25_000,
}


@asynccontextmanager
async def limit_connecting(host: str, port: int, seconds: float) -> AsyncGenerator[None]:
    """Raise a TimeoutError with a helpful text if the block takes longer than this."""
    try:
        async with asyncio.timeout(seconds):
            yield
    except TimeoutError:
        raise TimeoutError(f"{host} does not answer on port {port}") from None


@asynccontextmanager
async def open_stream(
    host: str, port: int, tls: Tls | None = None
) -> AsyncGenerator[tuple[asyncio.StreamReader, asyncio.StreamWriter]]:
    """Connect, and close the connection at the end of the block. Raises an OSError."""
    if tls is None:
        reader, writer = await asyncio.open_connection(host, port)
    else:
        reader, writer = await asyncio.open_connection(
            host, port, ssl=tls.create_context(), server_hostname=get_server_name(host)
        )
    try:
        _enable_keepalive(writer.get_extra_info("socket"))
        if tls is not None:
            check_certificate(writer, tls)
        yield reader, writer
    finally:
        try:
            writer.close()
            # A lost connection is closed too
            with contextlib.suppress(OSError):
                # Send what is left, but do not wait long for a device that does not read it
                async with asyncio.timeout(_CLOSE_TIMEOUT):
                    await writer.wait_closed()
        finally:
            writer.transport.abort()


def _enable_keepalive(connection: socket.socket) -> None:
    """Notice a device that is gone without having closed the connection, such as after a power cut.

    Otherwise, a query without a timeout would wait for its answer forever.
    """
    connection.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    for name, value in _KEEPALIVE_OPTIONS.items():
        option = getattr(socket, name, None)
        if option is not None:
            connection.setsockopt(socket.IPPROTO_TCP, option, value)


def check_certificate(writer: asyncio.StreamWriter, tls: Tls) -> None:
    """Raises an OSError if the device has the wrong certificate."""
    connection: ssl.SSLObject = writer.get_extra_info("ssl_object")
    tls.check(connection)
