"""Opens and closes TCP connections."""

import asyncio
import contextlib

_CLOSE_TIMEOUT = 2


async def open_stream(
    host: str, port: int, seconds: float
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    """Raises a TimeoutError if the device does not answer in time, or another OSError."""
    try:
        async with asyncio.timeout(seconds):
            return await asyncio.open_connection(host, port)
    except TimeoutError:
        raise TimeoutError(f"{host} does not answer on port {port}") from None


async def close_stream(writer: asyncio.StreamWriter) -> None:
    """Send what is left, but do not wait long for a device that does not read it."""
    try:
        writer.close()
        # A lost connection is closed too
        with contextlib.suppress(OSError):
            async with asyncio.timeout(_CLOSE_TIMEOUT):
                await writer.wait_closed()
    finally:
        writer.transport.abort()
