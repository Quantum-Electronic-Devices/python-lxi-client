"""The servers that the tests connect to."""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import NamedTuple, Protocol

HOST = "127.0.0.1"


class Files(NamedTuple):
    """PEM files. The certificates are signed by the authority."""

    authority: Path
    device: Path
    device_key: Path
    client: Path
    client_key: Path


class Server(Protocol):
    """One of the servers of lxi-host."""

    @property
    def port(self) -> int: ...

    async def start(self) -> None: ...

    async def close(self) -> None: ...


@asynccontextmanager
async def running(server: Server) -> AsyncGenerator[int]:
    """Run the server until the end of the block. Yields its port."""
    await server.start()
    try:
        yield server.port
    finally:
        await server.close()
