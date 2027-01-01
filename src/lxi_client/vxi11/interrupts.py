"""The connection from the device back to the client, for service requests."""

import asyncio
import ipaddress

from .rpc import Program, read_record

INTERRUPT = Program(0x0607B1, 1)


class InterruptListener:
    """A small server that the device calls when it wants something."""

    def __init__(self, device: str) -> None:
        """Only accept connections from this IP address."""
        self._device = device
        self._server: asyncio.Server | None = None
        self._has_changed = asyncio.Event()
        self._closed_because = ""

    async def start(self, host: str) -> tuple[int, int]:
        """Listen on an IP address of this computer. Return the address and the port as numbers."""
        if self._server is None:
            server = await asyncio.start_server(self._serve, host, 0)
            if self._closed_because:
                server.close()
                raise ConnectionAbortedError(self._closed_because)
            self._server = server
        port: int = self._server.sockets[0].getsockname()[1]
        address = ipaddress.ip_address(host)
        # VXI-11 has no way to tell an IPv6 address
        return int(address) if address.version == 4 else 0, port

    async def wait(self) -> None:
        """Wait for a call from the device. Raises an OSError if there can't be one any more."""
        await self._has_changed.wait()
        if self._closed_because:
            raise ConnectionAbortedError(self._closed_because)
        self._has_changed.clear()

    async def close(self) -> None:
        self._end("The connection is closed")
        if self._server is not None:
            self._server.close()
            self._server.abort_clients()
            await self._server.wait_closed()

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            if writer.get_extra_info("peername")[0] != self._device:
                return
            while True:
                # There is only one procedure, and it has no answer
                await read_record(reader)
                self._has_changed.set()
        except (OSError, EOFError):
            self._end("The device has closed the connection for service requests")
        finally:
            writer.close()

    def _end(self, reason: str) -> None:
        self._closed_because = self._closed_because or reason
        self._has_changed.set()
