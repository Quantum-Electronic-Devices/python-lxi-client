"""Finds instruments with VXI-11 by asking the port mappers of all computers in the network (LXI
VXI-11 Discovery and Identification Extended Function 1.1)."""

import asyncio
import contextlib
import ipaddress
import secrets
import struct
from collections.abc import AsyncGenerator, AsyncIterator, Sequence
from contextlib import asynccontextmanager
from typing import override

import ifaddr

from ..addresses import Vxi11Address
from ..connection import DeviceError
from ..vxi11.connection import CORE, GET_PORT, PORT_MAPPER, PORT_MAPPER_PORT, TCP
from ..vxi11.rpc import open_reply, pack_call
from ._iteration import find_end, iterate_until

# Datagrams can get lost, so ask again after this number of seconds
_INTERVAL = 1


@asynccontextmanager
async def discover_vxi11(
    duration: float | None = 3, *, interfaces: Sequence[str] | None = None
) -> AsyncGenerator[AsyncIterator[Vxi11Address]]:
    """Search for instruments with VXI-11, for example for those that are too old for mDNS.

    Yields an iterator that returns the address of each one when it answers. The name of the
    instrument in the address is always inst0. The iterator stops waiting after this number of
    seconds and ends, or never if it is None, like that of discover().

    The search uses all network interfaces, or only those with these IPv4 addresses. IPv6 has no
    broadcast, so it can't be used here.
    """
    end = find_end(duration)
    search = _Search()
    loop = asyncio.get_running_loop()
    transports: list[tuple[asyncio.DatagramTransport, str]] = []
    try:
        for address, broadcast_address in _find_networks(interfaces):
            transport, _ = await loop.create_datagram_endpoint(
                lambda: search, (address, 0), allow_broadcast=True
            )
            transports.append((transport, broadcast_address))
        asking = asyncio.create_task(search.ask(transports))
        try:
            yield iterate_until(end, search.found.get)
        finally:
            asking.cancel()
    finally:
        for transport, _ in transports:
            transport.close()


class _Search(asyncio.DatagramProtocol):
    """Receives the answers on all networks."""

    def __init__(self) -> None:
        self._call_id = secrets.randbits(32)
        self._addresses: set[str] = set()
        self.found: asyncio.Queue[Vxi11Address] = asyncio.Queue()

    async def ask(self, transports: list[tuple[asyncio.DatagramTransport, str]]) -> None:
        arguments = struct.pack("!4I", *CORE, TCP, 0)
        call = pack_call(self._call_id, PORT_MAPPER, GET_PORT, arguments)
        while True:
            for transport, broadcast_address in transports:
                transport.sendto(call, (broadcast_address, PORT_MAPPER_PORT))
            await asyncio.sleep(_INTERVAL)

    @override
    def datagram_received(self, data: bytes, addr: tuple[str | int, ...]) -> None:
        address = str(addr[0])
        # Other computers can have a port mapper too, or send anything else
        with contextlib.suppress(OSError, DeviceError):
            if open_reply(data, self._call_id).read_number() and address not in self._addresses:
                self._addresses.add(address)
                self.found.put_nowait(Vxi11Address(address))


def _find_networks(interfaces: Sequence[str] | None) -> list[tuple[str, str]]:
    """Return the own address and the one for everybody in each network."""
    networks = []
    for adapter in ifaddr.get_adapters():
        for ip in adapter.ips:
            if isinstance(ip.ip, str) and (interfaces is None or ip.ip in interfaces):
                network = ipaddress.IPv4Interface((ip.ip, ip.network_prefix)).network
                networks.append((ip.ip, str(network.broadcast_address)))
    return networks
