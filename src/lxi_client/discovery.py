"""Finds instruments in the network with mDNS (LXI Device Specification 1.6.2, chapter 10).

This module needs zeroconf, which comes with the extra "discovery".
"""

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import override

from zeroconf import InterfaceChoice, IPVersion, ServiceListener, Zeroconf
from zeroconf.asyncio import AsyncServiceBrowser, AsyncServiceInfo, AsyncZeroconf

from .addresses import Address, HislipAddress, SocketAddress, Vxi11Address

_LXI = "_lxi._tcp.local."
# The services of an instrument, in the order in which a program should prefer them
_PROTOCOLS: dict[str, Callable[[str, int], Address]] = {
    "_hislip._tcp.local.": lambda host, port: HislipAddress(host, port=port),
    # The port mapper knows the port
    "_vxi-11._tcp.local.": lambda host, _: Vxi11Address(host),
    "_scpi-raw._tcp.local.": SocketAddress,
}
_TYPES = [*_PROTOCOLS, _LXI]
# How long to collect the services of an instrument, because each can come in a packet of its own
_COLLECTION_TIME = 0.5
# How many milliseconds to wait for the details of a service
_MAX_ANSWER_TIME = 1000


@dataclass(frozen=True)
class FoundDevice:
    """An instrument in the network."""

    name: str
    host: str
    """The name of the computer in the instrument, such as device.local."""
    addresses: tuple[Address, ...]
    """What connect() accepts, the best first. Empty if there is no protocol that it knows."""
    manufacturer: str
    model: str
    serial_number: str
    firmware: str


@asynccontextmanager
async def discover(
    duration: float | None = 3, *, interfaces: Sequence[str] | None = None
) -> AsyncGenerator[AsyncIterator[FoundDevice]]:
    """Search for instruments. Yields an iterator that returns each one when it is found.

    The iterator ends after this number of seconds, or never if it is None. A device can come a
    second time, with more addresses, if some of its answers are late.

    The search uses all network interfaces, or only those with these IPv4 addresses.
    """
    loop = asyncio.get_running_loop()
    end = None if duration is None else loop.time() + duration
    async with AsyncZeroconf(
        InterfaceChoice.All if interfaces is None else list(interfaces),
        ip_version=IPVersion.V4Only,
    ) as zeroconf:
        search = _Search(zeroconf.zeroconf)
        async with AsyncServiceBrowser(zeroconf.zeroconf, _TYPES, listener=search):
            yield search.iterate(end)


class _Search(ServiceListener):
    """Collects the services of each device."""

    def __init__(self, zeroconf: Zeroconf) -> None:
        self._zeroconf = zeroconf
        self._loop = asyncio.get_running_loop()
        self._services: dict[str, set[str]] = {}
        """The types of the services by the name of the device."""
        self._queue: asyncio.Queue[tuple[str, float]] = asyncio.Queue()
        """The names of the devices with news, and when to look at them."""
        self._queued: set[str] = set()

    @override
    def add_service(self, zc: Zeroconf, type_: str, name: str) -> None:
        # All services of a device have its name
        name = name.removesuffix(f".{type_}")
        self._services.setdefault(name, set()).add(type_)
        if name not in self._queued:
            self._queued.add(name)
            self._queue.put_nowait((name, self._loop.time() + _COLLECTION_TIME))

    @override
    def update_service(self, zc: Zeroconf, type_: str, name: str) -> None:
        """The details are looked up later."""

    @override
    def remove_service(self, zc: Zeroconf, type_: str, name: str) -> None:
        """The device can have been returned already."""

    async def iterate(self, end: float | None) -> AsyncGenerator[FoundDevice]:
        while True:
            try:
                # Devices that are known at the end are still returned
                async with asyncio.timeout_at(end):
                    device = await self._find_next()
            except TimeoutError:
                return
            yield device

    async def _find_next(self) -> FoundDevice:
        while True:
            name, time = await self._queue.get()
            if (delay := time - self._loop.time()) > 0:
                await asyncio.sleep(delay)
            self._queued.discard(name)
            if device := await self._describe(name):
                return device

    async def _describe(self, name: str) -> FoundDevice | None:
        """Return None if the device does not answer any more."""
        services: dict[str, AsyncServiceInfo] = {}
        for service_type in _TYPES:
            if service_type in self._services[name]:
                info = AsyncServiceInfo(service_type, f"{name}.{service_type}")
                if await info.async_request(self._zeroconf, _MAX_ANSWER_TIME):
                    services[service_type] = info
        if not services:
            return None
        addresses: list[Address] = []
        entries: dict[str, str] = {}
        for service_type, info in services.items():
            if create := _PROTOCOLS.get(service_type):
                addresses.append(create(_get_ip_address(info), info.port or 0))
            entries |= {key: value or "" for key, value in info.decoded_properties.items()}
        return FoundDevice(
            name,
            (info.server or "").removesuffix("."),
            tuple(addresses),
            *(
                entries.get(key, "")
                for key in ("Manufacturer", "Model", "SerialNumber", "FirmwareVersion")
            ),
        )


def _get_ip_address(info: AsyncServiceInfo) -> str:
    """Names such as device.local don't work on every computer, so use the IP address."""
    addresses = info.parsed_scoped_addresses(IPVersion.V4Only) or info.parsed_scoped_addresses()
    return addresses[0]
