"""Finds instruments in the network with mDNS (LXI Device Specification 1.6.2, chapter 10).

This module needs ifaddr and zeroconf, which come with the extra "discovery".
"""

import asyncio
import ipaddress
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Sequence
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from typing import override

import ifaddr
from zeroconf import DNSQuestionType, ServiceListener, Zeroconf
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
    """What connect() accepts, the best first. Empty if it can't connect to this instrument."""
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

    The search uses IPv4 and IPv6 on all network interfaces, or only those with these IP addresses.
    """
    loop = asyncio.get_running_loop()
    end = None if duration is None else loop.time() + duration
    own = _find_interfaces() if interfaces is None else interfaces
    ipv6 = [interface for interface in own if isinstance(interface, int) or ":" in interface]
    ipv4 = [interface for interface in own if interface not in ipv6]
    search = _Search()
    async with AsyncExitStack() as stack:
        # With sockets for both, macOS would not receive anything over IPv4
        for used in filter(None, (ipv4, ipv6)):
            zeroconf = await stack.enter_async_context(AsyncZeroconf(used))
            # An answer to everybody reaches all programs on this computer that use mDNS
            browser = AsyncServiceBrowser(
                zeroconf.zeroconf, _TYPES, listener=search, question_type=DNSQuestionType.QM
            )
            await stack.enter_async_context(browser)
        yield search.iterate(end)


class _Search(ServiceListener):
    """Collects the services of each device."""

    def __init__(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._services: dict[str, set[tuple[str, Zeroconf]]] = {}
        """The types of the services by the name of the device, and who has found them."""
        self._queue: asyncio.Queue[tuple[str, float]] = asyncio.Queue()
        """The names of the devices with news, and when to look at them."""
        self._queued: set[str] = set()

    @override
    def add_service(self, zc: Zeroconf, type_: str, name: str) -> None:
        # All services of a device have its name
        name = name.removesuffix(f".{type_}")
        self._services.setdefault(name, set()).add((type_, zc))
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
        infos = []
        services = sorted(self._services[name], key=lambda service: _TYPES.index(service[0]))
        for service_type, zeroconf in services:
            info = AsyncServiceInfo(service_type, f"{name}.{service_type}")
            if await info.async_request(zeroconf, _MAX_ANSWER_TIME):
                infos.append(info)
        if not infos:
            return None
        ports = {info.type: info.port or 0 for info in infos if info.type in _PROTOCOLS}
        hosts = _get_ip_addresses(infos)
        entries: dict[str, str] = {}
        for info in infos:
            entries |= {key: value or "" for key, value in info.decoded_properties.items()}
        return FoundDevice(
            name,
            (infos[0].server or "").removesuffix("."),
            tuple(_PROTOCOLS[type_](host, port) for type_, port in ports.items() for host in hosts),
            *(
                entries.get(key, "")
                for key in ("Manufacturer", "Model", "SerialNumber", "FirmwareVersion")
            ),
        )


def _find_interfaces() -> list[str | int]:
    """Return the IPv4 addresses of this computer and the numbers of the interfaces with IPv6."""
    found: list[str | int] = []
    for adapter in ifaddr.get_adapters():
        for ip in adapter.ips:
            if isinstance(ip.ip, str):
                found.append(ip.ip)
            # Linux can't send to everybody on ::1
            elif adapter.index and adapter.index not in found and ip.ip[0] != "::1":
                found.append(adapter.index)
    return found


def _get_ip_addresses(infos: Sequence[AsyncServiceInfo]) -> list[str]:
    """Return the IP addresses, because names such as device.local don't work on every computer."""
    found = {
        ipaddress.ip_address(address)
        for info in infos
        for address in info.parsed_scoped_addresses()
    }
    return [
        str(address)
        # Link-local addresses are the last resort
        for address in sorted(found, key=lambda ip: (ip.is_link_local, ip.version, ip))
        # Those of IPv6 only work together with the network interface
        if address.version == 4 or not address.is_link_local or address.scope_id
    ]
