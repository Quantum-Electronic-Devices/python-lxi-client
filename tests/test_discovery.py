import asyncio
import sys
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import ifaddr
import pytest
from ifaddr import IP, Adapter
from lxi_host.discovery import Announcement, Service, identity_entries
from lxi_host.scpi import Instrument
from lxi_host.vxi11 import Vxi11Server
from servers import HOST, running
from zeroconf import (  # type: ignore[attr-defined]  # some are missing in __all__
    DNSOutgoing,
    DNSPointer,
    IPVersion,
)
from zeroconf.asyncio import AsyncZeroconf
from zeroconf.const import _CLASS_IN, _FLAGS_AA, _FLAGS_QR_RESPONSE, _TYPE_PTR

from lxi_client import HislipAddress, SocketAddress, Vxi11Address
from lxi_client.discovery import FoundDevice, discover, discover_vxi11
from lxi_client.discovery.mdns import _find_interfaces
from lxi_client.discovery.vxi11 import _find_networks, _Search

# Everything stays inside this computer. Each device has its own loopback address, because answers
# sent to a shared address reach only one of the devices.
CLIENT = ["127.0.0.1"]
ENTRIES = identity_entries("Maker", "Model 1", "42", "1.0")
LXI = Service("_lxi._tcp", 443, ENTRIES)
SERVICES = [
    LXI,
    Service("_http._tcp", 80),
    Service("_scpi-raw._tcp", 5025, ENTRIES),
    Service("_vxi-11._tcp", 111, ENTRIES),
    Service("_hislip._tcp", 4881, ENTRIES),
]


@asynccontextmanager
async def announcing(**devices: tuple[str, list[Service]]) -> AsyncGenerator[None]:
    """Announce devices by their names, with their addresses and services."""
    announcements = [
        Announcement(name, name.lower(), [address], services, [f"127.0.0.{number}"])
        for number, (name, (address, services)) in enumerate(devices.items(), 2)
    ]
    await asyncio.gather(*(device.start() for device in announcements))
    try:
        yield
    finally:
        await asyncio.gather(*(device.close() for device in announcements))


async def test_discover() -> None:
    found = {}
    async with (
        announcing(A=("192.0.2.1", SERVICES), B=("192.0.2.2", [LXI])),
        discover(2, interfaces=CLIENT) as devices,
    ):
        async for device in devices:
            found[device.name] = device
            # The other one is still returned, although the search ends in the meantime
            await asyncio.sleep(2)
    assert found["A"] == FoundDevice(
        "A",
        "a.local",
        (
            HislipAddress("192.0.2.1", port=4881),
            Vxi11Address("192.0.2.1"),
            SocketAddress("192.0.2.1", 5025),
        ),
        "Maker",
        "Model 1",
        "42",
        "1.0",
    )
    assert found["B"].addresses == ()


async def find(addresses: list[str], device_interface: str, client_interface: str) -> FoundDevice:
    """Announce a device with these addresses and search for it."""
    device = Announcement("D", "d", addresses, SERVICES[-1:], [device_interface])
    await device.start()
    try:
        async with discover(None, interfaces=[client_interface]) as devices:
            return await anext(devices)
    finally:
        await device.close()


async def test_order_of_ip_addresses() -> None:
    # Nobody can connect to fe80::1, because it comes without the network interface here
    addresses = ["fe80::1", "169.254.0.1", "2001:db8::1", "192.0.2.1"]
    device = await find(addresses, "127.0.0.5", "127.0.0.1")
    assert device.addresses == tuple(
        HislipAddress(host, port=4881) for host in ("192.0.2.1", "2001:db8::1", "169.254.0.1")
    )


@pytest.mark.skipif(sys.platform != "win32", reason="Linux has no IPv6 multicast on ::1")
async def test_discover_over_ipv6() -> None:
    device = await find(["2001:db8::1"], "::1", "::1")
    assert device.addresses == (HislipAddress("2001:db8::1", port=4881),)


def test_network_interfaces(monkeypatch: pytest.MonkeyPatch) -> None:
    def create_adapter(index: int, *addresses: str | tuple[str, int, int]) -> Adapter:
        return Adapter("", "", [IP(address, 64, "") for address in addresses], index)

    adapters = [
        create_adapter(1, "127.0.0.1", ("::1", 0, 0)),
        create_adapter(2, ("fe80::1", 0, 2), ("2001:db8::1", 0, 0), "192.0.2.1"),
    ]
    monkeypatch.setattr(ifaddr, "get_adapters", lambda: adapters)
    assert _find_interfaces() == ["127.0.0.1", 2, "192.0.2.1"]


async def test_discover_without_end() -> None:
    async with discover(None, interfaces=CLIENT) as devices:
        search = asyncio.ensure_future(anext(devices))
        await asyncio.sleep(0.1)
        await announce_ghost()
        async with announcing(C=("2001:db8::1", SERVICES[-1:])):
            device = await search
    assert device.name == "C"
    assert device.addresses == (HislipAddress("2001:db8::1", port=4881),)


async def announce_ghost() -> None:
    """Announce a device that does not answer afterwards."""
    message = DNSOutgoing(_FLAGS_QR_RESPONSE | _FLAGS_AA)
    service_type = "_lxi._tcp.local."
    pointer = DNSPointer(service_type, _TYPE_PTR, _CLASS_IN, 120, f"Ghost.{service_type}")
    message.add_answer_at_time(pointer, 0)
    async with AsyncZeroconf(["127.0.0.4"], ip_version=IPVersion.V4Only) as zeroconf:
        await zeroconf.zeroconf.async_wait_for_start()
        zeroconf.zeroconf.async_send(message)


async def test_discover_vxi11(instrument: Instrument, monkeypatch: pytest.MonkeyPatch) -> None:
    server = Vxi11Server({"inst0": instrument}, HOST, port_mapper_port=0)
    async with running(server):
        assert server.port_mapper is not None
        port = server.port_mapper.udp_port
        monkeypatch.setattr("lxi_client.discovery.vxi11.PORT_MAPPER_PORT", port)
        # The broadcast address of this network would only reach servers that listen everywhere
        monkeypatch.setattr("lxi_client.discovery.vxi11._find_networks", lambda _: [(HOST, HOST)])
        monkeypatch.setattr("lxi_client.discovery.vxi11._INTERVAL", 0.1)
        async with discover_vxi11(0.3) as devices:
            assert [device async for device in devices] == [Vxi11Address(HOST)]


async def test_no_vxi11() -> None:
    """Nobody answers, or something else."""
    search = _Search()
    search.datagram_received(b"", ("192.0.2.1", 111))
    async with discover_vxi11(0.1, interfaces=[HOST]) as devices:
        assert [device async for device in devices] == []
    assert search.found.empty()


def test_find_networks(monkeypatch: pytest.MonkeyPatch) -> None:
    ips = [IP("192.0.2.130", 25, "a"), IP(("2001:db8::1", 0, 0), 64, "a"), IP("10.1.2.3", 8, "a")]
    monkeypatch.setattr("ifaddr.get_adapters", lambda: [Adapter("a", "a", ips)])
    networks = [("192.0.2.130", "192.0.2.255"), ("10.1.2.3", "10.255.255.255")]
    assert _find_networks(None) == networks
    assert _find_networks(["10.1.2.3"]) == networks[1:]
