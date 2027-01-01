import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from lxi_host.discovery import Announcement, Service, identity_entries
from zeroconf import (  # type: ignore[attr-defined]  # some are missing in __all__
    DNSOutgoing,
    DNSPointer,
    IPVersion,
)
from zeroconf.asyncio import AsyncZeroconf
from zeroconf.const import _CLASS_IN, _FLAGS_AA, _FLAGS_QR_RESPONSE, _TYPE_PTR

from lxi_client import HislipAddress, SocketAddress, Vxi11Address
from lxi_client.discovery import FoundDevice, discover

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
