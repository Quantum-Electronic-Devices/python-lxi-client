"""VISA addresses, such as TCPIP::192.168.1.2::hislip0::INSTR (VPP-4.3, chapter 4.3.1).

An address tells where an instrument is and which protocol it uses.
"""

import re
from dataclasses import dataclass

HISLIP_PORT = 4880
SCPI_PORT = 5025

_MAX_PORT = 0xFFFF
# The number after TCPIP is the network card of the computer. The system chooses it by itself.
_ADDRESS = re.compile(
    r"TCPIP\d*::(?P<host>\[[^]]+]|[^]\[:]+)"
    r"(::(?!(INSTR|SOCKET)$)(?P<name>[^:]+))?(::(?P<kind>INSTR|SOCKET))?",
    re.ASCII | re.IGNORECASE,
)


@dataclass(frozen=True)
class HislipAddress:
    """An instrument that uses HiSLIP."""

    host: str
    """The name or the IP address. IPv6 addresses have no brackets here."""
    sub_address: str = "hislip0"
    """Selects one of the instruments of a device."""
    port: int = HISLIP_PORT


@dataclass(frozen=True)
class Vxi11Address:
    """An instrument that uses VXI-11."""

    host: str
    device: str = "inst0"
    """Selects one of the instruments of a device."""


@dataclass(frozen=True)
class SocketAddress:
    """An instrument that gets its commands over a raw TCP socket."""

    host: str
    port: int = SCPI_PORT


type Address = HislipAddress | Vxi11Address | SocketAddress


def parse_address(text: str) -> Address:
    """Read a VISA address. Raises a ValueError if it is not one for the network."""
    match = _ADDRESS.fullmatch(text.strip())
    if match is None:
        raise ValueError(f"{text!r} is not a VISA address such as TCPIP::192.168.1.2::INSTR")
    host = match["host"].strip("[]")
    if "@" in host:
        # The part before it is the name of a password that the VISA library has stored
        raise ValueError("Give the login to connect() and not in the address")
    name = match["name"]
    if (match["kind"] or "").upper() == "SOCKET":
        if name is None:
            raise ValueError("The address of a socket needs a port")
        return SocketAddress(host, _parse_port(name))
    if name is None:
        return Vxi11Address(host)
    if name.lower().startswith("hislip"):
        sub_address, comma, port = name.partition(",")
        return HislipAddress(host, sub_address, _parse_port(port) if comma else HISLIP_PORT)
    return Vxi11Address(host, name)


def _parse_port(text: str) -> int:
    if not re.fullmatch("[0-9]+", text) or not 0 < int(text) <= _MAX_PORT:
        raise ValueError(f"{text!r} is not a port")
    return int(text)
