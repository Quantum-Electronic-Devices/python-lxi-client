"""An asyncio client for LXI instruments."""

from ._connect import connect
from .addresses import Address, HislipAddress, SocketAddress, Vxi11Address, parse_address
from .connection import Connection, DeviceError, InstrumentConnection
from .hislip import HislipConnection, Login, LoginError, connect_hislip
from .raw_socket import SocketConnection, connect_socket
from .tls import Tls

__all__ = [
    "Address",
    "Connection",
    "DeviceError",
    "HislipAddress",
    "HislipConnection",
    "InstrumentConnection",
    "Login",
    "LoginError",
    "SocketAddress",
    "SocketConnection",
    "Tls",
    "Vxi11Address",
    "connect",
    "connect_hislip",
    "connect_socket",
    "parse_address",
]
