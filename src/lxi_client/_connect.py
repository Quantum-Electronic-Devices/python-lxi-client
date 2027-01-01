"""Connects to an instrument with the protocol from its VISA address."""

from contextlib import AbstractAsyncContextManager

from .addresses import Address, HislipAddress, SocketAddress, parse_address
from .connection import Connection
from .hislip import Login, connect_hislip
from .raw_socket import connect_socket
from .tls import Tls
from .vxi11 import connect_vxi11


def connect(
    address: str | Address,
    *,
    tls: Tls | None = None,
    login: Login | None = None,
    connect_timeout: float = 10,
) -> AbstractAsyncContextManager[Connection]:
    """Connect to an instrument, and close the connection at the end of the block.

    The address is one such as TCPIP::192.168.1.2::hislip0::INSTR.

    With tls or a login, the connection is encrypted or fails. Without them, this only happens if a
    HiSLIP device requires it. If there is no tls, the certificate of the device has to be signed by
    an authority that the computer trusts.

    Raises a ValueError if the address is wrong or its protocol has no encryption or login, an
    OSError if the connection is not possible, or a TimeoutError after this number of seconds.
    """
    if isinstance(address, str):
        address = parse_address(address)
    if login is not None and not isinstance(address, HislipAddress):
        raise ValueError("Only HiSLIP has a login with a password")
    if isinstance(address, SocketAddress):
        return connect_socket(address.host, address.port, tls=tls, connect_timeout=connect_timeout)
    if isinstance(address, HislipAddress):
        return connect_hislip(
            address.host,
            address.sub_address,
            address.port,
            tls=tls,
            login=login,
            connect_timeout=connect_timeout,
        )
    if tls is not None:
        raise ValueError("VXI-11 has no encryption")
    return connect_vxi11(address.host, address.device, connect_timeout=connect_timeout)
