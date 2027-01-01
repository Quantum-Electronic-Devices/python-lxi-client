"""Connects to an instrument with the protocol from its VISA address."""

from contextlib import AbstractAsyncContextManager

from .addresses import Address, SocketAddress, parse_address
from .connection import Connection
from .raw_socket import connect_socket


def connect(
    address: str | Address, *, connect_timeout: float = 10
) -> AbstractAsyncContextManager[Connection]:
    """Connect to an instrument, and close the connection at the end of the block.

    The address is one such as TCPIP::192.168.1.2::5025::SOCKET. Raises a ValueError if it is wrong,
    an OSError if the connection is not possible, or a TimeoutError after this number of seconds.
    """
    if isinstance(address, str):
        address = parse_address(address)
    if isinstance(address, SocketAddress):
        return connect_socket(address.host, address.port, connect_timeout=connect_timeout)
    raise NotImplementedError("Only raw sockets are supported so far")
