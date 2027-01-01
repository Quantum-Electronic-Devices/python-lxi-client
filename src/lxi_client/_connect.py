"""Connects to an instrument with the protocol from its VISA address."""

from contextlib import AbstractAsyncContextManager

from .addresses import Address, HislipAddress, SocketAddress, parse_address
from .connection import Connection
from .hislip import connect_hislip
from .raw_socket import connect_socket
from .tls import Tls


def connect(
    address: str | Address, *, tls: Tls | None = None, connect_timeout: float = 10
) -> AbstractAsyncContextManager[Connection]:
    """Connect to an instrument, and close the connection at the end of the block.

    The address is one such as TCPIP::192.168.1.2::hislip0::INSTR.

    With tls, the connection is encrypted or fails. Without it, this only happens if a HiSLIP
    device requires it. Its certificate has to be signed by an authority that the computer trusts
    then.

    Raises a ValueError if the address is wrong, an OSError if the connection is not possible, or a
    TimeoutError after this number of seconds.
    """
    if isinstance(address, str):
        address = parse_address(address)
    if isinstance(address, SocketAddress):
        return connect_socket(address.host, address.port, tls=tls, connect_timeout=connect_timeout)
    if isinstance(address, HislipAddress):
        return connect_hislip(
            address.host,
            address.sub_address,
            address.port,
            tls=tls,
            connect_timeout=connect_timeout,
        )
    raise NotImplementedError("VXI-11 is not supported yet")
