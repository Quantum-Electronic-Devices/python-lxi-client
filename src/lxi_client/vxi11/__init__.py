"""VXI-11, the older protocol for instruments in the network."""

from .connection import Vxi11Connection, connect_vxi11

__all__ = ["Vxi11Connection", "connect_vxi11"]
