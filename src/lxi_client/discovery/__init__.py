"""Finds instruments in the network. This needs the extra "discovery"."""

from .mdns import FoundDevice, discover
from .vxi11 import discover_vxi11

__all__ = ["FoundDevice", "discover", "discover_vxi11"]
