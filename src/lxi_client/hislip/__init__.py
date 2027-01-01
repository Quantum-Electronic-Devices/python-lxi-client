"""HiSLIP, the protocol for VISA addresses such as TCPIP::192.168.1.2::hislip0::INSTR (IVI-6.1)."""

from .connection import HislipConnection, connect_hislip
from .login import Login, LoginError

__all__ = ["HislipConnection", "Login", "LoginError", "connect_hislip"]
