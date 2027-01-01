import pytest

from lxi_client.addresses import (
    Address,
    HislipAddress,
    SocketAddress,
    Vxi11Address,
    parse_address,
)


@pytest.mark.parametrize(
    ("text", "address"),
    [
        ("TCPIP::192.168.1.2::hislip0::INSTR", HislipAddress("192.168.1.2")),
        ("TCPIP0::device.local::hislip_analyzer", HislipAddress("device.local", "hislip_analyzer")),
        ("tcpip::device::HiSLIP1,4881::instr", HislipAddress("device", "HiSLIP1", 4881)),
        ("TCPIP::[fe80::1%eth0]::hislip0::INSTR", HislipAddress("fe80::1%eth0")),
        ("TCPIP::192.168.1.2::INSTR", Vxi11Address("192.168.1.2")),
        ("TCPIP::192.168.1.2", Vxi11Address("192.168.1.2")),
        # An instrument behind a gateway to GPIB
        ("TCPIP::192.168.1.2::gpib0,5::INSTR", Vxi11Address("192.168.1.2", "gpib0,5")),
        ("TCPIP::192.168.1.2::5025::SOCKET", SocketAddress("192.168.1.2", 5025)),
        (" TCPIP::[::1]::65535::SOCKET\n", SocketAddress("::1", 65535)),
    ],
)
def test_parse_address(text: str, address: Address) -> None:
    assert parse_address(text) == address


@pytest.mark.parametrize(
    "text",
    [
        "",
        "192.168.1.2",
        "GPIB::5::INSTR",
        "TCPIP::::INSTR",
        "TCPIP::fe80::1::hislip0::INSTR",
        "TCPIP::[fe80::1::hislip0::INSTR",
        "TCPIP::192.168.1.2::hislip0::INSTR::more",
        "TCPIP::192.168.1.2::SOCKET",
        "TCPIP::192.168.1.2::0::SOCKET",
        "TCPIP::192.168.1.2::65536::SOCKET",
        "TCPIP::192.168.1.2::port::SOCKET",
        "TCPIP::192.168.1.2::hislip0,::INSTR",
        "TCPIP::192.168.1.2::hislip0,-1::INSTR",
        "TCPIP::stored@192.168.1.2::hislip0::INSTR",
    ],
)
def test_wrong_address(text: str) -> None:
    with pytest.raises(ValueError):
        parse_address(text)
