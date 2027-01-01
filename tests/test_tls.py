import asyncio
import hashlib
import ssl
from collections.abc import AsyncIterator
from pathlib import Path
from typing import TypedDict

import pytest
from fake_hislip import fake_hislip
from lxi_host.client_certificates import ClientCertificates
from lxi_host.hislip import HislipServer
from lxi_host.scpi import Instrument, Questionable, TcpServer
from servers import HOST, Files, running

from lxi_client import HislipAddress, SocketAddress, Tls, connect, connect_hislip
from lxi_client.hislip.messages import Channel, Message, MessageType
from lxi_client.tls import get_server_name

type Address = HislipAddress | SocketAddress


@pytest.fixture(params=["hislip", "socket"])
async def address(
    request: pytest.FixtureRequest, instrument: Instrument, files: Files
) -> AsyncIterator[Address]:
    """The address of a device with TLS."""
    if request.param == "hislip":
        hislip_server = HislipServer(
            {"hislip0": instrument},
            HOST,
            0,
            certificate=files.device,
            key=files.device_key,
            require_encryption=True,
        )
        async with running(hislip_server) as port:
            yield HislipAddress(HOST, port=port)
    else:
        server = TcpServer(
            instrument,
            HOST,
            0,
            max_message_length=1 << 20,
            certificate=files.device,
            key=files.device_key,
            client_certificates=ClientCertificates(files.authority),
        )
        async with running(server) as port:
            yield SocketAddress(HOST, port)


async def test_authority(address: Address, files: Files) -> None:
    block = b"#6500000" + bytes(500_000)
    async with connect(address, tls=Tls(files.authority)) as device:
        assert await device.query_bytes(b"ECHO:DATA? " + block) == block


@pytest.mark.parametrize("address", ["socket"], indirect=True)
async def test_command_after_cancelled_query(
    address: Address, files: Files, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With TLS, the device can't see that there are no more commands."""
    monkeypatch.setattr("lxi_client.raw_socket._DELIVERY_TIMEOUT", 0.5)
    tls = Tls(files.authority)
    async with connect(address, tls=tls) as device:
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await device.query("WAIT?")
        await device.write("*TRG")
    async with connect(address, tls=tls) as device:
        condition = await device.query_number("STATus:QUEStionable:CONDition?")
    assert condition == Questionable.VOLTAGE


@pytest.mark.parametrize("separator", ["", ":"])
async def test_fingerprint(address: Address, files: Files, separator: str) -> None:
    certificate = ssl.PEM_cert_to_DER_cert(files.device.read_text())
    digits = hashlib.sha256(certificate).hexdigest().upper()
    fingerprint = separator.join(digits[i : i + 2] for i in range(0, 64, 2))
    async with connect(address, tls=Tls(fingerprint=fingerprint)) as device:
        assert await device.query("*OPC?") == "1"


@pytest.mark.parametrize("tls", [Tls(), Tls(fingerprint=64 * "0")])
async def test_wrong_certificate(address: Address, tls: Tls) -> None:
    with pytest.raises(ssl.SSLCertVerificationError):
        async with connect(address, tls=tls):
            pass


async def test_wrong_name(address: Address, files: Files) -> None:
    other = type(address)("localhost", port=address.port)
    with pytest.raises(ssl.SSLCertVerificationError, match="localhost"):
        async with connect(other, tls=Tls(files.authority)):
            pass


@pytest.mark.parametrize("address", ["hislip"], indirect=True)
async def test_required_encryption(address: Address) -> None:
    """It is used even if the program does not ask for it. The authority is not known here."""
    with pytest.raises(ssl.SSLCertVerificationError):
        async with connect(address):
            pass


@pytest.mark.parametrize("address", ["socket"], indirect=True)
async def test_client_certificate(address: Address, files: Files) -> None:
    tls = Tls(files.authority, certificate=files.client, key=files.client_key)
    async with connect(address, tls=tls) as device:
        assert await device.query("USER?") == "alice"


async def test_device_without_encryption(hislip_port: int) -> None:
    with pytest.raises(ConnectionRefusedError, match="can't encrypt the connection"):
        async with connect_hislip(HOST, port=hislip_port, tls=Tls()):
            pass


async def test_device_that_is_busy() -> None:
    async def refuse(synchronous: Channel, asynchronous: Channel) -> None:
        assert (await asynchronous.receive()).type == MessageType.ASYNC_START_TLS
        asynchronous.write(Message(MessageType.ASYNC_START_TLS_RESPONSE, 0))

    async with fake_hislip(None, prepare=refuse) as port:
        with pytest.raises(ConnectionRefusedError, match="now"):
            async with connect_hislip(HOST, port=port, tls=Tls()):
                pass


class Settings(TypedDict, total=False):
    authority: Path
    fingerprint: str
    certificate: Path


@pytest.mark.parametrize(
    "settings",
    [
        Settings(authority=Path("ca.crt"), fingerprint=64 * "0"),
        Settings(certificate=Path("client.crt")),
        Settings(fingerprint="1234"),
        Settings(fingerprint="no hexadecimal digits"),
    ],
)
def test_wrong_settings(settings: Settings) -> None:
    with pytest.raises(ValueError):
        Tls(**settings)


@pytest.mark.parametrize("has_setting", [False, True])
def test_ciphers(monkeypatch: pytest.MonkeyPatch, has_setting: bool) -> None:
    """Only Python 3.15 and newer can set the ciphers of TLS 1.3."""
    calls: list[str] = []

    def set_ciphersuites(context: ssl.SSLContext, names: str) -> None:
        calls.append(names)

    setting = set_ciphersuites if has_setting else None
    monkeypatch.setattr(ssl.SSLContext, "set_ciphersuites", setting, raising=False)
    context = Tls().create_context()
    names = [c["name"] for c in context.get_ciphers() if c["protocol"] == "TLSv1.2"]
    assert names
    assert all(name.startswith("ECDHE-") and "-GCM-" in name for name in names)
    assert len(calls) == has_setting


def test_server_name() -> None:
    assert get_server_name("fe80::1%eth0") == "fe80::1"
    assert get_server_name("device.local") == "device.local"
