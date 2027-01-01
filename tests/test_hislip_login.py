import base64
import hashlib
import hmac
import ssl
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from lxi_host.client_certificates import ClientCertificates
from lxi_host.hislip import HislipServer, ScramKeys
from lxi_host.scpi import Instrument
from servers import HOST, PASSWORD, USER, Files, running

from lxi_client import Login, LoginError, SocketAddress, Tls, connect, connect_hislip
from lxi_client.hislip.login import Scram, choose_mechanism, hash_certificate

LOGIN = Login(USER, PASSWORD)
KEYS = ScramKeys.from_password(PASSWORD, iterations=4096)


async def check_password(user: str, password: str) -> bool:
    return (user, password) == (USER, PASSWORD)


async def find_scram_keys(user: str) -> ScramKeys | None:
    return KEYS if user == USER else None


@pytest.fixture(params=["scram", "plain"])
async def port(
    request: pytest.FixtureRequest, instrument: Instrument, files: Files
) -> AsyncIterator[int]:
    server = HislipServer(
        {"hislip0": instrument},
        HOST,
        0,
        certificate=files.device,
        key=files.device_key,
        check_password=check_password if request.param == "plain" else None,
        find_scram_keys=find_scram_keys if request.param == "scram" else None,
        require_login=True,
    )
    async with running(server) as port:
        yield port


async def test_login(port: int, files: Files) -> None:
    address = f"TCPIP::{HOST}::hislip0,{port}::INSTR"
    async with connect(address, tls=Tls(files.authority), login=LOGIN) as device:
        assert await device.query("USER?") == USER


async def test_wrong_password(port: int, files: Files, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("lxi_host.hislip.server._REFUSAL_DELAY", 0)
    with pytest.raises(LoginError, match="Wrong user name or password"):
        async with connect_hislip(
            HOST, port=port, tls=Tls(files.authority), login=Login(USER, "wrong")
        ):
            pass


async def test_missing_login(port: int, files: Files) -> None:
    async with connect_hislip(HOST, port=port, tls=Tls(files.authority)) as device:
        with pytest.raises(ConnectionAbortedError, match="before the login"):
            await device.query("USER?")


async def test_login_needs_encryption(hislip_port: int) -> None:
    with pytest.raises(ConnectionRefusedError, match="can't encrypt"):
        async with connect_hislip(HOST, port=hislip_port, login=LOGIN):
            pass


async def test_certificate(instrument: Instrument, files: Files) -> None:
    server = HislipServer(
        {"hislip0": instrument},
        HOST,
        0,
        certificate=files.device,
        key=files.device_key,
        client_certificates=ClientCertificates(files.authority),
    )
    async with running(server) as port:
        tls = Tls(files.authority, certificate=files.client, key=files.client_key)
        async with connect_hislip(HOST, port=port, tls=tls) as device:
            assert await device.query("USER?") == "alice"
        # Everyone else is anonymous
        async with connect_hislip(HOST, port=port, tls=Tls(files.authority)) as device:
            assert await device.query("USER?") == "None"


def test_socket_has_no_login() -> None:
    with pytest.raises(ValueError, match="HiSLIP"):
        connect(SocketAddress(HOST), login=LOGIN)


@pytest.mark.parametrize(
    ("user", "password"), [("", "a"), ("a", ""), ("a", 256 * "a"), ("\0", "a")]
)
def test_wrong_settings(user: str, password: str) -> None:
    with pytest.raises(ValueError):
        Login(user, password)


def test_password_is_hidden() -> None:
    assert PASSWORD not in repr(LOGIN)


@pytest.mark.parametrize(
    ("names", "expected"),
    [
        (["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-256-PLUS", "ANONYMOUS"], "SCRAM-SHA-256-PLUS"),
        (["PLAIN", "SCRAM-SHA-256", "ANONYMOUS"], "SCRAM-SHA-256"),
        (["ANONYMOUS", "PLAIN"], "PLAIN"),
    ],
)
def test_best_mechanism(names: list[str], expected: str, files: Files) -> None:
    certificate = ssl.PEM_cert_to_DER_cert(files.device.read_text())
    mechanism = choose_mechanism(names, LOGIN, certificate, has_certificate=False)
    assert mechanism is not None
    assert mechanism.name == expected


def test_no_mechanism() -> None:
    assert choose_mechanism(["PLAIN"], None, None, has_certificate=True) is None
    with pytest.raises(LoginError, match="does not accept passwords"):
        choose_mechanism(["ANONYMOUS", "EXTERNAL"], LOGIN, None, has_certificate=False)


async def test_scram_example() -> None:
    """The example of RFC 7677, but the device says that it has no channel binding."""
    scram = Scram(Login("user", "pencil"))
    first = (await scram.answer(b"")).decode()
    nonce = first.removeprefix("y,,n=user,r=")
    server_first = f"r={nonce}device,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
    final = (await scram.answer(server_first.encode())).decode()
    message, proof = final.split(",p=")
    assert message == f"c=eSws,r={nonce}device"
    messages = f"n=user,r={nonce},{server_first},{message}".encode()
    salt = base64.b64decode("W22ZaJ0SNY7soEsUEjb6gQ==")
    salted = hashlib.pbkdf2_hmac("sha256", b"pencil", salt, 4096)
    keys = ScramKeys.from_salted_password(salted, salt, 4096)
    signature = hmac.digest(keys.stored_key, messages, "sha256")
    client_key = bytes(a ^ b for a, b in zip(base64.b64decode(proof), signature, strict=True))
    assert hashlib.sha256(client_key).digest() == keys.stored_key
    verifier = base64.b64encode(hmac.digest(keys.server_key, messages, "sha256"))
    scram.check(b"v=" + verifier)
    for wrong in b"", b"v=AAAA":
        with pytest.raises(LoginError, match="does not know the password"):
            scram.check(wrong)


async def test_device_skips_scram() -> None:
    """A false device must not get away with a success right at the start."""
    scram = Scram(LOGIN)
    await scram.answer(b"")
    with pytest.raises(LoginError, match="does not know the password"):
        scram.check(b"")


@pytest.mark.parametrize("answer", ["", "r=other,s=AAAA,i=1", "r={},s=A,i=1", "r={},s=AAAA,i=0"])
async def test_wrong_scram_answer(answer: str) -> None:
    scram = Scram(LOGIN)
    nonce = (await scram.answer(b"")).decode().rpartition("r=")[2]
    with pytest.raises(LoginError, match="rules"):
        await scram.answer(answer.format(nonce).encode() or b"\xff")


@pytest.mark.parametrize("is_rsa", [True, False])
@pytest.mark.parametrize("algorithm", [hashes.SHA256(), hashes.SHA384(), hashes.SHA512()])
def test_hash_of_certificate(
    algorithm: hashes.SHA256 | hashes.SHA384 | hashes.SHA512, is_rsa: bool
) -> None:
    name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, "device")])
    key = (
        rsa.generate_private_key(65537, 2048) if is_rsa else ec.generate_private_key(ec.SECP256R1())
    )
    now = datetime.now(UTC)
    certificate = (
        x509.CertificateBuilder(name, name, key.public_key(), 1, now, now + timedelta(1))
        .sign(key, algorithm)
        .public_bytes(serialization.Encoding.DER)
    )
    assert hash_certificate(certificate) == hashlib.new(algorithm.name, certificate).digest()
