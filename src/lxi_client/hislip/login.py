"""The login of HiSLIP with the mechanisms of SASL (RFC 4422 and IVI-6.5)."""

import asyncio
import hashlib
import hmac
import re
import secrets
import stringprep
import unicodedata
from abc import ABC, abstractmethod
from base64 import b64decode, b64encode
from dataclasses import dataclass, field
from typing import override

_MAX_LENGTH = 255
_SERVER_FIRST = re.compile(
    r"r=(?P<nonce>[^,]+),s=(?P<salt>[A-Za-z0-9+/]+=*),i=(?P<iterations>[1-9]\d{0,8})(,.*)?"
)
# The object identifiers of SHA-384 and SHA-512 in a signature, alone or together with RSA or ECDSA
_LONG_HASHES = {
    "sha384": ("2a864886f70d01010c", "2a8648ce3d040303", "608648016503040202"),
    "sha512": ("2a864886f70d01010d", "2a8648ce3d040304", "608648016503040203"),
}


class LoginError(ConnectionRefusedError):
    """The device has refused the login, or could not prove that it is the right device."""


@dataclass(frozen=True)
class Login:
    """A user and the password."""

    user: str
    password: str = field(repr=False)

    def __post_init__(self) -> None:
        for text in (self.user, self.password):
            if not 0 < len(text.encode()) <= _MAX_LENGTH or "\0" in text:
                raise ValueError(f"The user and the password need 1 to {_MAX_LENGTH} bytes")


class Mechanism(ABC):
    """One way to log in."""

    name: str

    @abstractmethod
    async def answer(self, question: bytes) -> bytes:
        """Return what to send next. The first question is empty."""

    def check(self, data: bytes) -> None:  # noqa: B027
        """Check what the device sends after a login. Raises a LoginError."""


class Anonymous(Mechanism):
    """For everyone (RFC 4505)."""

    name = "ANONYMOUS"

    @override
    async def answer(self, question: bytes) -> bytes:
        # The device can write this to its log
        return b"lxi-client"


class External(Mechanism):
    """The certificate of the client tells who it is (RFC 4422, appendix A)."""

    name = "EXTERNAL"

    @override
    async def answer(self, question: bytes) -> bytes:
        return b""


class Plain(Mechanism):
    """The device gets the password as it is (RFC 4616)."""

    name = "PLAIN"

    def __init__(self, login: Login) -> None:
        self._login = login

    @override
    async def answer(self, question: bytes) -> bytes:
        return f"\0{self._login.user}\0{self._login.password}".encode()


class Scram(Mechanism):
    """Both sides prove that they know the password, without sending it (RFC 5802 and 7677)."""

    name = "SCRAM-SHA-256"

    def __init__(self, login: Login, certificate: bytes | None = None) -> None:
        """With the certificate of the device, nobody can be in between (the variant PLUS)."""
        self._password = _prepare(login.password).encode()
        user = _prepare(login.user).replace("=", "=3D").replace(",", "=2C")
        self._nonce = secrets.token_urlsafe(24)
        self._first = f"n={user},r={self._nonce}"
        self._header = "y,,"
        """It tells that the client knows PLUS, but thinks that the device doesn't."""
        self._binding = b""
        if certificate is not None:
            self.name = "SCRAM-SHA-256-PLUS"
            self._header = "p=tls-server-end-point,,"
            self._binding = hash_certificate(certificate)
        self._verifier = b""

    @override
    async def answer(self, question: bytes) -> bytes:
        if not question:
            return f"{self._header}{self._first}".encode()
        server_first = question.decode("utf-8", "replace")
        match = _SERVER_FIRST.fullmatch(server_first)
        if match is None or not match["nonce"].startswith(self._nonce):
            raise LoginError("The device does not follow the rules of the login")
        try:
            salt = b64decode(match["salt"])
        except ValueError:
            raise LoginError("The device does not follow the rules of the login") from None
        # This takes a while on purpose
        salted_password = await asyncio.to_thread(
            hashlib.pbkdf2_hmac,
            "sha256",
            self._password,
            salt,
            int(match["iterations"]),
        )
        binding = _encode(self._header.encode() + self._binding)
        final = f"c={binding},r={match['nonce']}"
        messages = f"{self._first},{server_first},{final}".encode()
        client_key = hmac.digest(salted_password, b"Client Key", "sha256")
        stored_key = hashlib.sha256(client_key).digest()
        signature = hmac.digest(stored_key, messages, "sha256")
        proof = bytes(a ^ b for a, b in zip(client_key, signature, strict=True))
        server_key = hmac.digest(salted_password, b"Server Key", "sha256")
        self._verifier = f"v={_encode(hmac.digest(server_key, messages, 'sha256'))}".encode()
        return f"{final},p={_encode(proof)}".encode()

    @override
    def check(self, data: bytes) -> None:
        if not self._verifier or not hmac.compare_digest(data, self._verifier):
            raise LoginError("The device does not know the password, so it can be the wrong one")


def choose_mechanism(
    names: list[str], login: Login | None, certificate: bytes | None, *, has_certificate: bool
) -> Mechanism | None:
    """Return the best of the mechanisms that the device offers.

    The certificate is the one of the device. The client can have one too.

    Without a login, None means that the device offers nothing suitable. Raises a LoginError if
    there is a login that the device can't use.
    """
    if has_certificate and External.name in names:
        return External()
    if login is None:
        return Anonymous() if Anonymous.name in names else None
    if "SCRAM-SHA-256-PLUS" in names:
        return Scram(login, certificate)
    if Scram.name in names:
        return Scram(login)
    if Plain.name in names:
        return Plain(login)
    raise LoginError("The device does not accept passwords")


def _prepare(text: str) -> str:
    """Bring different ways to write the same text into one form (SASLprep, RFC 4013)."""
    text = "".join(
        " " if stringprep.in_table_c12(character) else character
        for character in text
        if not stringprep.in_table_b1(character)
    )
    return unicodedata.normalize("NFKC", text)


def hash_certificate(certificate: bytes) -> bytes:
    """Return the hash that identifies the device (tls-server-end-point, RFC 5929).

    The hash function is the one of the signature, but at least SHA-256.
    """
    # A certificate consists of its content, the algorithm of the signature and the signature
    content, _ = _find_value(certificate, 0)
    _, end_of_content = _find_value(certificate, content)
    start, end = _find_value(certificate, end_of_content)
    algorithm = certificate[start:end]
    for name, identifiers in _LONG_HASHES.items():
        if any(bytes.fromhex(identifier) in algorithm for identifier in identifiers):
            return hashlib.new(name, certificate).digest()
    return hashlib.sha256(certificate).digest()


def _find_value(der: bytes, position: int) -> tuple[int, int]:
    """Return where the value of an ASN.1 element starts and ends."""
    length = der[position + 1]
    start = position + 2
    if length >= 0x80:
        size = length - 0x80
        length = int.from_bytes(der[start : start + size])
        start += size
    return start, start + length


def _encode(data: bytes) -> str:
    return b64encode(data).decode("ascii")
