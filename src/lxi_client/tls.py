"""The encryption of a connection with TLS."""

import hashlib
import hmac
import ssl
from dataclasses import dataclass
from pathlib import Path

# What NIST SP 800-52 Rev. 2 permits and BSI TR-02102-2 (2026-01) recommends, without the old CBC
# mode
_TLS12_CIPHERS = "ECDHE+AESGCM"
_TLS13_CIPHERS = "TLS_AES_256_GCM_SHA384:TLS_AES_128_GCM_SHA256"
# The key exchange. BSI TR-02102-2 doesn't list X25519, which is the default. Every device with
# TLS 1.3 has to support this curve, and Python before 3.15 can only set a single one.
_CURVE = "prime256v1"


@dataclass(frozen=True)
class Tls:
    """How to check the certificate of the device, and the certificate of the client.

    Without an authority or a fingerprint, the certificate needs to be signed by one of the
    authorities that the computer trusts.
    """

    authority: Path | None = None
    """A PEM file with the certificate of the authority that has signed the one of the device."""
    fingerprint: str | None = None
    """The SHA-256 hash of the certificate, in hexadecimal digits with or without colons.

    This is for a device that has made its certificate by itself. Nothing else is checked then.
    """
    certificate: Path | None = None
    """A PEM file with the certificate of the client, if the device wants one."""
    key: Path | None = None
    """A PEM file with the private key for it."""

    def __post_init__(self) -> None:
        if self.authority is not None and self.fingerprint is not None:
            raise ValueError("Use either an authority or a fingerprint")
        if (self.certificate is None) != (self.key is None):
            raise ValueError("The certificate and its key belong together")
        if self.fingerprint is not None and len(self._hash) != hashlib.sha256().digest_size:
            raise ValueError("The fingerprint needs 64 hexadecimal digits")

    @property
    def _hash(self) -> bytes:
        return bytes.fromhex((self.fingerprint or "").replace(":", ""))

    def create_context(self) -> ssl.SSLContext:
        """Raises an OSError if a file can't be read or has the wrong content."""
        context = ssl.create_default_context(cafile=self.authority)
        # LXI Device Specification 1.6.2, chapter 9.1
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        # BSI TR-02102-2, chapter 3.3.4.1
        context.options |= ssl.OP_NO_RENEGOTIATION
        context.set_ecdh_curve(_CURVE)
        context.set_ciphers(_TLS12_CIPHERS)
        # Only Python 3.15 and newer can change the ones of TLS 1.3
        set_tls13_ciphers = getattr(context, "set_ciphersuites", None)
        if set_tls13_ciphers is not None:
            set_tls13_ciphers(_TLS13_CIPHERS)
        if self.fingerprint is not None:
            # check() does it
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
        if self.certificate is not None:
            context.load_cert_chain(self.certificate, self.key)
        return context

    def check(self, connection: ssl.SSLObject) -> None:
        """Compare the fingerprint. Raises an OSError if it is the wrong one."""
        if self.fingerprint is None:
            return
        fingerprint = hashlib.sha256(connection.getpeercert(True) or b"").digest()
        if not hmac.compare_digest(fingerprint, self._hash):
            raise ssl.SSLCertVerificationError(
                f"The certificate of the device has the fingerprint {fingerprint.hex()}"
            )


def get_server_name(host: str) -> str:
    """Return the name that the certificate must have."""
    # The network card of an IPv6 address is only known on this computer
    return host.partition("%")[0]
