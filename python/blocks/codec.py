"""``EncryptionCodec``: encrypt every value a workflow stores before it leaves the worker.

A codec sits between your code and the network. Inputs, results, signals and error messages are encrypted on the
way out and decrypted on the way in, so workflow and activity code never notices, and the Temporal Service stores
ciphertext it has no key for. Whoever holds the key can still read a history: that is what a codec server is for
(``demo/app.py`` serves one at ``/codec``, which Temporal's Web UI can be pointed at).

Cipher: AES-256-GCM with a fresh 96-bit nonce per value, which also detects tampering.

Keys are rotated with a keyring: one active key seals everything from now on, and retired keys stay for reading, so a
workflow that is still running replays the values it stored before the rotation. ``load_codec`` reads the keyring
from the environment, as a key management service would hand it over: ``PAYROLL_KEY`` the active key in base64,
``PAYROLL_KEY_ID`` its name, ``PAYROLL_KEY_RETIRED`` the retired ones as ``name=base64,name=base64``.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import base64
import contextlib
import dataclasses
import os
import tempfile
from collections.abc import Mapping, Sequence
from pathlib import Path

from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from temporalio.api.common.v1 import Payload
from temporalio.converter import DataConverter, DefaultFailureConverterWithEncodedAttributes, PayloadCodec

ENCODING = b"binary/encrypted"
"""Marks an encrypted payload, so a reader knows to decrypt it and a reader without the key can say so."""

NONCE_BYTES = 12

DEFAULT_KEY_ID = "demo-key-1"
"""The name the demo's key has when none is given."""


class EncryptionCodec(PayloadCodec):
    """Encrypts whole payloads, metadata included, with one named key, and opens those of retired keys as well.

    ``key_id`` travels with each payload in the clear, and is sealed into it: a value names the key that opens it,
    and cannot be passed off under another name.
    """

    def __init__(self, key: bytes, key_id: str = DEFAULT_KEY_ID, retired: Mapping[str, bytes] | None = None) -> None:
        """Keep the active key, its name, and the retired keys.

        Args:
            key: The 256-bit key that seals from now on.
            key_id: The key's name, written next to each encrypted value so that a reader knows which key to use.
            retired: Keys that sealed values earlier, by name: they open those values and seal nothing.
        """
        self._key_id = key_id.encode()
        self._ciphers = {name.encode(): AESGCM(value) for name, value in (retired or {}).items()}
        self._ciphers[self._key_id] = AESGCM(key)
        self._cipher = self._ciphers[self._key_id]

    async def encode(self, payloads: Sequence[Payload]) -> list[Payload]:
        """Encrypt on the way out of the process.

        Args:
            payloads: The values that are about to leave this process.

        Returns:
            The same values, encrypted.
        """
        return [self.seal(payload) for payload in payloads]

    async def decode(self, payloads: Sequence[Payload]) -> list[Payload]:
        """Decrypt on the way in.

        Args:
            payloads: The values that arrived from Temporal.

        Returns:
            The same values, readable.
        """
        return [self.open(payload) for payload in payloads]

    def seal(self, payload: Payload) -> Payload:
        """Encrypt one payload.

        Args:
            payload: The value to encrypt.

        Returns:
            A payload that holds the encrypted value and the key's name.
        """
        nonce = os.urandom(NONCE_BYTES)
        sealed = nonce + self._cipher.encrypt(nonce, payload.SerializeToString(), self._key_id)
        return Payload(metadata={"encoding": ENCODING, "key-id": self._key_id}, data=sealed)

    def open(self, payload: Payload) -> Payload:
        """Decrypt one payload. Anything this codec did not encrypt is returned as it is.

        Args:
            payload: The value to decrypt.

        Returns:
            The original payload.

        Raises:
            ValueError: It was encrypted with a key this codec does not have, active or retired.
        """
        if payload.metadata.get("encoding") != ENCODING:
            return payload
        named = payload.metadata.get("key-id", b"?")
        cipher = self._ciphers.get(named)
        if cipher is None:
            raise ValueError(f"no key {named.decode()!r} here")
        nonce, sealed = payload.data[:NONCE_BYTES], payload.data[NONCE_BYTES:]
        return Payload.FromString(cipher.decrypt(nonce, sealed, named))


def load_key(variable: str, path: Path) -> bytes:
    """Read the 256-bit key: from an environment variable (base64) or, for the demo, a file made on first use.

    In production the key comes from a key management service and never sits on disk beside the code.

    Args:
        variable: The environment variable that may hold the key, in base64.
        path: The file that holds the demo's key.

    Returns:
        The key's 32 bytes.
    """
    if text := os.environ.get(variable):
        return base64.b64decode(text)
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=path.parent) as fresh:  # created readable by this user only
            fresh.write(AESGCM.generate_key(bit_length=256))
            fresh.flush()
            with contextlib.suppress(FileExistsError):  # another process got there first: use its key
                os.link(fresh.name, path)
    return path.read_bytes()


def retired_keys(variable: str) -> dict[str, bytes]:
    """Read the retired keys from an environment variable: ``name=base64,name=base64``, or nothing.

    Args:
        variable: The environment variable.

    Returns:
        Each retired key by its name.

    Raises:
        ValueError: An entry is not written ``name=base64``.
    """
    keys = {}
    for entry in os.environ.get(variable, "").split(","):
        name, equals, text = entry.strip().partition("=")
        if not entry.strip():
            continue
        if not (name and equals and text):
            raise ValueError(f"{variable}: each retired key is written name=base64")
        keys[name] = base64.b64decode(text)
    return keys


def load_codec(variable: str, path: Path) -> EncryptionCodec:
    """Make a codec from the keyring an application is given: the active key, its name and the retired keys.

    Args:
        variable: The environment variable of the active key, in base64. ``<variable>_ID`` holds its name, and
            ``<variable>_RETIRED`` the retired keys (``retired_keys``).
        path: The file that holds the demo's key, when the variable is empty (``load_key``).

    Returns:
        The codec.
    """
    key_id = os.environ.get(f"{variable}_ID") or DEFAULT_KEY_ID
    return EncryptionCodec(load_key(variable, path), key_id, retired_keys(f"{variable}_RETIRED"))


def encrypted_converter(codec: PayloadCodec) -> DataConverter:
    """Make the SDK's default converter encrypt, error messages and stack traces included.

    Args:
        codec: What encrypts and decrypts the payloads.

    Returns:
        A converter for ``Client.connect``.
    """
    return dataclasses.replace(
        DataConverter.default,
        payload_codec=codec,
        failure_converter_class=DefaultFailureConverterWithEncodedAttributes,
    )
