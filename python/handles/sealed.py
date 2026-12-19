"""The sealed store: an agent's values, encrypted with that agent's key and kept beside Temporal.

``put`` seals a value with the agent's active key (AES-256-GCM, a fresh 96-bit nonce, and the handle's scope and
epoch bound in as associated data, so a sealed value cannot be passed off as another agent's or another epoch's) and
keeps it with the agent's content-addressed store (``agent.blobs``) in ``STATE_DIR/blobs/<agent>/``. The name of a
value is the SHA-256 of the sealed bytes, not of the plaintext: a handle says nothing about what it holds, and the
same text sealed twice has two names.

``get`` opens a value with the key of the handle's epoch. A worker that holds no key for that agent or that epoch
refuses with ``NoKeyError``, a failure of the type ``NoKey`` that is not retried: another try would not find a key
either.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import os

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from temporalio.exceptions import ApplicationError

from agent import blobs

from . import shared
from .keys import Keyring, epoch_name
from .shared import BlobRef

NONCE_BYTES = 12


class NoKeyError(ApplicationError):
    """This worker holds no key that opens a handle: not the agent's, or not of that epoch. It is not retried."""

    def __init__(self, message: str) -> None:
        """Make the failure, of the type ``NoKey`` in every language.

        Args:
            message: What is missing.
        """
        super().__init__(message, type="NoKey", non_retryable=True)


def bound(agent: str, epoch: int) -> bytes:
    """Make what is bound into a sealed value besides its key: the handle's scope and epoch, ``a/epoch-2``.

    Args:
        agent: The agent the value belongs to.
        epoch: The epoch of the key that seals it.

    Returns:
        The associated data.
    """
    return f"{agent}/{epoch_name(epoch)}".encode()


def put(data: bytes, keyring: Keyring) -> BlobRef:
    """Seal a value with the agent's active key and keep it in the agent's folder.

    Args:
        data: The plaintext.
        keyring: The keyring of the agent the value belongs to.

    Returns:
        The handle: the sealed value's name, the epoch of the key that sealed it, and the agent.
    """
    nonce = os.urandom(NONCE_BYTES)
    sealed = nonce + AESGCM(keyring.key).encrypt(nonce, data, bound(keyring.agent, keyring.epoch))
    return blobs.put(sealed, keyring.agent, epoch=keyring.epoch, folder=shared.STATE_DIR)


def get(ref: BlobRef, keyring: Keyring) -> bytes:
    """Open a value with the key of its handle's epoch.

    Args:
        ref: The handle.
        keyring: The keyring this worker holds.

    Returns:
        The plaintext.

    Raises:
        NoKeyError: The keyring is another agent's, holds no key of the handle's epoch, or its key of that epoch
            does not open the value.
        BlobError: The value is not there, or not the one the handle names.
    """
    if ref.scope != keyring.agent:
        raise NoKeyError(f"this worker holds no key of agent {ref.scope}, only of agent {keyring.agent}")
    key = keyring.keys.get(ref.key_epoch)
    if key is None:
        raise NoKeyError(f"this worker holds no key {epoch_name(ref.key_epoch)} of agent {ref.scope}")
    sealed = blobs.get(ref, folder=shared.STATE_DIR)
    try:
        return AESGCM(key).decrypt(sealed[:NONCE_BYTES], sealed[NONCE_BYTES:], bound(ref.scope, ref.key_epoch))
    except InvalidTag:
        raise NoKeyError(f"the key {epoch_name(ref.key_epoch)} of agent {ref.scope} here does not open it") from None
