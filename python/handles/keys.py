"""One keyring for each agent, and a worker that holds its own agent's keyring and no other.

Agent ``a`` reads ``HANDLES_KEY_A`` (its active key, in base64), ``HANDLES_KEY_A_ID`` (the name of the active key's
epoch, for example ``epoch-2``) and ``HANDLES_KEY_A_RETIRED`` (the retired keys, ``epoch-1=base64,...``), the way
``blocks.codec.load_codec`` reads a keyring; agent ``b`` likewise. Without the variables the demo makes a key file for
each agent on first use (``STATE_DIR/keys/<agent>.key``), under the name ``epoch-1``.

An epoch's name is ``epoch-<n>``, and a handle holds the number: ``BlobRef.key_epoch`` is n. 0 is not an epoch: it
means in the clear.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

from blocks.codec import load_key, retired_keys

from . import shared

FIRST_EPOCH = "epoch-1"
"""The name of an agent's key when ``HANDLES_KEY_<AGENT>_ID`` is empty."""

EPOCH_NAME = re.compile(r"\Aepoch-([1-9][0-9]{0,8})\Z")


@dataclass(frozen=True)
class Keyring:
    """The keys of one agent: the one that seals from now on, and the retired ones, which only open."""

    agent: str
    epoch: int
    """The active key's epoch: what new values are sealed under."""
    keys: Mapping[int, bytes] = field(repr=False)
    """Each key by its epoch, the active one included."""

    @property
    def key(self) -> bytes:
        """The active key."""
        return self.keys[self.epoch]

    def describe(self) -> str:
        """Say which keys this keyring holds, without them: ``agent a: epoch-2 seals, epoch-1 retired``.

        Returns:
            The line.
        """
        retired = sorted((epoch for epoch in self.keys if epoch != self.epoch), reverse=True)
        said = f"agent {self.agent}: {epoch_name(self.epoch)} seals"
        return said + (f", {', '.join(epoch_name(epoch) for epoch in retired)} retired" if retired else "")


def variable(agent: str) -> str:
    """Name the environment variable of an agent's active key: ``HANDLES_KEY_A``.

    Args:
        agent: The agent.

    Returns:
        The variable's name. ``_ID`` and ``_RETIRED`` after it name the other two.

    Raises:
        ValueError: That is not an agent's name.
    """
    if not shared.AGENT.match(agent):
        raise ValueError(f"{agent!r} is not an agent's name: small letters and digits, beginning with a letter")
    return f"HANDLES_KEY_{agent.upper()}"


def key_file(agent: str) -> Path:
    """Find the demo's key file of an agent, used when its variable is empty.

    Args:
        agent: The agent.

    Returns:
        ``STATE_DIR/keys/<agent>.key``.
    """
    return shared.STATE_DIR / "keys" / f"{agent}.key"


def epoch_of(name: str) -> int:
    """Read an epoch's number from its name: ``epoch-2`` is 2.

    Args:
        name: The name.

    Returns:
        The number.

    Raises:
        ValueError: The name is not ``epoch-<n>`` with n from 1.
    """
    if not (found := EPOCH_NAME.match(name)):
        raise ValueError(f"{name!r} is not a key epoch's name: epoch-1, epoch-2, ...")
    return int(found.group(1))


def epoch_name(epoch: int) -> str:
    """Write an epoch's name: 2 is ``epoch-2``.

    Args:
        epoch: The number.

    Returns:
        The name.
    """
    return f"epoch-{epoch}"


def load(agent: str) -> Keyring:
    """Read one agent's keyring, and no other's.

    Args:
        agent: The agent.

    Returns:
        Its keyring.

    Raises:
        ValueError: The agent's name, an epoch's name or a retired key is not written as it must be.
    """
    name = variable(agent)
    active = epoch_of(os.environ.get(f"{name}_ID") or FIRST_EPOCH)
    keys = {epoch_of(epoch): key for epoch, key in retired_keys(f"{name}_RETIRED").items()}
    keys[active] = load_key(name, key_file(agent))
    return Keyring(agent, active, keys)
