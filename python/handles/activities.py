"""The activity of one agent's worker: resolve a handle, work on the plaintext, seal the result.

The steps are made for one keyring, the worker's own: ``Agent(load("a")).work`` is agent a's step, and it cannot open a
handle of agent b, whose key it does not hold.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from temporalio import activity

from . import sealed
from .keys import Keyring
from .shared import BlobRef, report


class Agent:
    """The steps of one agent's worker, with that agent's keyring and no other."""

    def __init__(self, keyring: Keyring) -> None:
        """Keep the worker's keyring.

        Args:
            keyring: The keyring of the worker's agent.
        """
        self.keyring = keyring

    @activity.defn(name="work")
    async def work(self, task: BlobRef) -> BlobRef:
        """Open a handle, count the words of its text, and seal the report under the same agent.

        Args:
            task: The handle of the text.

        Returns:
            The handle of the report, sealed with the agent's active key.

        Raises:
            NoKeyError: This worker holds no key that opens the handle. It is not retried.
        """
        text = sealed.get(task, self.keyring).decode()
        return sealed.put(report(text).encode(), self.keyring)
