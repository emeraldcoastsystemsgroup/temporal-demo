"""``Inbox``: a workflow base class for messages from other systems, each counted once.

Messages between systems arrive late, twice, or before anyone waits for them. The signal ``message`` keeps each one
until the workflow asks for it, in the order they came, and ignores one whose id it has seen.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from temporalio import workflow


@dataclass
class Message:
    """Something another system has to say. ``id`` is the sender's, the same when it sends the message again."""

    id: str
    kind: str
    data: dict[str, Any] = field(default_factory=dict)


class Inbox:
    """Mixin for workflow classes: ``await self.receive("delivered", timeout)`` waits for a message of that kind."""

    def __init__(self) -> None:
        """Start with no messages."""
        super().__init__()
        self._messages: dict[str, list[Message]] = {}
        self._seen: set[str] = set()

    @workflow.signal
    def message(self, message: Message) -> None:
        """Keep a message from another system until the workflow asks for it.

        Args:
            message: The message. One whose id was seen before is ignored.
        """
        if message.id not in self._seen:
            self._seen.add(message.id)
            self._messages.setdefault(message.kind, []).append(message)

    async def receive(self, kind: str, timeout: timedelta, summary: str) -> Message | None:
        """Wait for the oldest message of one kind that nobody has taken yet.

        Args:
            kind: The kind of message, such as ``delivered``.
            timeout: How long to wait.
            summary: The label of the wait in the Web UI.

        Returns:
            The message, or None when none came in time.
        """
        try:
            await workflow.wait_condition(
                lambda: bool(self._messages.get(kind)), timeout=timeout, timeout_summary=summary
            )
        except TimeoutError:
            return None
        return self._messages[kind].pop(0)
