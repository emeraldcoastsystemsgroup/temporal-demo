"""What a workflow uses to call a product: ``await use("gitea.issueCreateComment", ...)``.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from temporalio import workflow

from blocks.policy import STEP_RETRY, STEPS_QUEUE


@dataclass
class Once:
    """How to find out whether an earlier attempt already did it. Few products offer an idempotency key."""

    mark: str
    """A text that only this call puts into what it makes."""
    find: str
    """The operation that lists such things."""
    within: dict[str, Any] = field(default_factory=dict)
    """The arguments of that operation."""
    part: str = "body"
    """Where in each of them the mark stands."""


@dataclass
class Call:
    """What one activity is asked to do. The operation is the activity's name."""

    arguments: dict[str, Any] = field(default_factory=dict)
    body: Any = None
    keep: list[str] = field(default_factory=list)
    """The parts of the answer to record in the history. Empty: all of them."""
    once: Once | None = None
    repeatable: bool = False
    """The caller knows that doing it twice changes nothing more, such as closing a ticket."""


async def use(
    operation: str,
    summary: str,
    arguments: dict[str, Any] | None = None,
    *,
    body: Any = None,
    keep: list[str] | None = None,
    once: Once | None = None,
    repeatable: bool = False,
) -> Any:
    """Carry out one operation of a product as a step of the workflow.

    The step is asked for on the run's own task queue, or on the one its memo names, as every other step is
    (``blocks.policy.STEPS_QUEUE``).

    Args:
        operation: The product and its operation, such as ``gitea.issueCreateComment``.
        summary: The step's label in the Web UI.
        arguments: The values for the operation's path and query.
        body: What to send.
        keep: The parts of the answer to record. Without it: the whole answer.
        once: How a second attempt finds out that the first one did it.
        repeatable: Whether doing it twice changes nothing more.

    Returns:
        The answer.
    """
    return await workflow.execute_activity(
        operation,
        Call(arguments or {}, body, keep or [], once, repeatable),
        task_queue=workflow.memo_value(STEPS_QUEUE, default=None, type_hint=str),
        start_to_close_timeout=timedelta(seconds=30),
        retry_policy=STEP_RETRY,
        summary=summary,
    )
