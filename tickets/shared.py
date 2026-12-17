"""What the ticket workflow, its worker, the webhook receiver and the pages agree on.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from dataclasses import dataclass

QUEUE = "tickets"
WORKFLOW, SWEEP = "TicketWorkflow", "SweepWorkflow"

ROBOT = "temporal"
"""The account that the workflow works with. What it writes is not an answer to it."""

OWNER, PROJECT = "demo", "checkout"
"""Whose project the tickets belong to, and its name."""

WAITING, URGENT, NEEDS_PERSON = "waiting for an answer", "urgent", "needs a person"
"""The labels that the workflow reads and sets."""


@dataclass
class Ticket:
    """One ticket, as it was when the workflow heard of it."""

    number: int
    title: str
    by: str
    url: str


def workflow_id(number: int) -> str:
    """Name a ticket's workflow. The same ticket always has the same one, so it can have only one at a time.

    Args:
        number: The ticket's number.

    Returns:
        The Workflow ID.
    """
    return f"ticket-{PROJECT}-{number}"
