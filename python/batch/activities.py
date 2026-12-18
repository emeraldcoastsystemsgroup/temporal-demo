"""The steps of one statement.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from temporalio import activity

from blocks import store
from blocks.work import work

from . import shared
from .shared import Statement


@activity.defn
def render_statement(statement: Statement) -> str:
    """Make the document.

    Args:
        statement: The customer's statement to render.

    Returns:
        The document's name.
    """
    work(statement.step_seconds)
    return f"{statement.batch_id}/statement-{statement.number}.pdf"


@activity.defn
def send_statement(statement: Statement, document: str) -> str:
    """Send it. The document's name is the mail service's duplicate check, so a repeated request sends nothing.

    Args:
        statement: The customer's statement.
        document: The document's name, from ``render_statement``.

    Returns:
        What the mail service answered.
    """
    work(statement.step_seconds)

    def receive(mailbox: dict[str, Any]) -> bool:
        """Record the request, and say whether this document is new.

        Args:
            mailbox: The mail service's records.

        Returns:
            True when the document had not been sent before.
        """
        batch = mailbox.setdefault(statement.batch_id, {"requests": 0, "sent": []})
        batch["requests"] += 1
        new = statement.number not in batch["sent"]
        if new:
            batch["sent"].append(statement.number)
        return new

    return "sent" if store.update(shared.MAILBOX, receive) else "already sent"


def mailbox(batch_id: str) -> dict[str, int]:
    """Count what the mail service received for one batch: requests, and distinct statements sent.

    Args:
        batch_id: The batch to count.

    Returns:
        The number of requests, and of distinct statements sent.
    """
    batch = store.read(shared.MAILBOX).get(batch_id, {"requests": 0, "sent": []})
    return {"requests": batch["requests"], "sent": len(batch["sent"])}


ALL: list[Callable[..., Any]] = [render_statement, send_statement]
"""Every activity a batch worker must register."""
