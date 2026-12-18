"""Brings the news about a ticket to its workflow, and starts the workflow when there is none yet.

Both are one request to Temporal (Signal-With-Start), so it does not matter which message comes first, whether one comes
twice, or how many receivers run: a ticket has one workflow.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from typing import Any

from temporalio.client import Client
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError

from blocks.inbox import Message
from connect.hooks import News

from .shared import QUEUE, ROBOT, WORKFLOW, Ticket, workflow_id


def message_about(news: News) -> Message | None:
    """Read what a delivery means for a ticket.

    Args:
        news: The delivery.

    Returns:
        The message for the workflow, or None when it is of no interest.
    """
    data = news.data
    if (data.get("sender") or {}).get("login") == ROBOT and news.event != "issues.opened":
        return None  # the workflow's own work
    match news.event:
        case "issues.opened":
            return Message(news.id, "opened")
        case "issues.closed":
            return Message(news.id, "closed", {"by": data["sender"]["login"]})
        case "issue_comment.created":
            return comment(data["comment"])
    return None


def comment(written: dict[str, Any]) -> Message:
    """Make the message for a comment. Its id is the comment's own, so it counts once however it was found.

    Args:
        written: The comment, as the ticket system describes it.

    Returns:
        The message.
    """
    said = {"by": written["user"]["login"], "text": written["body"]}
    return Message(f"comment-{written['id']}", "comment", said)


def ticket_of(issue: dict[str, Any]) -> Ticket:
    """Read a ticket.

    Args:
        issue: The ticket, as the ticket system describes it.

    Returns:
        What the workflow has to know.
    """
    return Ticket(issue["number"], issue["title"], issue["user"]["login"], issue["html_url"])


async def deliver(client: Client, issue: dict[str, Any], message: Message) -> bool:
    """Give a message to the ticket's workflow, and start it first when it does not run.

    Args:
        client: The connection to Temporal.
        issue: The ticket, as the ticket system describes it.
        message: The message.

    Returns:
        False when the workflow has ended: a ticket is worked on once.
    """
    ticket = ticket_of(issue)
    try:
        await client.start_workflow(
            WORKFLOW,
            ticket,
            id=workflow_id(ticket.number),
            task_queue=QUEUE,
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            start_signal="message",
            start_signal_args=[message],
            static_summary=f"#{ticket.number} {ticket.title}",
        )
    except WorkflowAlreadyStartedError:
        return False
    return True
