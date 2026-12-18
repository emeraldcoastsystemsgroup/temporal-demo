"""The activity that starts a workflow for every open ticket that has none.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from typing import Any

from temporalio import activity
from temporalio.service import RPCError, RPCStatusCode

from blocks.inbox import Message

from .door import deliver
from .shared import workflow_id


@activity.defn
async def find_unknown(listed: list[dict[str, Any]]) -> list[int]:
    """Start a workflow for every ticket that has none, running or ended.

    Args:
        listed: The open tickets, as the ticket system describes them.

    Returns:
        The numbers of the tickets that were unknown.
    """
    client, unknown = activity.client(), []
    for issue in listed:
        try:
            await client.get_workflow_handle(workflow_id(issue["number"])).describe()
        except RPCError as error:
            if error.status != RPCStatusCode.NOT_FOUND:
                raise
            if await deliver(client, issue, Message(f"sweep-{issue['number']}", "opened")):
                unknown.append(issue["number"])
    return unknown
