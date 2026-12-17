"""The two activities: run one step of an n8n run, and send a run to n8n again after n8n was gone.

Both speak to ``attach.cjs`` inside n8n. It remembers the steps that are running and done, so an attempt that is
repeated joins the step or gets its result.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import os
from collections.abc import Callable
from dataclasses import asdict
from typing import Any
from urllib.parse import quote

import httpx
from temporalio import activity
from temporalio.exceptions import ApplicationError

from blocks.work import heartbeats

from .shared import Again, Finished

UNKNOWN = "UnknownRun"
"""The error type that says: n8n was restarted and does not know this run any more."""


def _address() -> str:
    """Find the wrapper's address: ``N8N_ATTACHED``, or n8n's own pod. The run's id is added to each path.

    Returns:
        The address.
    """
    return os.environ.get("N8N_ATTACHED", "http://127.0.0.1:5699")


async def _ask(path: str, body: Any = None) -> dict[str, Any]:
    """One request to n8n. While n8n is down this fails, and Temporal tries again."""
    run = quote(activity.info().workflow_id or "", safe="")
    async with httpx.AsyncClient(base_url=_address(), timeout=None) as http, heartbeats():
        try:
            answer = await http.post(f"/runs/{run}{path}", json=body)
        except httpx.TransportError:
            raise ApplicationError("n8n does not answer", type="N8nDown") from None
    found: dict[str, Any] = answer.json()
    if answer.is_error:
        raise ApplicationError(found["reason"], type="N8nDown")
    return found


@activity.defn
async def run_node(number: int) -> Finished:
    """Let n8n run one step, and wait for what it gives.

    Args:
        number: The step's number in the run, from 0.

    Returns:
        The node that ran, what it returned, and the node that follows.
    """
    answer = await _ask(f"/steps/{number}")
    status = answer.pop("status")
    if status == "done":
        return Finished(**answer)
    if status == "failed":  # a system was not there: Temporal decides when to try again
        raise ApplicationError(answer["reason"], type="NodeFailed")
    if status == "unknown":
        raise ApplicationError("n8n was restarted and does not know this run", type=UNKNOWN, non_retryable=True)
    raise ApplicationError(answer["reason"], type="RunEnded", non_retryable=True)


@activity.defn
async def run_again(again: Again) -> None:
    """Send the run's request to n8n again, with the outputs that are recorded.

    Args:
        again: The request that started the run, and the outputs that are recorded.
    """
    await _ask("", asdict(again))


ALL: list[Callable[..., Any]] = [run_node, run_again]
"""Every activity a worker on the n8n task queue must register."""
