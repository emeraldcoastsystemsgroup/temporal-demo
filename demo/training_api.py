"""The training page's API: what the table of a run holds, and what the run holds.

GET  /api/training/{run}     the versions of the run's Delta Lake table, and the run's own record

The two are asked separately, because they are kept separately: the table by Delta Lake, in files, and the record by
the run's workflow, in Temporal. Neither knows what the other holds.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import re
from typing import Any

from fastapi import APIRouter, HTTPException, Request
from temporalio.client import Client, WorkflowQueryFailedError
from temporalio.service import RPCError

from training import data
from training.workflows import TrainingWorkflow

from .scenarios.training import AGAIN

router = APIRouter(prefix="/api/training")

NAME = re.compile(r"[\w-]+")
"""What the name of a run may be made of. The name is also the name of a folder."""

ASK_WITHIN = 3
"""How long a run may take to answer, in seconds. A run answers only while a training worker runs."""


@router.get("/{run}")
async def held(request: Request, run: str) -> dict[str, Any]:
    """Return what the table of a run holds, and what the run holds.

    Args:
        request: The web request.
        run: The run's name, which is its workflow id.

    Returns:
        The versions of the table, the oldest first, and the run's record, or None while no worker answers for it.

    Raises:
        HTTPException: The name is not the name of a run.
    """
    if not NAME.fullmatch(run):
        raise HTTPException(404, f"no run {run!r}")
    client: Client = request.app.state.scenarios.stage.client
    try:
        record = await asyncio.wait_for(client.get_workflow_handle(run).query(TrainingWorkflow.record), ASK_WITHIN)
    except (RPCError, TimeoutError, WorkflowQueryFailedError):
        record = None
    # A run that is trained for comparison reads the table of the run it is compared with.
    table = record["table"] if record else data.address(run.removesuffix(AGAIN))
    try:
        versions = await asyncio.to_thread(data.versions, table)
    except data.NotThereError:
        versions = []
    return {"run": run, "table": versions, "record": record}
