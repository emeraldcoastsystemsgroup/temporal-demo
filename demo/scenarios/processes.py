"""Demonstrations on other processes: branches and loops, and wrapping calls that already exist.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import time
from typing import Any

from pipeline.workflow import TASK_QUEUE as PIPELINE_QUEUE
from pipeline.workflow import FiveStepProcess
from purchase.shared import AUTO_APPROVE_LIMIT
from purchase.start import make_request, start_request

from .base import Run, Stage


async def purchase(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Run a purchase request: a loop over items, a branch on the total, a pause and a loop until confirmed.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    stage.workers_ready(run, "purchases")
    request = make_request(items=int(params.get("items", 3)), unit_price=float(params.get("unit_price", 150)))
    await start_request(stage.client, request)
    run.workflow_id = request.request_id
    total = sum(item.quantity * item.unit_price for item in request.items)
    run.say(f"Started {request.request_id}: {len(request.items)} items, ${total:,.2f} in total.", "step")
    if total >= AUTO_APPROVE_LIMIT:
        run.say("At or over the limit, so the branch will pause for a manager.")
    view = await stage.follow(run, request.request_id)
    loops = sum(1 for node in view.nodes if node.kind == "loop")
    paused = "a pause for a person, " if total >= AUTO_APPROVE_LIMIT else ""
    run.say(f"{loops} loop iterations, one branch, {paused}all in the history. "
            "A crash at any point resumes at the same iteration.", "point")  # fmt: skip


async def pipeline(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Run five plain functions, each wrapped in one line, as a durable process.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    stage.workers_ready(run, "pipeline")
    customer = f"acme{time.strftime('%H%M%S')}"
    workflow_id = f"contract-{customer}"
    await stage.client.start_workflow(
        FiveStepProcess.run, {"customer": customer}, id=workflow_id, task_queue=PIPELINE_QUEUE
    )
    run.workflow_id = workflow_id
    run.say(f"Started {workflow_id}. Each step adds a field to the record.", "step")
    await stage.follow(run, workflow_id)
    run.say("Each step's output is recorded; after a crash the next step starts from it, not from step 1.", "point")
