"""The purchase request: a loop, a branch, a pause for a person, and a loop until the supplier confirms.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import uuid

import pytest
from temporalio.client import WorkflowHandle, WorkflowUpdateFailedError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer

from purchase.shared import LineItem, PurchaseRequest
from purchase.workflows import PurchaseWorkflow
from tools import record_histories as histories


def _request(unit_price: float, items: int = 3, timeout: int = 300) -> PurchaseRequest:
    """Make a purchase request with equal lines."""
    return PurchaseRequest(
        request_id=f"purchase-test-{uuid.uuid4().hex[:8]}",
        requester="pat@example.com",
        items=[LineItem(f"SKU-{number}", 1, unit_price) for number in range(items)],
        step_seconds=0.01,
        approval_timeout_seconds=timeout,
        supplier_checks_needed=3,
    )


async def _start(env: WorkflowEnvironment, queue: str, request: PurchaseRequest) -> WorkflowHandle:  # type: ignore[type-arg]
    """Start a request on the test's own queue."""
    return await env.client.start_workflow(PurchaseWorkflow.run, request, id=request.request_id, task_queue=queue)


async def _wait_for_question(handle: WorkflowHandle) -> dict:  # type: ignore[type-arg]
    """Wait until a request asks a person, and return the question."""
    for _ in range(200):
        if question := await handle.query(PurchaseWorkflow.awaiting):
            return question  # type: ignore[no-any-return]
        await asyncio.sleep(0.05)
    raise AssertionError("never asked a person")


async def test_under_the_limit_is_approved_by_policy(env: WorkflowEnvironment, purchase_worker: str) -> None:
    result = await (await _start(env, purchase_worker, _request(150))).result()
    assert result["decision"] == "approve"
    assert result["total"] == 450.0
    assert result["supplier_checks"] == 3  # loop 2 ran until the supplier confirmed


async def test_over_the_limit_pauses_until_a_manager_approves(env: WorkflowEnvironment, purchase_worker: str) -> None:
    handle = await _start(env, purchase_worker, _request(600))
    question = await _wait_for_question(handle)
    assert question["options"] == ["approve", "reject"]
    assert "$1,800.00" in question["question"]
    assert await handle.execute_update(PurchaseWorkflow.decide, "approve") == "recorded: approve"
    result = await handle.result()
    assert result["decision"] == "approve" and result["po"].startswith("PO-")


async def test_a_choice_that_is_not_offered_is_refused(env: WorkflowEnvironment, purchase_worker: str) -> None:
    handle = await _start(env, purchase_worker, _request(600))
    await _wait_for_question(handle)
    with pytest.raises(WorkflowUpdateFailedError):
        await handle.execute_update(PurchaseWorkflow.decide, "maybe")
    await handle.execute_update(PurchaseWorkflow.decide, "reject")
    assert (await handle.result())["decision"] == "reject"


async def test_nobody_deciding_rejects_at_the_deadline(env: WorkflowEnvironment, purchase_worker: str) -> None:
    result = await (await _start(env, purchase_worker, _request(600, timeout=86_400))).result()  # a day, skipped
    assert result["decision"] == "reject"


async def test_the_loop_checks_every_item(env: WorkflowEnvironment, purchase_worker: str) -> None:
    handle = await _start(env, purchase_worker, _request(100, items=5))
    await handle.result()
    events = [event async for event in handle.fetch_history_events()]
    checked = [
        event
        for event in events
        if event.HasField("activity_task_scheduled_event_attributes")
        and event.activity_task_scheduled_event_attributes.activity_type.name == "check_item"
    ]
    assert len(checked) == 5


async def test_record_the_purchase_history(env: WorkflowEnvironment, purchase_worker: str) -> None:
    """Run a request over the limit to its end, replay it, and keep it when histories are recorded."""
    handle = await _start(env, purchase_worker, _request(600))
    await _wait_for_question(handle)
    await handle.execute_update(PurchaseWorkflow.decide, "approve")
    await handle.result()
    history = await handle.fetch_history()
    await Replayer(workflows=[PurchaseWorkflow]).replay_workflow(history)
    if histories.recording():
        histories.save("purchase", history)
