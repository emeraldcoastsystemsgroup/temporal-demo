"""The order workflow, end to end, on the SDK's test server with the real activities.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import uuid
from pathlib import Path

import pytest
from temporalio.client import WorkflowFailureError, WorkflowHandle, WorkflowUpdateFailedError
from temporalio.exceptions import CancelledError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer

from tools import record_histories as histories
from tour import activities
from tour.shared import Order
from tour.workflows import OrderWorkflow

FAST = 0.01  # seconds per step: quiet, and skips the ledger (load-test mode)
SLOW = 1.0  # seconds per step: prints and uses the ledger, like the tour


def _order(amount: float, step_seconds: float = FAST, approval_timeout: int = 120) -> Order:
    """Make an order with short steps."""
    return Order(f"order-test-{uuid.uuid4().hex[:8]}", "test@example.com", amount, step_seconds, approval_timeout)


async def _start(env: WorkflowEnvironment, queue: str, order: Order) -> WorkflowHandle[OrderWorkflow, str]:
    """Start an order on the test's own queue."""
    return await env.client.start_workflow(OrderWorkflow.run, order, id=order.order_id, task_queue=queue)


async def _wait_for_status(handle: WorkflowHandle[OrderWorkflow, str], wanted: str) -> None:
    """Wait until an order says it has this status."""
    for _ in range(200):
        if await handle.query(OrderWorkflow.status) == wanted:
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"never reached {wanted!r}")


async def test_small_order_ships(env: WorkflowEnvironment, order_worker: str) -> None:
    order = _order(50)
    result = await (await _start(env, order_worker, order)).result()
    assert result.startswith(f"order {order.order_id} shipped, tracking TRK-")


async def test_large_order_ships_after_approval(env: WorkflowEnvironment, order_worker: str) -> None:
    handle = await _start(env, order_worker, _order(5000))
    await _wait_for_status(handle, "waiting for approval")
    await handle.signal(OrderWorkflow.approve)
    assert "shipped" in await handle.result()


async def test_rejected_order_is_cancelled_with_its_reason(env: WorkflowEnvironment, order_worker: str) -> None:
    handle = await _start(env, order_worker, _order(5000))
    await _wait_for_status(handle, "waiting for approval")
    await handle.signal(OrderWorkflow.reject, "fraud check")
    assert (await handle.result()).endswith("cancelled: rejected (fraud check)")


async def test_a_reject_signal_sent_before_the_order_asks_is_kept(env: WorkflowEnvironment, order_worker: str) -> None:
    handle = await _start(env, order_worker, _order(5000, step_seconds=SLOW))
    await handle.signal(OrderWorkflow.reject, "customer changed their mind")  # while the card is being charged
    assert (await handle.result()).endswith("cancelled: rejected (customer changed their mind)")


async def test_an_approve_signal_sent_early_ships_without_a_wait(env: WorkflowEnvironment, order_worker: str) -> None:
    handle = await _start(env, order_worker, _order(5000, step_seconds=SLOW, approval_timeout=3600))
    await handle.signal(OrderWorkflow.approve)
    assert "shipped" in await handle.result()
    events = [event.WhichOneof("attributes") for event in (await handle.fetch_history()).events]
    assert "timer_started_event_attributes" not in events, "it never waited for a person"


async def test_the_decide_update_refuses_while_nothing_is_asked(env: WorkflowEnvironment, order_worker: str) -> None:
    handle = await _start(env, order_worker, _order(5000, step_seconds=SLOW))
    with pytest.raises(WorkflowUpdateFailedError) as refused:
        await handle.execute_update(OrderWorkflow.decide, "approve")
    assert "nothing is waiting" in str(refused.value.cause)
    await _wait_for_status(handle, "waiting for approval")
    await handle.execute_update(OrderWorkflow.decide, "approve")
    assert "shipped" in await handle.result()


async def test_a_cancelled_order_is_refunded_and_restocked(
    env: WorkflowEnvironment, order_worker: str, state_dir: Path
) -> None:
    order = _order(5000, step_seconds=SLOW, approval_timeout=3600)
    handle = await _start(env, order_worker, order)
    await _wait_for_status(handle, "waiting for approval")
    await handle.cancel()
    with pytest.raises(WorkflowFailureError) as ended:
        await handle.result()
    assert isinstance(ended.value.cause, CancelledError)
    entry = activities.ledger_entry(order.order_id)
    assert entry is not None and (entry["charged"], entry["refunded"]) == (5000.0, 5000.0)
    done = [
        event.activity_task_scheduled_event_attributes.activity_type.name
        for event in (await handle.fetch_history()).events
        if event.HasField("activity_task_scheduled_event_attributes")
    ]
    assert done == ["charge_card", "reserve_stock", "release_stock", "refund_card"]


async def test_unapproved_order_times_out_and_is_refunded_once(
    env: WorkflowEnvironment, order_worker: str, state_dir: Path
) -> None:
    order = _order(5000, step_seconds=SLOW, approval_timeout=3600)
    result = await (await _start(env, order_worker, order)).result()  # the test server skips the hour
    assert result.endswith("cancelled: nobody approved in time")
    assert activities.ledger_entry(order.order_id) == {
        "charged": 5000.0,
        "at": activities.ledger_entry(order.order_id)["at"],  # type: ignore[index]
        "refunded": 5000.0,
        "requests": 1,
    }


async def test_shipping_retries_through_a_carrier_outage(
    env: WorkflowEnvironment, order_worker: str, state_dir: Path
) -> None:
    (state_dir / "carrier-down").touch()
    handle = await _start(env, order_worker, _order(75))
    await _wait_for_status(handle, "shipping")
    await asyncio.sleep(2)  # a few failed attempts
    description = await handle.describe()
    pending = description.raw_description.pending_activities
    assert pending and pending[0].activity_type.name == "ship_order"
    assert pending[0].attempt >= 2
    assert "503" in pending[0].last_failure.message
    (state_dir / "carrier-down").unlink()
    assert "shipped" in await handle.result()


async def test_record_the_order_history(env: WorkflowEnvironment, order_worker: str) -> None:
    """Run a large order to its end, replay what it recorded, and keep it when histories are recorded."""
    handle = await _start(env, order_worker, _order(5000))
    await _wait_for_status(handle, "waiting for approval")
    await handle.signal(OrderWorkflow.approve)
    await handle.result()
    history = await handle.fetch_history()
    await Replayer(workflows=[OrderWorkflow]).replay_workflow(history)
    if histories.recording():
        histories.save("order", history)


async def test_the_shared_decide_update_approves_an_order(env: WorkflowEnvironment, order_worker: str) -> None:
    handle = await _start(env, order_worker, _order(5000))
    await _wait_for_status(handle, "waiting for approval")
    question = await handle.query(OrderWorkflow.awaiting)
    assert question is not None and question["options"] == ["approve", "reject"]
    await handle.execute_update(OrderWorkflow.decide, "approve")
    assert "shipped" in await handle.result()
