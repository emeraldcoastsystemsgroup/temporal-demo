"""The order workflow and its steps in Java, against those in Python: the same order must go the same way.

Each test runs three times: the workflow and the steps in Java; the workflow in Java with the steps in Python; and the
workflow in Python with the steps in Java. The fourth pairing, all in Python, is ``tests/test_order_workflow.py``.
The cancel tests at the end run the workflow in Java with the scripted steps of ``tests/test_cancel.py``.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import dataclasses
import uuid
import zlib
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from temporalio.client import Client, WorkflowFailureError, WorkflowHandle, WorkflowUpdateFailedError
from temporalio.exceptions import ApplicationError, CancelledError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from tour import activities, shared
from tour.shared import Order

from .languages import asked, java_missing, java_worker, own_server, steps_on
from .test_cancel import Steps, cancel_asked, how_it_ended

FAST = 0.01  # seconds per step: quiet, and skips the ledger (load-test mode)
SLOW = 1.0  # seconds per step: prints and uses the ledger, like the tour


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone, in place of the session's (see ``own_server``)."""
    async with own_server() as environment:
        yield environment


@pytest.fixture(scope="module")
def bank(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The folder of the pretend bank and carrier that the Java worker and the Python steps of this file share."""
    return tmp_path_factory.mktemp("tour")


@pytest.fixture(scope="module")
async def java(env: WorkflowEnvironment, bank: Path) -> AsyncIterator[str]:
    """Run the order worker in Java for the tests of this file; yields its task queue."""
    if missing := java_missing():
        pytest.skip(missing)
    async with java_worker(env, "tour.Worker", "--slots", "8", TOUR_STATE=str(bank)) as queue:
        yield queue


@pytest.fixture(autouse=True)
def one_bank(state_dir: Path, bank: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Point the Python steps at the bank and the carrier that the Java worker uses."""
    monkeypatch.setattr(shared, "STATE_DIR", bank)
    monkeypatch.setattr(shared, "LEDGER", bank / "ledger.json")
    monkeypatch.setattr(shared, "CARRIER_DOWN", bank / "carrier-down")


@dataclass(frozen=True)
class Orders:
    """Where orders are started in one pairing of languages.

    Attributes:
        client: The connection to the test's Temporal Service.
        queue: The task queue of the worker whose language runs the workflow.
        steps: The task queue of the worker whose language runs the steps, where it is another.
    """

    client: Client
    queue: str
    steps: str | None

    async def start(self, order: Order) -> WorkflowHandle[Any, str]:
        """Start an order.

        Args:
            order: The order.

        Returns:
            The order's handle.
        """
        return await self.client.start_workflow(
            "OrderWorkflow",
            order,
            id=order.order_id,
            task_queue=self.queue,
            memo=steps_on(self.steps),
            result_type=str,
        )


PAIRINGS = [("java", "java"), ("java", "python"), ("python", "java")]
"""Which language runs the workflow, and which runs the steps."""


@pytest.fixture(params=PAIRINGS, ids=lambda pairing: f"{pairing[0]} workflow, {pairing[1]} steps")
def orders(request: pytest.FixtureRequest, env: WorkflowEnvironment, java: str, order_worker: str) -> Orders:
    """One pairing of languages for a test."""
    queues = {"java": java, "python": order_worker}
    workflow, steps = (queues[language] for language in request.param)
    return Orders(env.client, workflow, None if steps == workflow else steps)


@pytest.fixture
def python(env: WorkflowEnvironment, order_worker: str) -> Orders:
    """The workflow and the steps in Python, to compare a pairing with."""
    return Orders(env.client, order_worker, None)


def _order(amount: float, step_seconds: float = FAST, approval_timeout: int = 120) -> Order:
    """Make an order with short steps."""
    return Order(f"order-test-{uuid.uuid4().hex[:8]}", "test@example.com", amount, step_seconds, approval_timeout)


def _tracking(order: Order) -> str:
    """Work out the tracking number the carrier gives an order."""
    return f"TRK-{zlib.crc32(order.order_id.encode()) % 1_000_000:06d}"


async def _wait_for_status(handle: WorkflowHandle[Any, str], wanted: str) -> None:
    """Wait until an order says it has this status."""
    for _ in range(400):
        if await handle.query("status") == wanted:
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"never reached {wanted!r}")


async def _refused(handle: WorkflowHandle[Any, str], choice: str) -> tuple[str, str | None]:
    """Send a decision that the order must refuse, and return the message and the type of the refusal."""
    with pytest.raises(WorkflowUpdateFailedError) as refused:
        await handle.execute_update("decide", choice)
    cause = refused.value.cause
    assert isinstance(cause, ApplicationError)
    return cause.message, cause.type


async def test_a_small_order_asks_for_the_same_steps_as_in_python(orders: Orders, python: Orders) -> None:
    order = _order(50)
    ours = await python.start(order)
    assert await ours.result() == f"order {order.order_id} shipped, tracking {_tracking(order)}"
    theirs = await orders.start(order)  # the same order again, once the first has ended
    assert await theirs.result() == await ours.result()
    assert await theirs.query("status") == "completed"
    assert asked(await theirs.fetch_history()) == asked(await ours.fetch_history())


async def test_a_large_order_asks_a_person_the_same_question(orders: Orders, python: Orders) -> None:
    order = _order(5000)
    handles = []
    for side in (python, orders):
        handle = await side.start(order)
        await _wait_for_status(handle, "waiting for approval")
        question = await handle.query("awaiting")
        assert question == {
            "question": f"Approve order {order.order_id} for $5,000.00?",
            "options": ["approve", "reject"],
            "timeout_seconds": 120.0,
        }
        assert await handle.execute_update("decide", "approve", result_type=str) == "recorded: approve"
        assert "shipped" in await handle.result()
        assert await handle.query("awaiting") is None
        handles.append(handle)
    assert asked(await handles[1].fetch_history()) == asked(await handles[0].fetch_history())


async def test_a_rejected_order_is_taken_back_the_same_way(orders: Orders, python: Orders) -> None:
    order = _order(5000)
    handles = []
    for side in (python, orders):
        handle = await side.start(order)
        await _wait_for_status(handle, "waiting for approval")
        await handle.signal("reject", "fraud check")
        assert await handle.result() == f"order {order.order_id} cancelled: rejected (fraud check)"
        assert await handle.query("status") == "cancelled: rejected (fraud check)"
        handles.append(handle)
    said = asked(await handles[1].fetch_history())
    assert said == asked(await handles[0].fetch_history())
    assert [entry[2] for entry in said if entry[0] == "step"][2:] == ["Undo: release stock", "Undo: refund $5,000.00"]


async def test_a_reject_signal_sent_before_the_order_asks_is_kept(orders: Orders) -> None:
    handle = await orders.start(_order(5000, step_seconds=SLOW))
    await handle.signal("reject", "customer changed their mind")  # while the card is being charged
    assert (await handle.result()).endswith("cancelled: rejected (customer changed their mind)")


async def test_an_approve_signal_sent_early_ships_without_a_wait(orders: Orders) -> None:
    handle = await orders.start(_order(5000, step_seconds=SLOW, approval_timeout=3600))
    await handle.signal("approve")
    assert "shipped" in await handle.result()
    assert not [entry for entry in asked(await handle.fetch_history()) if entry[0] == "timer"]


async def test_a_decision_is_refused_in_the_same_words(orders: Orders, python: Orders) -> None:
    refusals = []
    for side in (python, orders):
        handle = await side.start(_order(5000, step_seconds=SLOW))
        early = await _refused(handle, "approve")
        await _wait_for_status(handle, "waiting for approval")
        wrong = await _refused(handle, "maybe")
        await handle.execute_update("decide", "approve")
        assert "shipped" in await handle.result()
        refusals.append((early, wrong))
    assert refusals[1] == refusals[0]
    assert refusals[0][0] == ("nothing is waiting for a decision", "ValueError")
    assert refusals[0][1] == ("'maybe' is not one of ['approve', 'reject']", "ValueError")


async def test_a_cancelled_order_is_refunded_and_restocked(orders: Orders) -> None:
    order = _order(5000, step_seconds=SLOW, approval_timeout=3600)
    handle = await orders.start(order)
    await _wait_for_status(handle, "waiting for approval")
    await handle.cancel()
    with pytest.raises(WorkflowFailureError) as ended:
        await handle.result()
    assert isinstance(ended.value.cause, CancelledError)
    assert await how_it_ended(handle) == "CANCELED"
    entry = activities.ledger_entry(order.order_id)
    assert entry is not None and (entry["charged"], entry["refunded"]) == (5000.0, 5000.0)
    steps = [entry[1] for entry in asked(await handle.fetch_history()) if entry[0] == "step"]
    assert steps == ["charge_card", "reserve_stock", "release_stock", "refund_card"]


async def test_an_unapproved_order_times_out_and_is_refunded_once(orders: Orders) -> None:
    order = _order(5000, step_seconds=SLOW, approval_timeout=3600)
    handle = await orders.start(order)
    assert (await handle.result()).endswith("cancelled: nobody approved in time")  # the test server skips the hour
    entry = activities.ledger_entry(order.order_id)
    assert entry is not None
    assert {**entry, "at": ""} == {"charged": 5000.0, "at": "", "refunded": 5000.0, "requests": 1}
    timers = [entry for entry in asked(await handle.fetch_history()) if entry[0] == "timer"]
    assert timers == [("timer", f"deadline for: Approve order {order.order_id} for $5,000.00?", 3600.0)]


async def test_shipping_retries_through_a_carrier_outage_with_the_same_failure(orders: Orders, bank: Path) -> None:
    (bank / "carrier-down").touch()
    try:
        handle = await orders.start(_order(75))
        await _wait_for_status(handle, "shipping")
        await asyncio.sleep(2)  # a few failed attempts
        pending = (await handle.describe()).raw_description.pending_activities
        assert pending and pending[0].activity_type.name == "ship_order"
        assert pending[0].attempt >= 2
        failure = pending[0].last_failure
        assert failure.message == "carrier API returned 503 Service Unavailable"
        assert failure.application_failure_info.type == "CarrierUnavailableError"
    finally:
        (bank / "carrier-down").unlink()
    assert "shipped" in await handle.result()


async def test_both_languages_write_one_ledger_and_neither_loses_a_charge(orders: Orders, python: Orders) -> None:
    ours = [_order(20 + number, step_seconds=SLOW) for number in range(6)]
    theirs = [dataclasses.replace(order, order_id=f"{order.order_id}-b") for order in ours]
    handles = [await python.start(order) for order in ours] + [await orders.start(order) for order in theirs]
    for handle in handles:
        assert "shipped" in await handle.result()
    for order in ours + theirs:
        entry = activities.ledger_entry(order.order_id)
        assert entry is not None and entry["charged"] == order.amount, f"the charge of {order.order_id} is there"


async def cancel_during(client: Client, java: str, steps: Steps) -> WorkflowHandle[Any, str]:
    """Start a small order in Java, cancel it in the middle of the held step, and wait until it has closed.

    Args:
        client: The connection to the test's Temporal Service.
        java: The task queue of the Java worker, which runs the workflow.
        steps: The scripted steps, which a Python worker runs.

    Returns:
        The closed order.
    """
    order = Order(f"order-cancel-{uuid.uuid4().hex[:8]}", "test@example.com", 50.0, step_seconds=1.0)
    async with Worker(client, task_queue=order.order_id, activities=steps.all()):
        handle = await client.start_workflow(
            "OrderWorkflow", order, id=order.order_id, task_queue=java, memo=steps_on(order.order_id), result_type=str
        )
        await asyncio.wait_for(steps.begun.wait(), 20)
        await handle.cancel()
        if not steps.hears_the_cancel:
            while not await cancel_asked(handle):
                await asyncio.sleep(0.05)
            steps.go_on.set()
        try:
            await handle.result()
        except WorkflowFailureError as error:
            assert isinstance(error.cause, CancelledError)
    return handle


@pytest.mark.parametrize(
    ("held", "taken_back"),
    [
        ("charge_card", ["refund_card"]),
        ("reserve_stock", ["release_stock", "refund_card"]),
        ("ship_order", ["release_stock", "refund_card"]),
    ],
)
async def test_in_java_a_step_that_a_cancel_stops_is_taken_back(
    env: WorkflowEnvironment, java: str, held: str, taken_back: list[str]
) -> None:
    steps = Steps(held, hears_the_cancel=True)
    assert await how_it_ended(await cancel_during(env.client, java, steps)) == "CANCELED"
    assert steps.done[-len(taken_back) :] == taken_back
    assert held not in steps.done and "send_receipt" not in steps.done


@pytest.mark.parametrize("held", ["charge_card", "reserve_stock"])
async def test_in_java_a_step_that_finishes_after_the_cancel_is_taken_back_too(
    env: WorkflowEnvironment, java: str, held: str
) -> None:
    steps = Steps(held, hears_the_cancel=False)
    assert await how_it_ended(await cancel_during(env.client, java, steps)) == "CANCELED"
    assert held in steps.done and steps.done[-1] == "refund_card"
    assert "ship_order" not in steps.done


async def test_in_java_a_cancel_that_comes_too_late_to_stop_the_parcel_takes_nothing_back_and_sends_the_receipt(
    env: WorkflowEnvironment, java: str
) -> None:
    steps = Steps("ship_order", hears_the_cancel=False)
    handle = await cancel_during(env.client, java, steps)
    assert steps.done == ["charge_card", "reserve_stock", "ship_order", "send_receipt"]
    assert await handle.query("status") == "completed"
    # The one place where the two cannot be the same: the Python order ends as completed, with its result. Java's SDK
    # ends every workflow that was asked to cancel as cancelled, whatever its code returns.
    assert await how_it_ended(handle) == "CANCELED"


async def test_in_java_a_cancel_during_the_receipt_does_not_refund_a_shipped_order(
    env: WorkflowEnvironment, java: str
) -> None:
    steps = Steps("send_receipt", hears_the_cancel=True)
    assert await how_it_ended(await cancel_during(env.client, java, steps)) == "CANCELED"
    assert steps.done == ["charge_card", "reserve_stock", "ship_order"]
