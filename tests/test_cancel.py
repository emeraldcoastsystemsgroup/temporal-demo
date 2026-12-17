"""Cancelling an order in the middle of a step: nothing is lost, and nothing is taken back that was already sent.

The steps here are scripted, so that a test decides when each one finishes and whether it hears of the cancel. The
tests have a server of their own: on the SDK's test server, a step that was cut off stops time skipping for good.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Callable
from typing import Any

import pytest
from temporalio import activity
from temporalio.client import Client, WorkflowFailureError, WorkflowHandle
from temporalio.exceptions import CancelledError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from live.order import LiveOrderWorkflow
from tour.shared import Order
from tour.workflows import OrderWorkflow

STEPS = ["charge_card", "reserve_stock", "ship_order", "send_receipt", "release_stock", "refund_card"]
ORDERS = pytest.mark.parametrize("kind", [OrderWorkflow, LiveOrderWorkflow])


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone."""
    async with await WorkflowEnvironment.start_time_skipping() as environment:
        yield environment


class Steps:
    """The steps of an order. One of them stays in the middle of its work until the test lets it go on."""

    def __init__(self, held: str, hears_the_cancel: bool) -> None:
        """Prepare the steps.

        Args:
            held: The step that stays in the middle of its work.
            hears_the_cancel: Whether that step stops on a cancel. If not, it finishes when the test lets it.
        """
        self.held, self.hears_the_cancel = held, hears_the_cancel
        self.begun, self.go_on = asyncio.Event(), asyncio.Event()
        self.done: list[str] = []

    async def _hold(self) -> None:
        """Wait in the middle of the work; a heartbeat is how a running step hears of a cancel."""
        self.begun.set()
        while not self.go_on.is_set():
            if self.hears_the_cancel:
                activity.heartbeat()
            await asyncio.sleep(0.05)

    def all(self) -> list[Callable[..., Any]]:
        """Make an activity for every step."""

        def make(name: str) -> Callable[..., Any]:
            """Make one step, which notes that it finished."""

            @activity.defn(name=name)
            async def step(*_given: Any) -> str | None:
                """Do nothing but finish, when it may."""
                if name == self.held:
                    await self._hold()
                self.done.append(name)
                return f"result of {name}" if name in STEPS[:3] else None

            return step

        return [make(name) for name in STEPS]


async def cancel_during(client: Client, kind: type, steps: Steps) -> WorkflowHandle[Any, str]:
    """Start a small order, cancel it in the middle of the held step, and wait until it has closed.

    Args:
        client: The connection to the test's Temporal Service.
        kind: The order workflow.
        steps: The scripted steps.

    Returns:
        The closed order.
    """
    order = Order(f"order-cancel-{uuid.uuid4().hex[:8]}", "test@example.com", 50.0, step_seconds=1.0)
    async with Worker(client, task_queue=order.order_id, workflows=[kind], activities=steps.all()):
        handle = await client.start_workflow(
            kind.__name__, order, id=order.order_id, task_queue=order.order_id, result_type=str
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


async def cancel_asked(handle: WorkflowHandle[Any, str]) -> bool:
    """Whether the workflow has asked its running step to stop.

    Args:
        handle: The order.
    """
    events = (await handle.fetch_history()).events
    return any(event.HasField("activity_task_cancel_requested_event_attributes") for event in events)


async def how_it_ended(handle: WorkflowHandle[Any, str]) -> str:
    """Read how an order ended.

    Args:
        handle: The order.
    """
    status = (await handle.describe()).status
    assert status is not None
    return status.name


@ORDERS
@pytest.mark.parametrize(
    ("held", "taken_back"),
    [
        ("charge_card", ["refund_card"]),
        ("reserve_stock", ["release_stock", "refund_card"]),
        ("ship_order", ["release_stock", "refund_card"]),
    ],
)
async def test_a_step_that_a_cancel_stops_is_taken_back(
    env: WorkflowEnvironment, kind: type, held: str, taken_back: list[str]
) -> None:
    steps = Steps(held, hears_the_cancel=True)
    assert await how_it_ended(await cancel_during(env.client, kind, steps)) == "CANCELED"
    assert steps.done[-len(taken_back) :] == taken_back
    assert held not in steps.done and "send_receipt" not in steps.done


@ORDERS
@pytest.mark.parametrize("held", ["charge_card", "reserve_stock"])
async def test_a_step_that_finishes_after_the_cancel_is_taken_back_too(
    env: WorkflowEnvironment, kind: type, held: str
) -> None:
    steps = Steps(held, hears_the_cancel=False)
    assert await how_it_ended(await cancel_during(env.client, kind, steps)) == "CANCELED"
    assert held in steps.done and steps.done[-1] == "refund_card"
    assert "ship_order" not in steps.done


@ORDERS
async def test_a_cancel_that_comes_too_late_to_stop_the_parcel_takes_nothing_back(
    env: WorkflowEnvironment, kind: type
) -> None:
    steps = Steps("ship_order", hears_the_cancel=False)
    assert await how_it_ended(await cancel_during(env.client, kind, steps)) == "COMPLETED"
    assert steps.done == ["charge_card", "reserve_stock", "ship_order", "send_receipt"]


@ORDERS
async def test_a_cancel_during_the_receipt_does_not_refund_a_shipped_order(
    env: WorkflowEnvironment, kind: type
) -> None:
    steps = Steps("send_receipt", hears_the_cancel=True)
    assert await how_it_ended(await cancel_during(env.client, kind, steps)) == "CANCELED"
    assert steps.done == ["charge_card", "reserve_stock", "ship_order"]
