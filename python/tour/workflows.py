"""The order workflow: the business process, written as ordinary code.

``OrderWorkflow.run`` is the whole order process, top to bottom. Temporal records the result of every step in
the workflow's event history. If the worker running it dies, another worker reads the history, replays this
code up to the point it had reached (without running finished steps again), and carries on. That is durable
execution.

The one rule: workflow code must be deterministic, so a replay takes the same path. No clock, no random
numbers, no network or file access here: anything like that goes in an activity.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.exceptions import ActivityError, is_cancelled_exception

with workflow.unsafe.imports_passed_through():
    from blocks.cancel import WAIT_FOR_THE_STEP, stop_if_cancelled
    from blocks.human import HumanTask
    from blocks.policy import HEARTBEAT_TIMEOUT, step_options

    from . import activities
    from .shared import APPROVAL_THRESHOLD, Order

__all__ = ["HEARTBEAT_TIMEOUT", "OrderWorkflow"]

UNDO = {"charge": activities.refund_card, "reserve": activities.release_stock}
"""How to take back each step that changes another system."""


@workflow.defn
class OrderWorkflow(HumanTask):
    """Charge, reserve, wait for approval if the order is large, ship, send a receipt; undo on a "no" or a cancel.

    A person decides through the shared ``decide`` update (from ``HumanTask``), or through the ``approve`` and
    ``reject`` signals. A signal is about the whole order, so one that comes before the order asks is kept and
    answers the question when it opens. The query ``status`` reads where the order is without changing anything.
    """

    def __init__(self) -> None:
        """Start before the first step."""
        super().__init__()
        self._status = "received"
        self._reason = ""
        self._signalled: str | None = None
        self._begun: list[str] = []

    @workflow.run
    async def run(self, order: Order) -> str:
        """Run the order to the end and return a one-line outcome. A cancelled order is taken back first.

        Args:
            order: What was ordered, and by whom.

        Returns:
            How the order ended, in one line.
        """
        try:
            return await self._carry_out(order)
        except (ActivityError, asyncio.CancelledError) as error:
            if not is_cancelled_exception(error):
                raise
            await self._undo(order, "the order was cancelled")
            raise

    async def _carry_out(self, order: Order) -> str:
        """Charge, reserve, ask if the order is large, ship and send the receipt."""
        seconds = order.step_seconds

        self._status = "charging the card"
        await self._step(order, "charge", activities.charge_card, f"Charge ${order.amount:,.2f}")
        self._status = "reserving stock"
        await self._step(order, "reserve", activities.reserve_stock, "Reserve stock")

        if order.amount >= APPROVAL_THRESHOLD:
            self._status = "waiting for approval"
            decision = self._signalled or await self.ask_person(
                f"Approve order {order.order_id} for ${order.amount:,.2f}?",
                ["approve", "reject"],
                timeout=timedelta(seconds=order.approval_timeout_seconds),
                on_timeout="timed out",
            )
            if decision != "approve":
                why = (
                    "nobody approved in time"
                    if decision == "timed out"
                    else f"rejected ({self._reason or 'by a person'})"
                )
                await self._undo(order, why)
                return f"order {order.order_id} cancelled: {why}"

        self._status = "shipping"
        tracking = await workflow.execute_activity(
            activities.ship_order, order, cancellation_type=WAIT_FOR_THE_STEP, **step_options(seconds, "Ship")
        )
        self._begun.clear()  # it is on its way: a cancel that comes this late takes nothing back
        self._status = "sending the receipt"
        await workflow.execute_activity(
            activities.send_receipt, args=[order, tracking], **step_options(seconds, f"Receipt, tracking {tracking}")
        )
        self._status = "completed"
        return f"order {order.order_id} shipped, tracking {tracking}"

    async def _step(self, order: Order, name: str, step: Any, summary: str) -> None:
        """Run a step that changes another system, and note it before it starts: a cancel may cut it off midway."""
        self._begun.append(name)
        await workflow.execute_activity(
            step, order, cancellation_type=WAIT_FOR_THE_STEP, **step_options(order.step_seconds, summary)
        )
        stop_if_cancelled()

    async def _undo(self, order: Order, why: str) -> None:
        """Take back every step that began, newest first (the saga pattern). Each undo is safe to repeat."""
        self._status = "cancelling"
        while self._begun:
            name = self._begun[-1]
            label = "Undo: release stock" if name == "reserve" else f"Undo: refund ${order.amount:,.2f}"
            await workflow.execute_activity(UNDO[name], order, **step_options(order.step_seconds, label))
            self._begun.pop()  # only once it is undone: a cancel in the middle of an undo leaves it for the next try
        self._status = f"cancelled: {why}"

    def _signal(self, choice: str) -> None:
        """Take a person's decision from a signal: now if the order is asking, otherwise when it asks."""
        if self._question is None:
            self._signalled = self._signalled or choice
        self._record(choice)

    @workflow.signal
    def approve(self) -> None:
        """Accept a person's approval (the command-line route; the screen uses ``decide``)."""
        self._signal("approve")

    @workflow.signal
    def reject(self, reason: str) -> None:
        """Accept a person's rejection, with a reason.

        Args:
            reason: Why the order was rejected.
        """
        self._reason = reason
        self._signal("reject")

    @workflow.query
    def status(self) -> str:
        """Where the order is now, in words. Answered by a worker from the workflow's state."""
        return self._status
