"""From an order to its invoice, across five systems.

    reserve the stock      warehouse
    charge the card        payment provider, through the payments worker
    book the parcel        carrier
    wait for delivery      the carrier sends a message; if it does not come, ask
    post the invoice       finance system, through the finance worker
    tell the customer      mail

If a system refuses, or somebody cancels the order, what the others have done is taken back, newest first. Once the
parcel is booked nothing is taken back any more.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import timedelta

from temporalio import workflow
from temporalio.exceptions import ActivityError, is_cancelled_exception

with workflow.unsafe.imports_passed_through():
    from blocks.inbox import Inbox
    from blocks.undo import Undo

    from . import activities as do
    from .shared import SalesOrder
    from .steps import reason, step, step_of_no_return


@dataclass
class OrderResult:
    """How an order ended: completed or cancelled, with the references other systems gave it."""

    order_id: str
    state: str
    total: float
    reason: str = ""
    tracking: str = ""
    invoice: str = ""


@workflow.defn
class OrderToCashWorkflow(Inbox):
    """One order, from the warehouse to the books."""

    def __init__(self) -> None:
        """Start with nothing done."""
        super().__init__()
        self._stage = "received"

    @workflow.run
    async def run(self, order: SalesOrder) -> OrderResult:
        """Carry the order through, or take it back.

        Args:
            order: What was ordered, and by whom.

        Returns:
            How the order ended.
        """
        undo = Undo()
        try:
            tracking = await self._fulfil(order, undo)
        except (ActivityError, asyncio.CancelledError) as error:
            self._stage = "taking back what was done"
            await undo.run()
            why = reason(error)
            await step("Tell the customer it is cancelled", do.tell_customer, order.order_id, f"Cancelled: {why}")
            self._stage = "cancelled"
            if is_cancelled_exception(error):
                raise
            return OrderResult(order.order_id, "cancelled", order.total, reason=why)

        self._stage = "on its way"
        await self._delivered(order)
        self._stage = "posting the invoice"
        invoice = await step(
            f"Post the invoice, ${order.total:,.2f}",
            do.post_document,
            order.order_id,
            order.order_id,
            "invoice",
            order.total,
        )
        await step("Tell the customer it is done", do.tell_customer, order.order_id, f"Delivered. Invoice {invoice}")
        self._stage = "completed"
        return OrderResult(order.order_id, "completed", order.total, tracking=tracking, invoice=invoice)

    async def _fulfil(self, order: SalesOrder, undo: Undo) -> str:
        """Reserve, charge and ship. Each step says how to undo it before it starts. Returns the tracking number."""
        self._stage = "reserving the stock"
        undo.add(lambda: step("Undo: put the stock back", do.release_stock, order.order_id))
        await step("Reserve the stock", do.reserve_stock, order.order_id, order.lines)

        self._stage = "charging the card"
        charge = [order.order_id, order.order_id, order.total, order.card]
        undo.add(lambda: step("Undo: refund the card", do.refund_card, order.order_id))
        await step(f"Charge the card, ${order.total:,.2f}", do.charge_card, *charge)

        self._stage = "booking the parcel"
        parcel = [order.order_id, order.address, order.delivery_seconds]
        return str(await step_of_no_return("Book the parcel", do.book_parcel, *parcel))

    async def _delivered(self, order: SalesOrder) -> None:
        """Wait until the parcel has arrived: by the carrier's message, or by asking when it does not come."""
        patience = timedelta(seconds=order.message_seconds)
        while await self.receive("delivered", patience, "Wait for the carrier's message") is None:
            if await step("No message: ask the carrier", do.find_parcel, order.order_id) == "delivered":
                return

    @workflow.query
    def stage(self) -> str:
        """Where the order is now, in words."""
        return self._stage
