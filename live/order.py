"""An order, as code. The Live code page shows this file and lights up the line that the order stands on.

Change it and save while an order runs: the page starts a worker with the new code, and the order carries on.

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
    from blocks.policy import step_options
    from tour.activities import charge_card, refund_card, release_stock, reserve_stock, send_receipt, ship_order
    from tour.shared import Order

    from .shared import STEP_SECONDS

APPROVAL_ABOVE, CHOICES, LIMIT = 1_000, ["approve", "reject"], timedelta(minutes=2)
"""Orders above this many dollars wait for a person, who has this long to answer."""


def step(summary: str) -> dict[str, Any]:
    """Give a step its timeouts, its retries and its label: try again after 1, 2, 4, 8 and then every 10 seconds.

    On a cancel the order waits until the step has stopped, so it knows what it has to take back.

    Args:
        summary: The step's label.
    """
    return {**step_options(STEP_SECONDS, summary), "cancellation_type": WAIT_FOR_THE_STEP}


@workflow.defn
class LiveOrderWorkflow(HumanTask):
    """An order: charge, reserve, ask a person if it is large, ship, send the receipt."""

    @workflow.run
    async def run(self, order: Order) -> str:
        """Run one order from the first step to the last.

        Args:
            order: What was ordered, and by whom.

        Returns:
            How the order ended, in one line.
        """
        try:
            await workflow.execute_activity(charge_card, order, **step("Charge card"))
            await workflow.execute_activity(reserve_stock, order, **step("Reserve stock"))
            stop_if_cancelled()

            if order.amount > APPROVAL_ABOVE:
                answer = await self.ask_person("Approve this order?", CHOICES, LIMIT, "reject")
                if answer == "reject":
                    await self.give_back(order)
                    return "cancelled, and the money went back"

            tracking = await workflow.execute_activity(ship_order, order, **step("Ship"))
        except (ActivityError, asyncio.CancelledError) as error:
            if is_cancelled_exception(error):  # somebody cancelled the order: take back what it did
                await self.give_back(order)
            raise

        await workflow.execute_activity(send_receipt, args=[order, tracking], **step("Send receipt"))
        return f"shipped, tracking {tracking}"

    async def give_back(self, order: Order) -> None:
        """Release the stock and refund the card. Both are safe to repeat, and to do for a step that never ran.

        Args:
            order: The order to take back.
        """
        await workflow.execute_activity(release_stock, order, **step("Release stock"))
        await workflow.execute_activity(refund_card, order, **step("Refund card"))
