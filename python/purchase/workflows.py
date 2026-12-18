"""The purchase request workflow: a loop, a branch and a pause for a person, as plain code.

Each construct is ordinary Python. Temporal makes it durable: the loop's progress, the branch taken and the
wait for a person are all in the event history, so a crash anywhere resumes at the same point.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from blocks.human import HumanTask
    from blocks.policy import step_options

    from . import activities
    from .shared import AUTO_APPROVE_LIMIT, PurchaseRequest

SUPPLIER_CHECK_EVERY = timedelta(seconds=2)
"""The wait between two supplier checks. A durable timer: no worker is busy while it runs."""


@workflow.defn
class PurchaseWorkflow(HumanTask):
    """Check every line, approve by policy or by a manager, order, and wait for the supplier to confirm."""

    def __init__(self) -> None:
        """Start with nothing checked."""
        super().__init__()
        self._stage = "received"

    @workflow.run
    async def run(self, request: PurchaseRequest) -> dict[str, Any]:
        """Run the request to the end; return what happened.

        Args:
            request: The lines, the requester and the limits.

        Returns:
            How the request ended.
        """
        seconds = request.step_seconds
        total = await self._check_items(request)
        decision = await self._decide(request, total)

        if decision != "approve":
            self._stage = "rejected"
            await workflow.execute_activity(
                activities.notify,
                args=[request, f"request for ${total:,.2f} rejected"],
                **step_options(seconds, "Tell the requester: rejected"),
            )
            return {"request": request.request_id, "total": total, "decision": decision}

        self._stage = "ordering"
        purchase_order = await workflow.execute_activity(
            activities.place_order,
            args=[request, total],
            **step_options(seconds, f"Order ${total:,.2f} from the supplier"),
        )
        checks = await self._wait_for_supplier(request, purchase_order)

        self._stage = "completed"
        await workflow.execute_activity(
            activities.notify,
            args=[request, f"{purchase_order} confirmed by the supplier"],
            **step_options(seconds, "Tell the requester: ordered"),
        )
        return {
            "request": request.request_id,
            "total": total,
            "decision": decision,
            "po": purchase_order,
            "supplier_checks": checks,
        }

    async def _check_items(self, request: PurchaseRequest) -> float:
        """Check every line. This is the first loop, "for each", with one recorded step for each line.

        Args:
            request: The request.

        Returns:
            What all lines cost together.
        """
        count = len(request.items)
        total = 0.0
        for number, item in enumerate(request.items, start=1):
            self._stage = f"checking item {number} of {count}"
            line = await workflow.execute_activity(
                activities.check_item,
                args=[item, request.step_seconds],
                **step_options(request.step_seconds, f"Loop: check item {number} of {count} ({item.sku})"),
            )
            total += line["line_total"]
        return round(total, 2)

    async def _decide(self, request: PurchaseRequest, total: float) -> str:
        """Decide. This is the branch: policy approves small requests, and a person decides about large ones.

        Args:
            request: The request.
            total: What it costs.

        Returns:
            ``approve`` or ``reject``.
        """
        if total < AUTO_APPROVE_LIMIT:
            summary = f"Branch: ${total:,.2f} under ${AUTO_APPROVE_LIMIT:,.0f}, approve by policy"
            self._stage = "approving by policy"
            await workflow.execute_activity(
                activities.record_auto_approval,
                args=[request, total],
                **step_options(request.step_seconds, summary),
            )
            return "approve"
        # The pause: wait for a person, for as long as the request allows.
        self._stage = "waiting for a manager"
        return await self.ask_person(
            f"Branch: ${total:,.2f} is at or over the ${AUTO_APPROVE_LIMIT:,.0f} limit. "
            f"Approve {request.request_id} for {request.requester}?",
            ["approve", "reject"],
            timeout=timedelta(seconds=request.approval_timeout_seconds),
            on_timeout="reject",
        )

    async def _wait_for_supplier(self, request: PurchaseRequest, purchase_order: str) -> int:
        """Ask the supplier, wait, and ask again until it confirms. This is the second loop, "until".

        Args:
            request: The request.
            purchase_order: The number of the order.

        Returns:
            How many checks it took.
        """
        checks = 0
        while True:
            checks += 1
            self._stage = f"supplier check {checks}"
            status = await workflow.execute_activity(
                activities.supplier_status,
                args=[purchase_order, request.supplier_checks_needed],
                **step_options(request.step_seconds, f"Loop: supplier check {checks}"),
            )
            if status == "confirmed":
                return checks
            await workflow.sleep(SUPPLIER_CHECK_EVERY, summary=f"Wait before supplier check {checks + 1}")

    @workflow.query
    def stage(self) -> str:
        """Where the request is now, in words."""
        return self._stage
