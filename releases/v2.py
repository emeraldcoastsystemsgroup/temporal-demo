"""Version 2 of the invoice process: the same, with a new step before the wait.

Released as its own pinned version this is safe. Put on a worker in place of version 1 it would not be: an invoice
already waiting would replay its history against code that now does something else first. ``check.py`` shows that.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow
from temporalio.common import VersioningBehavior

with workflow.unsafe.imports_passed_through():
    from blocks.policy import step_options

    from . import activities
    from .shared import Invoice


@workflow.defn(name="InvoiceWorkflow", versioning_behavior=VersioningBehavior.PINNED)
class InvoiceWorkflow:
    """The same workflow type as version 1: callers do not change."""

    @workflow.run
    async def run(self, invoice: Invoice) -> str:
        """Run the invoice to the end.

        Args:
            invoice: The invoice to send and collect.

        Returns:
            How the invoice ended.
        """
        seconds = invoice.step_seconds
        await workflow.execute_activity(activities.send_invoice, invoice, **step_options(seconds, "Send the invoice"))
        await workflow.execute_activity(
            activities.offer_early_discount, invoice, **step_options(seconds, "New in version 2: offer early discount")
        )
        await workflow.sleep(timedelta(seconds=invoice.terms_seconds), summary="Payment terms")
        await workflow.execute_activity(activities.collect_payment, invoice, **step_options(seconds, "Collect payment"))
        return "paid (version 2)"
