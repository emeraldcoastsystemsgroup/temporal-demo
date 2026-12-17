"""Version 1 of the invoice process: send it, wait for the terms, collect.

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
    """PINNED: an invoice that starts on this version finishes on this version."""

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
        await workflow.sleep(timedelta(seconds=invoice.terms_seconds), summary="Payment terms")
        await workflow.execute_activity(activities.collect_payment, invoice, **step_options(seconds, "Collect payment"))
        return "paid (version 1)"
