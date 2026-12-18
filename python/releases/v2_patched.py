"""Version 2 as a patch: one version of the code that is right for old and new invoices.

``workflow.patched`` answers "no" while replaying an invoice that passed this point before the change, so it keeps
to the old path, and "yes" for every other one. Once no old invoice is left the question can be deleted.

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


@workflow.defn(name="InvoiceWorkflow", versioning_behavior=VersioningBehavior.AUTO_UPGRADE)
class InvoiceWorkflow:
    """AUTO_UPGRADE: a running invoice moves to the newest version at its next step."""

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
        if workflow.patched("early-discount"):
            await workflow.execute_activity(
                activities.offer_early_discount, invoice, **step_options(seconds, "New: offer early discount")
            )
        await workflow.sleep(timedelta(seconds=invoice.terms_seconds), summary="Payment terms")
        await workflow.execute_activity(activities.collect_payment, invoice, **step_options(seconds, "Collect payment"))
        return "paid (patched)"
