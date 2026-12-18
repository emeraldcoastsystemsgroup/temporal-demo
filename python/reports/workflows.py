"""The report workflow: two steps, started by the schedule.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from blocks.policy import step_options

    from . import activities
    from .shared import ReportRequest


@workflow.defn
class ReportWorkflow:
    """Total the orders and send the result."""

    @workflow.run
    async def run(self, request: ReportRequest) -> str:
        """Run the report; return the line it sent.

        Args:
            request: The report to make.

        Returns:
            The line that was sent.
        """
        totals = await workflow.execute_activity(
            activities.total_orders, request, **step_options(request.step_seconds, "Total the orders")
        )
        line: str = await workflow.execute_activity(
            activities.send_report, args=[request, totals], **step_options(1, "Send the report")
        )
        return line
