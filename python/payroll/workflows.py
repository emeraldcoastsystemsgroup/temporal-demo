"""The payroll workflow. Nothing in it mentions encryption.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from typing import Any

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from blocks.policy import step_options

    from . import activities
    from .shared import PayRun


@workflow.defn
class PayrollWorkflow:
    """Calculate one employee's pay and send it."""

    @workflow.run
    async def run(self, run: PayRun) -> dict[str, Any]:
        """Run the payment to the end; return what was paid.

        Args:
            run: The employee, the bank account and the gross pay.

        Returns:
            What was paid.
        """
        pay = await workflow.execute_activity(
            activities.calculate_pay, run, **step_options(run.step_seconds, "Calculate pay")
        )
        payment = await workflow.execute_activity(
            activities.pay_employee, args=[run, pay["net"]], **step_options(run.step_seconds, "Pay the employee")
        )
        return {"employee": run.employee, "net": pay["net"], "payment": payment}
