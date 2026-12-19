"""``TrialRequestWorkflow``: the process that n8n's webhook starts, as a Temporal workflow of its own.

The steps are those of the n8n workflow it replaces, in the same order: open the customer record, reserve the device,
wait three seconds, tell the account manager when the device is worth more than $1,000, and tell the customer. A worker
that dies takes nothing with it: another one goes on at the step where it stopped.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from blocks.policy import step_options

    from .activities import open_customer_record, reserve_device, tell_account_manager, tell_the_customer
    from .shared import MANAGER_ABOVE, WAIT_SECONDS, TrialRequest

STEP_SECONDS = 10
"""How long one call to a service is expected to take."""


@workflow.defn(name="TrialRequestWorkflow")
class TrialRequestWorkflow:
    """One trial request, from n8n's webhook to the customer's notice."""

    def __init__(self) -> None:
        """Start before the first step."""
        self._stage = "starting"

    @workflow.query
    def stage(self) -> str:
        """Return the step the process is at."""
        return self._stage

    @workflow.run
    async def run(self, trial: TrialRequest) -> dict[str, str]:
        """Carry out the request.

        Args:
            trial: The request, as n8n received it.

        Returns:
            How the process ended, and its last step.
        """
        await self._step("Open the customer record", open_customer_record, trial)
        await self._step("Reserve the device", reserve_device, trial)
        self._stage = f"Wait {WAIT_SECONDS} seconds"
        await workflow.sleep(timedelta(seconds=WAIT_SECONDS), summary=self._stage)
        if trial.value > MANAGER_ABOVE:
            await self._step("Tell the account manager", tell_account_manager, trial)
        await self._step("Tell the customer", tell_the_customer, trial)
        self._stage = "completed"
        return {"state": "completed", "last": "Tell the customer"}

    async def _step(self, label: str, step: Callable[[TrialRequest], Awaitable[Any]], trial: TrialRequest) -> Any:
        """Run one step, under the label the n8n node had."""
        self._stage = label
        return await workflow.execute_activity(step, trial, **step_options(STEP_SECONDS, label))
