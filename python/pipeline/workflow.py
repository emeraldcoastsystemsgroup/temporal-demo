"""Wrapper 2 of 2: the chain itself, written the way you would write it anyway.

    step2_data = processes.step1(initial_data)
    step3_data = processes.step2(step2_data)

becomes

    step2_data = await workflow.execute_activity(activities.step1, initial_data, **step)
    step3_data = await workflow.execute_activity(activities.step2, step2_data, **step)

Each ``await`` is recorded. If the machine running this dies after step 3, another worker picks it up at
step 4 with step 3's output, and steps 1 to 3 do not run again.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from blocks.policy import STEPS_QUEUE

    from . import activities

TASK_QUEUE = "five-steps"
"""The task queue this process is started on and its worker polls."""

STEP: dict[str, Any] = {
    "start_to_close_timeout": timedelta(seconds=30),  # the longest one call may take
    "retry_policy": RetryPolicy(maximum_attempts=5),  # leave out maximum_attempts to retry forever
}
"""Timeout and retry policy for every step."""


def _step() -> dict[str, Any]:
    """Return ``STEP``, and with it the task queue that the run's memo names for its steps, if it names one.

    A run without that memo asks for its steps on its own task queue. One with it has its steps done by the worker of
    another language: see ``docs/LANGUAGES.md``.
    """
    elsewhere = workflow.memo_value(STEPS_QUEUE, default=None, type_hint=str)
    return {**STEP, "task_queue": elsewhere} if elsewhere else STEP


@workflow.defn
class FiveStepProcess:
    """Run the five steps in order, each one's output feeding the next."""

    @workflow.run
    async def run(self, initial_data: dict[str, Any]) -> dict[str, Any]:
        """Chain the five activities and return the final record.

        Args:
            initial_data: The record to start from, with the customer's name.

        Returns:
            The record after all five steps.
        """
        step = _step()
        step2_data = await workflow.execute_activity(activities.step1, initial_data, **step)
        step3_data = await workflow.execute_activity(activities.step2, step2_data, **step)
        step4_data = await workflow.execute_activity(activities.step3, step3_data, **step)
        step5_data = await workflow.execute_activity(activities.step4, step4_data, **step)
        return await workflow.execute_activity(activities.step5, step5_data, **step)
