"""A release, as code: test it, get advice, ask a person, deploy it, check it, and take it back if it fails.

The Live code page shows this file and lights up the line that the release stands on. Change it and save while a
release runs: the page starts a worker with the new code, and the release carries on.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from datetime import timedelta
from functools import partial

from temporalio import workflow
from temporalio.exceptions import ActivityError

with workflow.unsafe.imports_passed_through():
    from blocks.human import HumanTask
    from blocks.policy import limited_options, step_options

    from .steps import checkout_works, deploy, review_release, roll_back, run_tests

step = partial(step_options, 60)
"""Every step's timeouts and retries, and its label: tried again until it works."""

ask = partial(limited_options, 30, 3)
"""The same for the model, but it gets three tries. The release does not depend on it."""

LIMIT = timedelta(minutes=10)
"""How long a person has to answer."""


@workflow.defn
class ReleaseWorkflow(HumanTask):
    """A release: test it, a model's advice, a person's yes, deploy, check, take back."""

    @workflow.run
    async def run(self, version: str) -> str:
        """Release one version of the checkout.

        Args:
            version: The version, such as 1.4.1.

        Returns:
            How it ended, in one line.
        """
        try:
            await workflow.execute_activity(run_tests, version, **step("Run the tests"))
        except ActivityError as failed:  # a failed test is not tried again: the release stops here
            return f"stopped, {getattr(failed.cause, 'message', failed)}"
        try:
            await workflow.execute_activity(review_release, version, **ask("Ask the model"))
        except ActivityError:
            workflow.logger.warning("no advice: the model did not answer")

        answer = await self.ask_person(f"Release {version}?", ["release", "stop"], LIMIT, "stop")
        if answer == "stop":
            return "stopped, nothing was changed"

        await workflow.execute_activity(deploy, version, **step("Deploy"))
        if await workflow.execute_activity(checkout_works, **step("Check production")):
            return f"released {version}"

        before = await workflow.execute_activity(roll_back, version, **step("Roll back"))
        return f"rolled back to {before}"
