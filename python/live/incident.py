"""An incident, as code: collect the evidence, get advice, ask a person, fix it, and check that it worked.

The Live code page shows this file and lights up the line that the incident stands on. Change it and save while an
incident is open: the page starts a worker with the new code, and the incident carries on.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from functools import partial

from temporalio import workflow
from temporalio.exceptions import ActivityError

with workflow.unsafe.imports_passed_through():
    from blocks.human import HumanTask
    from blocks.policy import limited_options, step_options

    from .advice import HAND_OVER, weigh
    from .shared import Evidence
    from .steps import apply_fix, ask_model, checkout_works, list_releases, read_log

step = partial(step_options, 60)
"""Every step's timeouts and retries, and its label: tried again until it works."""

ask = partial(limited_options, 30, 3)
"""The same for the model, but it gets three tries. The incident does not depend on it."""

LIMIT = timedelta(minutes=10)
"""How long a person has to answer."""


@workflow.defn
class IncidentWorkflow(HumanTask):
    """An incident: evidence, a model's advice, a person's yes, the fix, and the proof."""

    @workflow.run
    async def run(self) -> str:
        """Work on one incident until it is fixed or a person takes over.

        Returns:
            How it ended, in one line.
        """
        tried: list[str] = []
        while len(tried) < 3:
            log, releases = await asyncio.gather(
                workflow.execute_activity(read_log, **step("Read the log")),
                workflow.execute_activity(list_releases, **step("List the releases")),
            )
            running, evidence = releases[0].version, Evidence(log, releases, tried)
            try:
                said = await workflow.execute_activity(ask_model, evidence, **ask("Ask the model"))
            except ActivityError:
                said = None

            question, choices = weigh(said, evidence, workflow.time())
            fix = await self.ask_person(question, choices, LIMIT, HAND_OVER)
            if fix == HAND_OVER:
                break

            await workflow.execute_activity(apply_fix, args=[fix, running], **step("Apply the fix"))
            if await workflow.execute_activity(checkout_works, **step("Check production")):
                return f"fixed: {fix}"
            tried.append(fix)
        return "handed over to a person"
