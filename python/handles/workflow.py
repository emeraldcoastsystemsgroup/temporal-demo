"""``HandleWorkflow``: work on an agent's data through its handle, on that agent's worker, without seeing the data.

The workflow takes a handle and returns a handle. It asks for one activity, ``work``, on the task queue of the
handle's agent, where only that agent's worker listens: the worker that holds the agent's key. The workflow's state,
its input, the activity's input and result and the workflow's result are handles, so the history holds no plaintext,
encrypted or not. A replay of the history runs no activity, so it needs no key at all.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from blocks.policy import step_options

    from .activities import Agent
    from .shared import BlobRef, task_queue

STEP_SECONDS = 5.0
"""How long the work on one handle may take."""


@workflow.defn(name="HandleWorkflow")
class HandleWorkflow:
    """One piece of work on one agent's data, by handle."""

    @workflow.run
    async def run(self, task: BlobRef) -> BlobRef:
        """Have the handle's agent work on it.

        Args:
            task: The handle of the agent's input.

        Returns:
            The handle of the agent's result.
        """
        options = step_options(STEP_SECONDS, f"work on a handle of agent {task.scope}")
        # The handle's agent decides where its data is opened: on its own queue, unless the memo names another.
        options.setdefault("task_queue", task_queue(task.scope))
        return await workflow.execute_activity_method(Agent.work, task, **options)
