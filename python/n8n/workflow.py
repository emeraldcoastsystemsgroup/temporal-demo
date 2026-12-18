"""The workflow that goes with one run in n8n: one activity for each node, in the order n8n comes to them.

It does not know the n8n workflow. Each step says which node follows, so a branch or a loop in n8n is simply the
order of the steps here.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from temporalio import workflow
from temporalio.exceptions import ActivityError, ApplicationError

with workflow.unsafe.imports_passed_through():
    from blocks.policy import step_options

    from .activities import UNKNOWN, run_again, run_node
    from .shared import Again, Finished, Start

NODE_SECONDS = 60
"""How long one node may take. After that the next attempt joins it, so a longer one is not started twice."""


@workflow.defn
class N8nWorkflow:
    """One run in n8n, kept by Temporal."""

    def __init__(self) -> None:
        """Start before the first node."""
        self._stage = "starting"

    @workflow.query
    def stage(self) -> str:
        """Return the node n8n is at."""
        return self._stage

    @workflow.run
    async def run(self, start: Start) -> dict[str, str]:
        """Follow the run to its end.

        Args:
            start: The request that started the run, and its first node.

        Returns:
            The last node's name, and how the run ended.
        """
        finished: list[Finished] = []
        node: str | None = start.node
        while node:
            self._stage = node
            done = await self._step(start, node, finished)
            finished.append(done)
            node = done.next
        last = finished[-1]
        if last.error:
            raise ApplicationError(f"{last.node}: {last.error['message']}", type="NodeRefused", non_retryable=True)
        self._stage = "completed"
        return {"state": "completed", "last": last.node}

    async def _step(self, start: Start, node: str, finished: list[Finished]) -> Finished:
        """Run one node. If n8n has lost the run, send it there again first."""
        while True:
            try:
                return await workflow.execute_activity(run_node, len(finished), **step_options(NODE_SECONDS, node))
            except ActivityError as error:
                if not isinstance(error.cause, ApplicationError) or error.cause.type != UNKNOWN:
                    raise
            summary = f"n8n was gone: send the run again, with {len(finished)} recorded steps"
            await workflow.execute_activity(
                run_again, Again(start.request, finished), **step_options(NODE_SECONDS, summary)
            )
