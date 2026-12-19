"""The batch as a parent workflow and one child workflow per statement.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from typing import Any

from temporalio import workflow
from temporalio.exceptions import ChildWorkflowError

with workflow.unsafe.imports_passed_through():
    from blocks.policy import STEPS_QUEUE, step_options

    from . import activities
    from .shared import BatchRequest, Statement


@workflow.defn
class StatementWorkflow:
    """One customer's statement: render it, send it."""

    @workflow.run
    async def run(self, statement: Statement) -> str:
        """Run one statement to the end.

        Args:
            statement: The customer's statement.

        Returns:
            What the mail service answered.
        """
        seconds = statement.step_seconds
        document = await workflow.execute_activity(
            activities.render_statement, statement, **step_options(seconds, "Render")
        )
        sent: str = await workflow.execute_activity(
            activities.send_statement, args=[statement, document], **step_options(seconds, "Send")
        )
        return sent


@workflow.defn
class BatchWorkflow:
    """Start every statement as a child, a limited number at a time, and wait for all of them.

    A statement that fails is counted and the others go on: the parent never fails because of one child, so it never
    ends the children that are still running.
    """

    def __init__(self) -> None:
        """Start with no statements finished."""
        self._started = 0
        self._sent = 0
        self._failed: list[int] = []
        self._total = 0

    @workflow.run
    async def run(self, request: BatchRequest) -> dict[str, Any]:
        """Run the batch to the end; return how many were sent and which failed.

        Args:
            request: How many statements to send, and how many at once.

        Returns:
            How many were sent, how many failed, and the numbers of those that failed.
        """
        self._total = request.count
        slots = asyncio.Semaphore(request.at_once)
        # A child has a memo of its own: tell it too where this run's steps are asked for (``blocks.policy``).
        elsewhere = workflow.memo_value(STEPS_QUEUE, default=None, type_hint=str)

        async def send(number: int) -> None:
            """Send one statement as a child workflow, when there is room for it. A failure is counted, not raised.

            Args:
                number: The statement's number in the batch.
            """
            async with slots:
                self._started += 1
                try:
                    await workflow.execute_child_workflow(
                        StatementWorkflow.run,
                        Statement(request.batch_id, number, request.step_seconds),
                        id=f"statement-{request.batch_id.removeprefix('batch-')}-{number}",
                        memo={STEPS_QUEUE: elsewhere} if elsewhere else None,
                    )
                except ChildWorkflowError:
                    workflow.logger.warning("statement %s failed", number)
                    self._failed.append(number)
                else:
                    self._sent += 1

        await asyncio.gather(*(send(number) for number in range(1, request.count + 1)))
        return {"sent": self._sent, "failed": len(self._failed), "failed_numbers": sorted(self._failed)}

    @workflow.query
    def progress(self) -> dict[str, int]:
        """How far the batch is: ``done`` counts the statements that ended, sent or failed."""
        done = self._sent + len(self._failed)
        return {
            "started": self._started,
            "done": done,
            "sent": self._sent,
            "failed": len(self._failed),
            "total": self._total,
        }

    @workflow.query
    def stage(self) -> str:
        """Where the batch is now, in words."""
        failed = f", {len(self._failed)} failed" if self._failed else ""
        return f"{self._sent} of {self._total} statements sent{failed}"
