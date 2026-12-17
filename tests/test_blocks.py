"""The building blocks on their own: the inbox, with a workflow made for the test.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import uuid
from datetime import timedelta

from temporalio import workflow
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from blocks.inbox import Inbox, Message


@workflow.defn(sandboxed=False)
class ThreeDeliveries(Inbox):
    """Take three messages of one kind, one after the other."""

    @workflow.run
    async def run(self) -> list[str | None]:
        """Return the ids of what came, or None where nothing came in an hour."""
        taken = [await self.receive("delivered", timedelta(hours=1), "Wait") for _ in range(3)]
        return [message.id if message else None for message in taken]


async def test_two_messages_of_one_kind_are_both_kept_and_a_repeat_is_not(env: WorkflowEnvironment) -> None:
    queue = f"inbox-test-{uuid.uuid4().hex[:8]}"
    handle = await env.client.start_workflow(ThreeDeliveries.run, id=queue, task_queue=queue)
    for sent in ("parcel-1", "parcel-2", "parcel-1"):  # both come before the workflow runs; the third is a repeat
        await handle.signal("message", Message(sent, "delivered"))
    async with Worker(env.client, task_queue=queue, workflows=[ThreeDeliveries]):
        assert await handle.result() == ["parcel-1", "parcel-2", None]
