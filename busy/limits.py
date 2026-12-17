"""Sets how many tasks a second a queue gives out. The Temporal Service keeps to it, for all workers together.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from temporalio.api.enums.v1 import TaskQueueType
from temporalio.api.taskqueue.v1 import RateLimit
from temporalio.api.workflowservice.v1 import UpdateTaskQueueConfigRequest
from temporalio.client import Client


async def limit(client: Client, queue: str, per_second: float | None, reason: str) -> None:
    """Change a queue's limit while it runs. It does what ``temporal task-queue config set`` does.

    Args:
        client: The connection to Temporal.
        queue: The queue.
        per_second: How many activity tasks it gives out a second. None takes the limit away.
        reason: Why, for whoever looks at the queue later.
    """
    wanted = RateLimit(requests_per_second=per_second) if per_second is not None else None
    await client.workflow_service.update_task_queue_config(
        UpdateTaskQueueConfigRequest(
            namespace=client.namespace,
            identity=client.identity,
            task_queue=queue,
            task_queue_type=TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY,
            update_queue_rate_limit=UpdateTaskQueueConfigRequest.RateLimitUpdate(rate_limit=wanted, reason=reason),
        )
    )
