"""Start a batch: ``python -m batch.start --count 500``. A batch worker must be running.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import asyncio
import time

from temporalio.client import Client, WorkflowHandle

from tour.shared import connect, workflow_url

from .shared import TASK_QUEUE, BatchRequest
from .workflows import BatchWorkflow


def make_batch(count: int, at_once: int = 100) -> BatchRequest:
    """Make a batch with an id that is not used yet.

    Args:
        count: How many statements to send.
        at_once: How many child workflows may be open at the same time.

    Returns:
        The request, ready for ``start_batch``.
    """
    return BatchRequest(f"batch-{time.strftime('%H%M%S')}", count, at_once)


async def start_batch(client: Client, request: BatchRequest) -> WorkflowHandle[BatchWorkflow, dict]:  # type: ignore[type-arg]
    """Start the parent; it starts the children.

    Args:
        client: The connection to Temporal.
        request: The batch to send.

    Returns:
        The parent workflow's handle.
    """
    return await client.start_workflow(BatchWorkflow.run, request, id=request.batch_id, task_queue=TASK_QUEUE)


async def main() -> None:
    """Start one batch from the command line and wait for it."""
    parser = argparse.ArgumentParser(description="Send a batch of statements.")
    parser.add_argument("--count", type=int, default=500)
    parser.add_argument("--at-once", type=int, default=100)
    args = parser.parse_args()
    client = await connect()
    request = make_batch(args.count, args.at_once)
    handle = await start_batch(client, request)
    print(f"started {request.batch_id}: {workflow_url(client.namespace, request.batch_id)}")
    print(await handle.result())


if __name__ == "__main__":
    asyncio.run(main())
