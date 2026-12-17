"""Start one purchase request.

    python -m purchase.start                              3 items at $150: under the limit, approved by policy
    python -m purchase.start --unit-price 600             over the limit: waits for a manager

Decide a waiting request from the command line:

    bin/temporal workflow update execute --workflow-id <id> --name decide --input '"approve"'

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import asyncio
import time

from temporalio.client import Client, WorkflowHandle

from tour.shared import connect, workflow_url

from .shared import TASK_QUEUE, LineItem, PurchaseRequest
from .workflows import PurchaseWorkflow

SKUS = ["LAPTOP-14", "DOCK-USB-C", "MONITOR-27", "HEADSET", "KEYBOARD", "MOUSE"]
"""Item names for generated requests."""


def make_request(items: int, unit_price: float, requester: str = "pat@example.com") -> PurchaseRequest:
    """Make a request with lines of quantity 1 and an id that is not used yet.

    Args:
        items: How many lines the request has.
        unit_price: The price of each line in dollars.
        requester: Who asks for the items.

    Returns:
        The request, with an id that is not used yet.
    """
    lines = [LineItem(SKUS[number % len(SKUS)], 1, unit_price) for number in range(items)]
    return PurchaseRequest(request_id=f"purchase-{time.strftime('%H%M%S')}", requester=requester, items=lines)


async def start_request(client: Client, request: PurchaseRequest) -> WorkflowHandle[PurchaseWorkflow, dict]:  # type: ignore[type-arg]
    """Start the workflow; the request id is the workflow id.

    Args:
        client: The connection to Temporal.
        request: The request to start.

    Returns:
        The started workflow's handle.
    """
    return await client.start_workflow(PurchaseWorkflow.run, request, id=request.request_id, task_queue=TASK_QUEUE)


async def main() -> None:
    """Start one request from the command line and print its link."""
    parser = argparse.ArgumentParser(description="Start one purchase request.")
    parser.add_argument("--items", type=int, default=3)
    parser.add_argument("--unit-price", type=float, default=150.0)
    args = parser.parse_args()
    client = await connect()
    request = make_request(args.items, args.unit_price)
    await start_request(client, request)
    print(f"started {request.request_id}: {args.items} items at ${args.unit_price:,.2f}")
    print(f"  see it: {workflow_url(client.namespace, request.request_id)}")


if __name__ == "__main__":
    asyncio.run(main())
