"""Start a business process from the command line.

python -m business.start order                        two laptops, to the invoice
python -m business.start order --address Antarctica   the carrier refuses: everything is taken back
python -m business.start customer --name "Sam Rivera" an unclear identity: a person decides
python -m business.start subscription

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import asyncio
import time
from typing import Any

from temporalio.client import Client, WorkflowHandle

from tour.shared import connect, workflow_url

from .onboarding import OnboardingWorkflow
from .order_to_cash import OrderToCashWorkflow
from .shared import GENERAL, Application, Line, SalesOrder, Subscription
from .subscription import SubscriptionWorkflow


def new_id(kind: str) -> str:
    """Make a business key: the kind and the time.

    Args:
        kind: ``sale``, ``customer`` or ``subscription``.

    Returns:
        The key, which is also the workflow's id.
    """
    return f"{kind}-{time.strftime('%H%M%S')}{time.time_ns() // 1_000_000 % 1000:03d}"


def laptops(order_id: str, quantity: int = 2, **changes: Any) -> SalesOrder:
    """Make an order for laptops at $1,200.

    Args:
        order_id: The order's id.
        quantity: How many laptops.
        **changes: Other fields of the order to set.

    Returns:
        The order.
    """
    return SalesOrder(order_id, [Line("laptop", quantity, 1200.0)], **changes)


async def start(
    client: Client, process: SalesOrder | Application | Subscription, queue: str = GENERAL
) -> WorkflowHandle[Any, Any]:
    """Start the workflow for an input; its business key is the workflow id.

    Args:
        client: The connection to Temporal.
        process: The input of one of the three processes. Its type decides which workflow runs.
        queue: The queue of the general workers.

    Returns:
        The started workflow's handle.
    """
    if isinstance(process, SalesOrder):
        return await client.start_workflow(OrderToCashWorkflow.run, process, id=process.order_id, task_queue=queue)
    if isinstance(process, Application):
        return await client.start_workflow(OnboardingWorkflow.run, process, id=process.customer_id, task_queue=queue)
    return await client.start_workflow(SubscriptionWorkflow.run, process, id=process.subscription_id, task_queue=queue)


async def main() -> None:
    """Start one process and print where to watch it."""
    parser = argparse.ArgumentParser(description="Start a business process.")
    parser.add_argument("process", choices=["order", "customer", "subscription"])
    parser.add_argument("--name", default="Pat Lee", help="the customer")
    parser.add_argument("--address", default="12 Harbor Street, Springfield")
    parser.add_argument("--card", default="card-good", help="card-expired and card-empty are declined")
    args = parser.parse_args()
    process: SalesOrder | Application | Subscription
    if args.process == "order":
        process = laptops(new_id("sale"), address=args.address, card=args.card)
    elif args.process == "customer":
        process = Application(new_id("customer"), args.name)
    else:
        process = Subscription(new_id("subscription"), args.name, card=args.card)
    client = await connect()
    handle = await start(client, process)
    print(f"started {handle.id}: {workflow_url(client.namespace, handle.id)}")


if __name__ == "__main__":
    asyncio.run(main())
