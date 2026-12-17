"""Start one order and, unless told not to, wait for its result.

    python -m tour.start                   a $50 order
    python -m tour.start --amount 5000     a big order: it waits for approval
    python -m tour.start --no-wait         start it and return at once

Starting a workflow only records "this should run" in the Temporal Service; a worker does the work. Ctrl-C
here stops this script, not the order.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import asyncio

from temporalio.client import Client, WorkflowHandle

from .shared import TASK_QUEUE, Order, connect, next_order_id, workflow_url
from .workflows import OrderWorkflow


async def start_order(client: Client, order: Order) -> WorkflowHandle[OrderWorkflow, str]:
    """Start the order workflow. The order id is the workflow id: the customer's own business key.

    Starting the same id again while the first run is still open fails, so a double-click cannot place an
    order twice.

    Args:
        client: The connection to Temporal.
        order: The order to start.

    Returns:
        The started workflow's handle.
    """
    return await client.start_workflow(OrderWorkflow.run, order, id=order.order_id, task_queue=TASK_QUEUE)


def _parse_args() -> argparse.Namespace:
    """Read the command line.

    Returns:
        The parsed options.
    """
    parser = argparse.ArgumentParser(description="Start one order.")
    parser.add_argument("--amount", type=float, default=50.0)
    parser.add_argument("--customer", default="pat@example.com")
    parser.add_argument("--id", default=None, help="the workflow id (default: order-<next number>)")
    parser.add_argument("--step-seconds", type=float, default=5.0)
    parser.add_argument("--approval-timeout", type=int, default=120, help="seconds to wait for approval")
    parser.add_argument("--no-wait", action="store_true")
    return parser.parse_args()


async def main() -> None:
    """Start one order from the command line and print its link and, by default, its result."""
    args = _parse_args()
    order = Order(
        order_id=args.id or next_order_id(),
        customer=args.customer,
        amount=args.amount,
        step_seconds=args.step_seconds,
        approval_timeout_seconds=args.approval_timeout,
    )
    client = await connect()
    handle = await start_order(client, order)
    print(f"started {order.order_id} for ${order.amount:,.2f}")
    print(f"  see it: {workflow_url(client.namespace, order.order_id)}")
    if args.no_wait:
        return
    print("waiting for the result...")
    print("result:", await handle.result())


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nstopped waiting. The order carries on in Temporal.")
