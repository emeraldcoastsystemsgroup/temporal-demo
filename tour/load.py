"""Start many small orders at once and time how long the workers take.

    python -m tour.load                    300 orders
    python -m tour.load --count 1000

Each order is four quick steps (0.3 s each, no approval). Run it with one worker, then again with four, and
compare the two times: throughput grows with the number of workers, with no change to any code.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass

from temporalio.client import Client

from .shared import TASK_QUEUE, Order, connect
from .workflows import OrderWorkflow

STEPS_PER_ORDER = 4
"""charge, reserve, ship, receipt: a small order has no approval step."""

MAX_STARTS_IN_FLIGHT = 50
"""Start calls sent at once. Keeps the client from opening thousands of requests in one burst."""


@dataclass
class LoadProgress:
    """Where a load run is: orders finished out of the total, and seconds since it began."""

    batch: str
    total: int
    done: int = 0
    elapsed: float = 0.0

    @property
    def orders_per_second(self) -> float:
        """Finished orders per second so far."""
        return self.done / self.elapsed if self.elapsed else 0.0

    @property
    def steps_per_second(self) -> float:
        """Finished activities per second so far."""
        return self.orders_per_second * STEPS_PER_ORDER


async def run_load(
    client: Client,
    count: int,
    step_seconds: float,
    on_progress: Callable[[LoadProgress], None] | None = None,
    report_every: float = 1.0,
) -> LoadProgress:
    """Start ``count`` small orders, wait for every result, and return the timing.

    ``on_progress`` is called every ``report_every`` seconds while orders finish, and once at the end.

    Args:
        client: The connection to Temporal.
        count: How many orders to start.
        step_seconds: How long each step takes.
        on_progress: Is called with the progress so far.
        report_every: The seconds between two calls of ``on_progress``.

    Returns:
        The final counts and the time it took.
    """
    progress = LoadProgress(batch=time.strftime("%H%M%S"), total=count)
    gate = asyncio.Semaphore(MAX_STARTS_IN_FLIGHT)

    async def one(number: int) -> None:
        """Start one order and wait for its result.

        Args:
            number: The order's number in this load.
        """
        order = Order(f"load-{progress.batch}-{number:04d}", "load@example.com", 20.0, step_seconds)
        async with gate:
            handle = await client.start_workflow(OrderWorkflow.run, order, id=order.order_id, task_queue=TASK_QUEUE)
        await handle.result()
        progress.done += 1

    began = time.monotonic()
    tasks = [asyncio.create_task(one(number)) for number in range(count)]
    while not all(task.done() for task in tasks):
        await asyncio.sleep(report_every)
        progress.elapsed = time.monotonic() - began
        if on_progress:
            on_progress(progress)
    await asyncio.gather(*tasks)
    progress.elapsed = time.monotonic() - began
    if on_progress:
        on_progress(progress)
    return progress


def _print_progress(progress: LoadProgress) -> None:
    """Print one line about the load.

    Args:
        progress: The counts so far.
    """
    print(
        f"  {progress.elapsed:5.0f} s   {progress.done:5d} of {progress.total} finished"
        f"   {progress.orders_per_second:6.1f} orders/s",
        flush=True,
    )


async def main() -> None:
    """Run a load test from the command line and print the result."""
    parser = argparse.ArgumentParser(description="Start many orders and time them.")
    parser.add_argument("--count", type=int, default=300)
    parser.add_argument("--step-seconds", type=float, default=0.3)
    args = parser.parse_args()

    client = await connect()
    print(f"starting {args.count} orders")
    result = await run_load(client, args.count, args.step_seconds, _print_progress, report_every=2.0)
    print(
        f"all {result.total} orders finished in {result.elapsed:.0f} s: "
        f"{result.orders_per_second:.1f} orders/s, {result.steps_per_second:.0f} activities/s"
    )


if __name__ == "__main__":
    asyncio.run(main())
