"""Demonstrations on the order process: a crash, an outage, an approval with undo, scale, and a lost service.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from typing import Any

from blocks.policy import HEARTBEAT_TIMEOUT
from blocks.runner import STICKY_TIMEOUT
from tour.activities import ledger_entry
from tour.load import LoadProgress, run_load
from tour.shared import CARRIER_DOWN, STATE_DIR, Order, next_order_id
from tour.workflows import OrderWorkflow

from .base import Run, Stage

HISTORY_CONTAINER = "temporal-history"
"""The History service's container in cluster/docker-compose.yml."""


async def happy(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Run a $50 order from start to finish.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    stage.workers_ready(run)
    order = Order(next_order_id(), "pat@example.com", 50.0, step_seconds=1.5)
    await stage.start_order(run, order)
    await stage.follow(run, order.order_id)
    run.say("Each step's result is an event in the history. That history is the process's state.", "point")


async def crash(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Kill the worker in the middle of charging the card, and show that the card is charged once.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    stage.workers_ready(run)
    order = Order(next_order_id(), "pat@example.com", 120.0, step_seconds=4)
    await stage.start_order(run, order)
    follower = asyncio.create_task(stage.follow(run, order.order_id))
    try:
        victim = await stage.crash_worker_running(order.order_id, "charge", "orders")
    except (LookupError, TimeoutError):
        follower.cancel()
        raise
    run.say(f"Killed worker {victim.name} (process {victim.pid}) with kill -9 while it was charging the card.", "error")
    run.say(
        f"Temporal hears no heartbeat for {HEARTBEAT_TIMEOUT.total_seconds():g} s, marks the attempt lost, "
        f"and schedules it again. The next decision waits {STICKY_TIMEOUT.total_seconds():g} s for {victim.name}, "
        "which had the workflow cached, then any worker replays the history and carries on."
    )
    await follower
    charged = (ledger_entry(order.order_id) or {}).get("charged", 0.0)
    run.say(f"The bank recorded one charge of ${charged:,.2f}, though the step ran twice: the order id is the "
            "bank's idempotency key.", "point")  # fmt: skip


async def outage(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Take the carrier's API down, and let shipping retry until a person brings it back.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    STATE_DIR.mkdir(exist_ok=True)
    CARRIER_DOWN.touch()
    run.say("The carrier's API now answers 503 Service Unavailable.", "warn")
    try:
        stage.workers_ready(run)
        order = Order(next_order_id(), "pat@example.com", 75.0, step_seconds=1)
        await stage.start_order(run, order)
        follower = asyncio.create_task(stage.follow(run, order.order_id))
        run.offer(("fix-carrier", "Bring the carrier back"))
        run.say("Retries wait 1, 2, 4, 8, then 10 s. Bring the carrier back when ready.")
        if await run.wait_for_action(timeout=300) is None:
            run.say("Five minutes passed; bringing the carrier back.")
    finally:
        CARRIER_DOWN.unlink(missing_ok=True)
    run.say("The carrier is back. The next retry goes through; no earlier step runs again.", "ok")
    await follower
    run.say("An outage became a delay: no failed order, no retry code, no one paged.", "point")


async def approval(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Run a $5,000 order that waits for a person's decision.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    stage.workers_ready(run)
    timeout = int(params.get("timeout", 60))
    order = Order(next_order_id(), "pat@example.com", 5000.0, step_seconds=1.5, approval_timeout_seconds=timeout)
    await stage.start_order(run, order)
    run.say(f"Over $1,000, so it will wait up to {timeout} s. Decide with the buttons on the process view.")
    view = await stage.follow(run, order.order_id)
    if "cancelled" in str(view.result):
        run.say("The undo ran in reverse order (the saga pattern): stock released, card refunded once.", "point")
    run.say("While it waited, no worker, thread or memory was in use. The timer lived in Temporal.", "point")


async def scale(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Start a burst of small orders with N workers and measure throughput.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    workers = max(1, min(8, int(params.get("workers", 1))))
    count = max(10, min(1000, int(params.get("count", 120))))
    stage.pool.scale(workers)
    run.say(f"Running {workers} worker{'s' if workers > 1 else ''}. No configuration or load balancer changes.", "step")
    await asyncio.sleep(3)

    def report(progress: LoadProgress) -> None:
        """Show the counts so far.

        Args:
            progress: The counts.
        """
        run.progress = {
            "done": progress.done,
            "total": progress.total,
            "elapsed": round(progress.elapsed, 1),
            "unit": "orders",
            "per_second": round(progress.orders_per_second, 1),
        }

    run.say(f"Starting {count} orders of four 0.3 s steps each.", "step")
    result = await run_load(stage.client, count, 0.3, report, report_every=0.5)
    outcome = {
        "workers": workers,
        "orders": count,
        "seconds": round(result.elapsed, 1),
        "orders_per_second": round(result.orders_per_second, 1),
    }
    stage.scale_results.append(outcome)
    run.result = outcome
    run.say(f"{count} orders in {outcome['seconds']} s: {outcome['orders_per_second']} orders per second.", "ok")
    run.say("Throughput follows the number of workers. On Kubernetes, KEDA adds them on queue backlog.", "point")


async def brain(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Stop the History service while an order waits; start it again; nothing is lost.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    stage.workers_ready(run)
    order = Order(next_order_id(), "pat@example.com", 5000.0, step_seconds=1, approval_timeout_seconds=600)
    await stage.start_order(run, order)
    follower = asyncio.create_task(stage.follow(run, order.order_id))
    handle = stage.client.get_workflow_handle(order.order_id)
    while (await handle.query(OrderWorkflow.status)) != "waiting for approval":
        await asyncio.sleep(0.5)
    try:
        await _docker("stop", HISTORY_CONTAINER)
        run.say("Stopped Temporal's History service (docker stop temporal-history).", "error")
        began = time.monotonic()
        try:
            await asyncio.wait_for(handle.describe(), 12)
            run.say("The service still answered.", "warn")
        except Exception:  # noqa: BLE001 - the failure is the point of this step
            run.say(
                f"Requests now fail after {time.monotonic() - began:.0f} s: the front door is up, History is not.",
                "warn",
            )
    finally:
        await _docker("start", HISTORY_CONTAINER)
    run.say("Started History again.", "step")
    status = await _retry(lambda: handle.query(OrderWorkflow.status), seconds=60)
    run.say(f"The order reports: {status}. Its state was in the database throughout.", "ok")
    await handle.execute_update(OrderWorkflow.decide, "approve")
    await follower
    run.say("Every service but the database is stateless. Running that at scale is what Temporal Cloud does.", "point")


async def _docker(*args: str) -> None:
    """Run a docker command against the demo cluster and raise if it fails."""
    process = await asyncio.create_subprocess_exec(
        "docker", *args, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE
    )
    _, err = await process.communicate()
    if process.returncode:
        raise RuntimeError(f"docker {' '.join(args)} failed: {err.decode().strip()}")


async def _retry(call: Callable[[], Awaitable[Any]], seconds: float) -> Any:
    """Call until it succeeds or ``seconds`` pass, then raise the last error."""
    deadline = time.monotonic() + seconds
    while True:
        try:
            return await asyncio.wait_for(call(), 3)
        except Exception:
            if time.monotonic() > deadline:
                raise
            await asyncio.sleep(1)
