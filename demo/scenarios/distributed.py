"""Faults below the programs, and queues under load: a split network, a power cut, a rush, a greedy customer, a limit.

Every one of them acts on the real thing: packets that disappear between Kubernetes and Temporal, containers that are
killed, pods that are added, and limits that the Temporal Service keeps to.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any

import httpx
from temporalio.client import WorkflowHandle
from temporalio.common import Priority, WorkflowIDConflictPolicy
from temporalio.service import RPCError

from blocks.containers import DATABASE, HISTORY, MATCHING, cut, heal, power_off, power_on
from blocks.scaler import Scaler
from blocks.settings import ROOT
from business.order_to_cash import OrderToCashWorkflow
from business.shared import GENERAL, SalesOrder
from business.start import laptops, new_id, start
from busy.limits import limit
from busy.shared import PARTNER, QUEUES, Job, Quote
from busy.workflow import JobWorkflow, QuoteWorkflow

from .. import languages, observe
from ..company import USUAL_WORKERS, Company
from .base import Run, Stage
from .business import COMPLETED, compare, place, prepare, press

MOST_PODS = 6
"""How many general workers the scaler may run: what this computer's Kubernetes has memory for."""

TASKS_FOR_A_POD = 15

SPLIT_SECONDS = 20
"""How long the network stays split before anybody may connect it again: longer than a step's heartbeat timeout."""


# ------------------------------------------------------------------------------------------------ load


async def rush(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Start many orders at once, with one worker pod, or with a scaler that adds pods while work waits.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    company, count = await prepare(stage, run), int(params.get("count", 120))
    scaler = Scaler(least=1, most=MOST_PODS, each=TASKS_FOR_A_POD) if params.get("scaler", True) else None
    workers = languages.named("general-worker")
    try:
        await company.kubernetes.scale(workers, 1)
        await company.kubernetes.settled(workers, 1)
        batch, began = new_id("rush"), time.monotonic()
        orders = [laptops(f"{batch}-{number}", 1, delivery_seconds=0.5) for number in range(count)]
        await asyncio.gather(*(start(stage.client, order) for order in orders))
        run.workflow_id = orders[-1].order_id
        run.say(f"{count} orders came in at once. One worker pod runs.", "step")
        most = await _watch(stage, run, batch, count, scaler)
        took = time.monotonic() - began
    finally:
        await company.kubernetes.scale(workers, USUAL_WORKERS)
    who = "the scaler" if scaler else "nobody"
    stage.rush_results = [*(row for row in stage.rush_results if row[0] != who), [who, count, most, f"{took:.0f} s"]]
    run.show_table(["Who adds pods", "Orders", "Most pods", "All shipped after"], sorted(stage.rush_results))
    run.say("The Temporal Service knows how much waits in each queue. That number, not the processor's load, says how "
            "many workers are needed. KEDA reads the same number in production.", "point")  # fmt: skip


async def _watch(stage: Stage, run: Run, batch: str, count: int, scaler: Scaler | None) -> int:
    """Draw the queue and the pods until every order is shipped, and let the scaler act. Returns the most pods."""
    cluster, most, asked = stage.company.kubernetes, 1, 1
    workers, waits_in = languages.named("general-worker"), languages.named(GENERAL)
    began = time.monotonic()
    while True:
        queue, pods, parcels = await asyncio.gather(
            observe.task_queue(stage.client, waits_in), cluster.pods(), stage.company.parcels(batch)
        )
        waiting, seconds = int(queue["backlog"]), time.monotonic() - began
        running: int = sum(pod.app == workers and pod.ready for pod in pods)
        most = max(most, int(running))
        run.draw(steps_waiting=waiting, worker_pods=running)
        run.progress = {"done": parcels, "total": count, "unit": "orders shipped", "elapsed": round(seconds, 1),
                        "per_second": round(parcels / max(seconds, 0.1), 1)}  # fmt: skip
        if parcels >= count:
            return most
        if scaler and (wanted := scaler.wanted(waiting, time.monotonic(), asked)) != asked:
            run.say(f"{waiting} steps wait. The scaler asks for {wanted} pods instead of {asked}.", "step")
            asked = wanted
            await cluster.scale(workers, wanted)
        await asyncio.sleep(1)


async def fair(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Let a small customer arrive behind a big one, in a queue that takes turns, or in one that does not.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    keys, big, small = bool(params.get("fair", True)), 300, 10
    stage.workers_ready(run, "busy-jobs")
    batch = new_id("fair")

    async def send(customer: str, count: int) -> list[WorkflowHandle[Any, str]]:
        """Start a customer's jobs."""
        turn = Priority(fairness_key=customer) if keys else Priority.default
        return await asyncio.gather(
            *(
                stage.client.start_workflow(
                    JobWorkflow.run,
                    Job(customer, number),
                    id=f"{batch}-{customer}-{number}",
                    task_queue=QUEUES["jobs"],
                    priority=turn,
                )
                for number in range(count)
            )
        )

    many = await send("big", big)
    run.say(f"The customer “big” sent {big} jobs. The worker does 4 at a time.", "step")
    await asyncio.sleep(1)
    began = time.monotonic()
    few = await send("small", small)
    run.say(f"The customer “small” sent {small} jobs, one second later.", "step")
    run.workflow_id = few[-1].id
    waits = asyncio.create_task(_ends(few, began))
    everything = asyncio.create_task(_ends(many, began))
    while not everything.done():
        queue = await observe.task_queue(stage.client, languages.named(QUEUES["jobs"]))
        run.draw(jobs_waiting=queue["backlog"])
        await asyncio.wait([everything], timeout=1)
    how = "in turns" if keys else "first come, first served"
    row = [how, f"{(await waits):.1f} s", f"{(await everything):.1f} s"]
    stage.fair_results = [*(other for other in stage.fair_results if other[0] != how), row]
    run.show_table(["The queue gives out work", f"small: all {small} done", f"big: all {big} done"], stage.fair_results)
    run.say("Each job carries its customer's name as a fairness key. The queue takes the customers in turns, so one "
            "customer's load is that customer's wait. No queue for each customer, no extra workers." if keys else
            "One queue, one line: the small customer waits for the big one.", "point")  # fmt: skip


async def _ends(handles: Sequence[WorkflowHandle[Any, Any]], began: float) -> float:
    """Wait for the workflows. Returns the seconds until the last one ended."""
    await asyncio.gather(*(handle.result() for handle in handles))
    return time.monotonic() - began


async def slow_partner(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Ask a partner that takes 5 requests a second for 60 prices, with and without a limit on the queue.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    count, per_second = 60, 4.0 if params.get("limit", True) else None
    stage.pool.stop_all("partner")
    stage.pool.start("partner")  # a new one, which has counted nothing
    stage.workers_ready(run, "busy-quotes", 2)
    await limit(stage.client, languages.named(QUEUES["quotes"]), per_second, "the partner takes 5 requests a second")
    run.say("The partner answers 5 requests a second and refuses the rest. Two workers could send 8 at a time.")
    if per_second:
        run.say(f"The queue gives out {per_second:g} tasks a second, for all workers together. Nothing was "
                "released.", "step")  # fmt: skip
    batch, began = new_id("quotes"), time.monotonic()
    handles = [
        await stage.client.start_workflow(
            QuoteWorkflow.run, Quote(batch, number), id=f"{batch}-{number}", task_queue=QUEUES["quotes"]
        )
        for number in range(count)
    ]
    run.workflow_id = handles[-1].id
    everything = asyncio.create_task(_ends(handles, began))
    while not everything.done():
        seen = await _partner()
        run.draw(answered=seen["answered"], refused=seen["refused"])
        await asyncio.wait([everything], timeout=1)
    seen = await _partner()
    how = "a limit on the queue" if per_second else "only retries"
    row = [how, count, seen["answered"] + seen["refused"], seen["refused"], f"{(await everything):.0f} s"]
    stage.limit_results = [*(other for other in stage.limit_results if other[0] != how), row]
    columns = ["What protects the partner", "Prices wanted", "Requests sent", "Refused", "All known after"]
    run.show_table(columns, stage.limit_results)
    run.say("A limit in each worker's code would have to know how many workers there are. This one belongs to the "
            "queue, and can be changed while it runs." if per_second else
            "Every price came in the end, because a refused step is tried again when the partner said. But the partner "
            "was asked far too often.", "point")  # fmt: skip


async def _partner() -> dict[str, int]:
    """Ask the partner's service what it has seen."""
    transport = httpx.AsyncHTTPTransport(uds=str(ROOT / PARTNER), retries=5)
    async with httpx.AsyncClient(transport=transport, base_url="http://partner") as http:
        seen: dict[str, int] = (await http.get("/seen")).raise_for_status().json()
    return seen


# ------------------------------------------------------------------------------------------------ faults


async def split(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Cut the network between the workers and Temporal while orders are under way, and connect it again.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    company = await prepare(stage, run)
    orders = [await place(stage, run, delivery_seconds=2) for _ in range(6)]
    await _under_way(stage, company, orders)
    async with _cut_network():
        run.say("The network between Kubernetes and Temporal is cut. Packets disappear; nobody gets an error.", "error")
        run.say("The workers still reach the warehouse and the bank. What they do now, they cannot report.", "warn")
        await asyncio.sleep(SPLIT_SECONDS if not run.unattended else SPLIT_SECONDS / 2)
        await press(run, "connect", "Connect the network again")
    run.say("Connected. Temporal had given up on the steps that were out, and gives them out again.", "ok")
    await asyncio.gather(*(stage.client.get_workflow_handle(order.order_id).result() for order in orders))
    for order in orders:
        await compare(stage, run, order.order_id, COMPLETED)
    again = sum(await asyncio.gather(*(_repeated(stage, order) for order in orders)))
    run.say(f"{again} steps were given out a second time. Six orders, and every system holds each one once.", "ok")
    run.say("A step may run twice: once on each side of the split. Each request carries the same key both times, so "
            "each system did its part once. At least once, plus a key, is as good as once.", "point")  # fmt: skip


async def _repeated(stage: Stage, order: SalesOrder) -> int:
    """Count the steps of an order that needed more than one attempt."""
    history = await stage.client.get_workflow_handle(order.order_id).fetch_history()
    return sum(event.activity_task_started_event_attributes.attempt > 1 for event in history.events)


@asynccontextmanager
async def _cut_network() -> AsyncIterator[None]:
    """Keep the network cut for the length of a block, whatever happens in it."""
    await cut()
    try:
        yield
    finally:
        await heal()


async def power(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Cut the power of Temporal's database and the services beside it while orders are under way.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    company = await prepare(stage, run)
    orders = [await place(stage, run, delivery_seconds=2) for _ in range(3)]
    await _under_way(stage, company, orders)
    killed = (DATABASE, HISTORY, MATCHING)
    await power_off(*killed)
    try:
        run.say(f"Killed {', '.join(killed)} (kill -9): no goodbye, nothing finished.", "error")
        late = laptops(new_id("sale"), delivery_seconds=2)
        placing = asyncio.create_task(_insist(stage, late))
        run.say(f"A customer orders now: {late.order_id}. Temporal cannot take it, so the shop tries again.", "warn")
        await asyncio.sleep(3)
        await press(run, "on", "Switch the power on again")
    finally:
        await power_on(*killed)
    run.say("The power is back. The database reads its log, and the others read the database.", "ok")
    tries = await placing
    run.say(f"Temporal took {late.order_id} after {tries} tries. Its id is the order's, so it exists once.", "ok")
    for order in (*orders, late):
        await _result(stage, order)
        await compare(stage, run, order.order_id, COMPLETED)
    run.say("Temporal says yes only after the database has written it down. So everything it ever said yes to was "
            "still there, and the orders went on.", "point")  # fmt: skip


async def _under_way(stage: Stage, company: Company, orders: list[SalesOrder]) -> None:
    """Wait until the first order has been paid, so that some orders are in the middle of their steps."""
    deadline = time.monotonic() + 30
    while not (await company.facts(orders[0].order_id)).get("payments"):
        if time.monotonic() > deadline:
            raise TimeoutError("no order was paid in 30 s")
        await asyncio.sleep(0.2)


async def _insist(stage: Stage, order: SalesOrder) -> int:
    """Start an order until Temporal takes it. Returns how many tries it took."""
    tries = 0
    while True:
        tries += 1
        try:
            await stage.client.start_workflow(
                OrderToCashWorkflow.run,
                order,
                id=order.order_id,
                task_queue=GENERAL,
                id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
                rpc_timeout=timedelta(seconds=3),
            )
            return tries
        except RPCError:
            await asyncio.sleep(1)


async def _result(stage: Stage, order: SalesOrder) -> None:
    """Wait for an order's end, also while the service is still coming back."""
    while True:
        with contextlib.suppress(RPCError):
            await stage.client.get_workflow_handle(order.order_id).result()
            return
        await asyncio.sleep(1)
