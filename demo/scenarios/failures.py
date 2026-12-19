"""What happens to the business processes when the systems, the workers or the messages between them fail.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from typing import Any

from .. import languages, observe
from ..company import QUEUES, USUAL_WORKERS
from .base import Run, Stage
from .business import CANCELLED, COMPLETED, compare, place, prepare, press, until_stage


async def lost_reply(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Lose the payment provider's answer twice, although the payment went through.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    company = await prepare(stage, run)
    await company.fault("payments", "lose_replies", times=2)
    run.say("The next two answers of the payment provider will be lost: it charges, and we get a 504.", "warn")
    order = await place(stage, run)
    await stage.follow(run, order.order_id)
    await compare(stage, run, order.order_id, COMPLETED)
    run.say("Three requests, one charge. A 504 does not say whether the work was done, so the step is sent again with "
            "the same idempotency key, and the provider answers from its own record.", "point")  # fmt: skip


async def refused(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Let the carrier say no after the stock is reserved and the card is charged.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    await prepare(stage, run)
    order = await place(stage, run, address="Base 4, Antarctica")
    await stage.follow(run, order.order_id)
    await compare(stage, run, order.order_id, CANCELLED)
    run.say("No system can roll another one back, so each step leaves an undo step behind. They ran in "
            "reverse: refund, then restock.", "point")  # fmt: skip


async def service_down(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Kill a microservice as the order arrives, or run it with no pods at all.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    company = await prepare(stage, run)
    if params.get("how") == "off":
        await company.kubernetes.scale("shipping", 0)
        await company.kubernetes.settled("shipping", 0)
        run.say("The carrier's service has no pods left.", "error")
        order = await place(stage, run)
        following = asyncio.create_task(stage.follow(run, order.order_id))
        await press(run, "on", "Start the carrier's service again")
        await company.kubernetes.scale("shipping", 1)
        run.say("Asked Kubernetes for one pod.", "ok")
        await following
    else:
        pod = next(pod for pod in await company.kubernetes.pods() if pod.app == "inventory")
        await company.kubernetes.crash(pod.name)
        run.say(f"Killed {pod.name} (kill -9). Kubernetes starts it again.", "error")
        order = await place(stage, run)
        await stage.follow(run, order.order_id)
    await compare(stage, run, order.order_id, COMPLETED)
    run.say("Kubernetes brings the service back; Temporal brings the request back. The workflow has no code for "
            "either.", "point")  # fmt: skip


async def workers_down(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Kill every general worker, or replace them by a new version, while orders are under way.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    company = await prepare(stage, run)
    if params.get("how") == "release":
        orders = [await place(stage, run, delivery_seconds=4) for _ in range(6)]
        await asyncio.sleep(1)
        await company.kubernetes.replace(languages.named("general-worker"))
        run.say("Released: Kubernetes replaces every worker pod. Old ones finish their steps first.", "step")
        await asyncio.gather(*(stage.client.get_workflow_handle(order.order_id).result() for order in orders))
        await company.kubernetes.settled(languages.named("general-worker"), USUAL_WORKERS)
        for order in orders:
            await compare(stage, run, order.order_id, COMPLETED)
        run.say("Six orders were under way. All six finished, each one exactly once in every system.", "point")
        return
    order = await place(stage, run, delivery_seconds=2)
    await until_stage(stage, order.order_id, "on its way")
    workers = languages.named("general-worker")
    for pod in [pod for pod in await company.kubernetes.pods() if pod.app == workers]:
        await company.kubernetes.crash(pod.name)
        run.say(f"Killed {pod.name} (kill -9).", "error")
    run.say("No worker is left. The carrier delivers now and sends its message anyway; Temporal keeps it.", "warn")
    await stage.follow(run, order.order_id)
    await compare(stage, run, order.order_id, COMPLETED)
    run.say("The restarted pods remembered nothing. They read the order's history and went on where it was.", "point")


async def finance_offline(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Switch off the finance worker, the only one that reaches the finance system.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    await prepare(stage, run)
    stage.pool.stop_all("finance")
    run.say("The finance system stands behind a firewall. Its worker, the only one that can reach it, is off.", "error")
    order = await place(stage, run)
    following = asyncio.create_task(stage.follow(run, order.order_id))
    await until_stage(stage, order.order_id, "posting the invoice")
    queue = await observe.task_queue(stage.client, languages.named(QUEUES["finance"]))
    run.say(f"The order is paid and delivered. {queue['backlog']} invoice waits in the queue {queue['name']}.", "warn")
    await press(run, "back", "Start the finance worker")
    stage.pool.start("finance")
    run.say("Started the finance worker. It connects out to Temporal; the firewall has no opening.", "ok")
    await following
    await compare(stage, run, order.order_id, COMPLETED)
    run.say("A worker goes where the system is. Nobody calls in, and what it misses waits for it.", "point")


async def messages(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Let the carrier's message come twice, or never.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    company = await prepare(stage, run)
    twice = params.get("how") != "never"
    await company.fault("shipping", "repeat_messages" if twice else "lose_messages")
    run.say("The carrier will send its message twice." if twice else "The carrier's message will get lost.", "warn")
    order = await place(stage, run, message_seconds=12 if twice else 6)
    await stage.follow(run, order.order_id)
    await compare(stage, run, order.order_id, COMPLETED)
    run.say("Each message has an id, and the workflow counts an id once." if twice else
            "No message for 6 seconds, so the workflow asked the carrier itself.", "point")  # fmt: skip
