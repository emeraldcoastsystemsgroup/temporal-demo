"""The three business processes across many systems, and what every script of the business page shares.

Each run ends by asking every system what it holds about the process and comparing that with what should be there.
If they do not agree, the run fails.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

from temporalio.client import WorkflowUpdateFailedError

from business.shared import Application, SalesOrder, Subscription
from business.start import laptops, new_id, start

from .. import observe
from ..company import TITLES, Company
from .base import Run, Stage

COMPLETED = {"inventory": ["reserved"], "payments": ["charged"], "shipping": ["delivered"], "ledger": 1, "notices": 1}
CANCELLED = {"inventory": ["put back"], "payments": ["refunded"], "shipping": [], "ledger": 0, "notices": 1}
"""What each system must hold about an order that ended this way: the states of its records, or how many there are."""

Expected = dict[str, Any]


async def prepare(stage: Stage, run: Run) -> Company:
    """Bring every system to its normal state, and say what that took.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.

    Returns:
        The systems, ready for an order.
    """
    for line in await stage.company.ready():
        run.say(line)
    return stage.company


async def place(stage: Stage, run: Run, **changes: Any) -> SalesOrder:
    """Start an order and put it on the screen.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        **changes: Fields of the order to set.

    Returns:
        The order that was started.
    """
    order = laptops(new_id("sale"), **changes)
    await start(stage.client, order)
    run.workflow_id = order.order_id
    run.say(f"Order {order.order_id}: 2 laptops, ${order.total:,.2f}, to {order.address}.", "step")
    return order


async def compare(stage: Stage, run: Run, process: str, expected: Expected) -> None:
    """Show what every system holds about the process. Any difference from ``expected`` fails the run.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        process: The business process's id.
        expected: What each system should hold.

    Raises:
        AssertionError: A system holds something else.
    """
    if wrong := await differences(stage, run, process, expected):
        raise AssertionError(f"the systems do not agree: {', '.join(wrong)}")


async def differences(stage: Stage, run: Run, process: str, expected: Expected) -> list[str]:
    """Show what every system holds about the process.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        process: The business process's id.
        expected: What each system should hold.

    Returns:
        The systems that hold something else.
    """
    facts = await stage.company.facts(process)
    rows, wrong = [], []
    for system, wanted in expected.items():
        held = facts.get(system, [])
        good = len(held) == wanted if isinstance(wanted, int) else [row["state"] for row in held] == wanted
        if not good:
            wrong.append(TITLES[system])
        shown = "; ".join(f"{row['what']}: {row['state']}" for row in held) or "nothing"
        rows.append([TITLES[system], shown, "yes" if good else "NO"])
    run.show_table(["System", "What it holds", "Right"], rows)
    return wrong


async def until_stage(stage: Stage, process: str, words: str, timeout: float = 40) -> None:
    """Wait until a process says it is at this stage.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        process: The process's id.
        words: Part of the stage's name.
        timeout: How long to wait, in seconds.

    Raises:
        TimeoutError: It did not get there in time.
    """
    handle = stage.client.get_workflow_handle(process)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if words in str(await observe.ask(handle, "stage")):
            return
        await asyncio.sleep(0.3)
    raise TimeoutError(f"{process} did not get to {words!r} in {timeout:g} s")


async def press(run: Run, action: str, label: str) -> None:
    """Offer a button and wait for it. Unattended, or after a minute and a half, it presses itself.

    Args:
        run: The run to narrate on the page.
        action: The button's id.
        label: The button's text.
    """
    run.offer((action, label))
    await run.wait_for_action(4 if run.unattended else 90)
    run.actions = []


# ------------------------------------------------------------------------------------------------ the processes


async def sale(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Carry an order from the warehouse to the books.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    await prepare(stage, run)
    order = await place(stage, run)
    await stage.follow(run, order.order_id)
    await compare(stage, run, order.order_id, COMPLETED)
    run.say("Five systems, five databases, no shared transaction. The workflow is the only place that knows the "
            "whole order.", "point")  # fmt: skip


async def onboarding(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Open a new customer: checks side by side, an answer that comes later, reminders, a person's review.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    company = await prepare(stage, run)
    who = Application(new_id("customer"), str(params.get("name", "Pat Lee")), bool(params.get("documents", True)))
    await start(stage.client, who)
    run.workflow_id = who.customer_id
    run.say(f"{who.name} wants to become a customer.", "step")
    following = asyncio.create_task(stage.follow(run, who.customer_id))
    if not who.documents:
        run.say("The documents are missing, so the identity check cannot start. Reminders go out every 8 s.")
        await press(run, "documents", "The customer uploads the documents")
        await company.documents_arrive(who.customer_id)
        run.say("The documents are there. The identity provider starts its check.", "ok")
    if run.unattended and who.name == "Sam Rivera":
        await until_stage(stage, who.customer_id, "waiting for a review")
        await stage.client.get_workflow_handle(who.customer_id).execute_update("decide", "accept")
    view = await following
    joined = view.result["state"] == "customer"
    expected: Expected = {"customers": ["active" if joined else "closed"], "ledger": 1 if joined else 0}
    await compare(stage, run, who.customer_id, expected)
    run.say("While it waits for a provider, a person or a document, nothing runs and nothing is held open. "
            "The wait could be a month.", "point")  # fmt: skip


async def subscription(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Bill a subscription whose month lasts six seconds, and change it while it runs.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    await prepare(stage, run)
    sub = Subscription(new_id("subscription"), "Pat Lee")
    handle = await start(stage.client, sub)
    run.workflow_id = sub.subscription_id
    run.say("Pat takes the basic plan, $20.00 a month. Here a month lasts 6 seconds.", "step")
    changes = {
        "pro": ("Change to the pro plan", "change_plan", ["pro"]),
        "expire": ("The card expires", "change_card", ["card-expired"]),
        "renew": ("The customer gives a new card", "change_card", ["card-good"]),
        "cancel": ("Cancel", "cancel", []),
    }
    following = asyncio.create_task(stage.follow(run, sub.subscription_id))
    plan = iter(["pro", "expire", "renew", "cancel"])
    deadline = time.monotonic() + 180
    while not following.done():
        run.offer(*((key, label) for key, (label, *_) in changes.items()))
        chosen = await run.wait_for_action(7 if run.unattended else 2)
        if run.unattended:
            chosen = next(plan, None)
        elif time.monotonic() > deadline:
            chosen = "cancel"
            run.say("Three minutes are up, so this demonstration cancels the subscription.")
        if chosen and not following.done():
            label, update, arguments = changes[chosen]
            try:
                answer = await handle.execute_update(update, args=arguments)
                run.say(f"{label}: {answer}.", "ok")
            except WorkflowUpdateFailedError as error:
                run.say(f"{label}: {observe.refusal(error)}", "warn")
    run.actions = []
    result = (await following).result
    paid = round(result["collected"])
    facts = await stage.company.facts(sub.subscription_id)
    await compare(stage, run, sub.subscription_id, {
        "payments": ["charged"] * len(facts["payments"]), "ledger": len(facts["payments"]),
        "customers": [result["state"]],
    })  # fmt: skip
    run.say(f"{len(facts['payments'])} months paid, ${paid:,} collected, one invoice for each. One workflow is one "
            "customer, for as long as the customer stays.", "point")  # fmt: skip
