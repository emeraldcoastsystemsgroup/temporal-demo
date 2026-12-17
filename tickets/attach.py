"""Prepares the ticket system: two people, a project, the labels, the webhook, and the sweep every five minutes.

Everything is done through the system's own API, as its description says. What is there already stays as it is, so this
can run at any time: ``python -m tickets.attach``.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

import httpx
from temporalio.client import (
    Client,
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleAlreadyRunningError,
    ScheduleIntervalSpec,
    ScheduleSpec,
)

from blocks.settings import ROOT
from connect.products import Product, products
from tour.shared import connect

from .shared import NEEDS_PERSON, OWNER, PROJECT, QUEUE, SWEEP, URGENT, WAITING

HOOK_URL = "http://webhooks/products/gitea"
"""Where the ticket system delivers its news, inside Kubernetes."""

HOOK_KEY = ROOT / "k3s" / "state" / "tickets-hook"
SWEEP_ID = "tickets-sweep"
CUSTOMER = "sam"
PEOPLE = {OWNER: "Demo, on call", CUSTOMER: "Sam, a customer"}
PASSWORD = "temporal-demo"
"""Both people's password. The system runs on this computer only, and holds nothing but the demonstration's tickets."""

LABELS = {WAITING: "#fbca04", URGENT: "#b60205", NEEDS_PERSON: "#5319e7"}
HERE = {"owner": OWNER, "repo": PROJECT}


async def attach(client: Client) -> list[str]:
    """Bring the ticket system to the state that the workflows expect.

    Args:
        client: The connection to Temporal.

    Returns:
        What had to be made, in words.
    """
    gitea, made = products()["gitea"], []
    for login, name in PEOPLE.items():
        if await missing(gitea, "userGet", username=login):
            person = {"username": login, "full_name": name, "email": f"{login}@example.com", "password": PASSWORD}
            await gitea.call("adminCreateUser", body={**person, "must_change_password": False})
            made.append(f"the account {login}")
    if await missing(gitea, "repoGet", **HERE):
        about = {"name": PROJECT, "description": "The shop's checkout service", "auto_init": True}
        await gitea.call("adminCreateRepo", body=about, username=OWNER)
        made.append(f"the project {OWNER}/{PROJECT}")
    known = {label["name"] for label in await gitea.call("issueListLabels", **HERE)}
    for label in LABELS.keys() - known:
        await gitea.call("issueCreateLabel", body={"name": label, "color": LABELS[label]}, **HERE)
        made.append(f"the label {label}")
    if await switch_hook(gitea, on=True):
        made.append("the webhook")
    try:
        await client.create_schedule(SWEEP_ID, sweep())
        made.append("the sweep every five minutes")
    except ScheduleAlreadyRunningError:
        pass
    return made


async def missing(product: Product, operation: str, **arguments: Any) -> bool:
    """Ask whether something is not there yet.

    Args:
        product: The product.
        operation: The operation that reads it.
        **arguments: Its arguments.

    Returns:
        True when the answer is "not found".
    """
    try:
        await product.call(operation, **arguments)
    except httpx.HTTPStatusError as error:
        if error.response.status_code != httpx.codes.NOT_FOUND:
            raise
        return True
    return False


async def switch_hook(gitea: Product, on: bool) -> bool:
    """Switch the webhook on or off, and make it when there is none.

    Args:
        gitea: The ticket system.
        on: Whether it should deliver.

    Returns:
        Whether it had to be made.
    """
    config = {"url": HOOK_URL, "content_type": "json", "secret": HOOK_KEY.read_text(encoding="utf-8").strip()}
    wanted = {"active": on, "events": ["issues", "issue_comment"], "config": config}
    for hook in await gitea.call("repoListHooks", **HERE):
        if hook["config"]["url"] == HOOK_URL:
            await gitea.call("repoEditHook", body=wanted, id=hook["id"], **HERE)
            return False
    await gitea.call("repoCreateHook", body={"type": "gitea", **wanted}, **HERE)
    return True


def sweep() -> Schedule:
    """Describe the schedule that finds tickets nobody told Temporal about."""
    return Schedule(
        action=ScheduleActionStartWorkflow(SWEEP, id=SWEEP_ID, task_queue=QUEUE),
        spec=ScheduleSpec(intervals=[ScheduleIntervalSpec(every=timedelta(minutes=5))]),
    )


async def main() -> None:
    """Prepare everything, and say what was made."""
    print("made:", ", ".join(await attach(await connect())) or "nothing, all of it was there")


if __name__ == "__main__":
    asyncio.run(main())
