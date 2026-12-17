"""A real ticket system, attached to Temporal: a ticket that works on itself, and what happens when things go wrong.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import json
import math
import time
from typing import Any
from uuid import uuid4

from temporalio.client import Client
from temporalio.service import RPCError

from blocks.kubernetes import NotRunningError
from connect.call import LOSE_REPLY
from connect.describe import Operation
from connect.hooks import DELIVERY, EVENT, SIGNATURE, sign
from connect.products import Product, products
from live.shop import Shop
from tickets.attach import CUSTOMER, HERE, HOOK_KEY, SWEEP_ID, attach, switch_hook
from tickets.shared import OWNER, ROBOT, URGENT, workflow_id

from .. import observe
from ..workers import WorkerPool
from .base import Run, Stage
from .business import press

WRONG_TOTAL = ("The checkout gives me an error", "I try to pay and it says that something went wrong.")
ADDRESS = ("My invoice has an old address", "Can you please send it again with the new one?")


async def ready(client: Client, pool: WorkerPool) -> list[str]:
    """Bring the ticket system and its worker to their normal state.

    Args:
        client: The connection to Temporal.
        pool: The worker processes on this computer.

    Returns:
        What had to be done, in words.

    Raises:
        NotRunningError: The ticket system was never deployed.
    """
    if not products()["gitea"].is_connected or not HOOK_KEY.is_file():
        raise NotRunningError
    LOSE_REPLY.unlink(missing_ok=True)
    done = [f"Made {thing}." for thing in await attach(client)]
    if pool.ensure("tickets"):
        done.append("Started a worker for the tickets.")
    return done


class Desk:
    """One run's ticket: opening it, answering in it, and reading it back."""

    def __init__(self, stage: Stage, run: Run) -> None:
        """Keep the stage and the run.

        Args:
            stage: The client, the workers and the helpers that demonstrations share.
            run: The run to narrate on the page.
        """
        self.stage, self.run = stage, run
        self.gitea: Product = products()["gitea"]
        self.number = 0

    async def prepare(self) -> None:
        """Make sure that the ticket system runs and is attached."""
        cluster = self.stage.company.kubernetes
        if not any(pod.app == "tickets" and pod.ready for pod in await cluster.pods()):
            await cluster.scale("tickets", 1)
            await cluster.settled("tickets", 1)
        for line in await ready(self.stage.client, self.stage.pool):
            self.run.say(line)

    async def open(self, title: str, text: str, urgent: bool = False) -> dict[str, Any]:
        """Open a ticket as a customer would.

        Args:
            title: Its title.
            text: What the customer writes.
            urgent: Whether people should answer within seconds instead of minutes.

        Returns:
            The ticket, as the ticket system describes it.
        """
        issue = await self._as(CUSTOMER, "POST", "/issues", {"title": title, "body": text})
        self.number = issue["number"]
        if urgent:
            labels = {label["name"]: label["id"] for label in await self.gitea.call("issueListLabels", **HERE)}
            await self.gitea.call("issueAddLabel", body={"labels": [labels[URGENT]]}, index=self.number, **HERE)
        self.run.say(f"{CUSTOMER} opened ticket {self.number}: {title}. Read it at {issue['html_url']}", "step")
        return issue

    async def write(self, person: str, text: str) -> None:
        """Write a comment as a person.

        Args:
            person: Who writes.
            text: The comment.
        """
        await self._as(person, "POST", f"/issues/{self.number}/comments", {"body": text})
        self.run.say(f"{person} wrote in the ticket: {text}", "ok")

    async def comments(self) -> list[dict[str, Any]]:
        """Read the ticket's comments, oldest first."""
        written: list[dict[str, Any]] = await self.gitea.call("issueGetComments", index=self.number, **HERE)
        return written

    async def question(self) -> dict[str, Any] | None:
        """Read what the ticket's workflow is asking now: the question and its choices, or None."""
        try:
            view = await observe.workflow_view(self.stage.client, workflow_id(self.number))
        except RPCError:  # it has not begun
            return None
        return view.awaiting

    async def answered(self, following: asyncio.Task[Any], choice: str = "") -> None:
        """Offer to answer every question of the workflow in the ticket, until the workflow ends.

        Args:
            following: What ends together with the workflow.
            choice: The answer. Without it: what the workflow recommends.
        """
        last, deadline = None, 0.0
        while not following.done():
            question = await self.question()
            if question != last:
                last, deadline, self.run.actions = question, time.monotonic() + self._patience, []
            if question and not self.run.actions and deadline < math.inf:
                answer = choice or question["options"][0]
                self.run.offer(("answer", f"Write “{answer}” into the ticket as {OWNER}"))
            pressed = await self.run.wait_for_action(1)
            if question and (pressed or time.monotonic() > deadline):
                deadline, self.run.actions = math.inf, []
                await self.write(OWNER, choice or question["options"][0])
        self.run.actions = []

    @property
    def _patience(self) -> float:
        """How long a button waits before it presses itself, in seconds."""
        return 4 if self.run.unattended else 90

    async def compare(self, ending: str) -> None:
        """Check what the ticket system holds: the ticket's state, and every comment of the workflow exactly once.

        Args:
            ending: The state the ticket should have.

        Raises:
            AssertionError: It holds something else.
        """
        issue = await self.gitea.call("issueGetIssue", index=self.number, **HERE)
        marks = [one["body"].rpartition("<!--")[2] for one in await self.comments() if one["user"]["login"] == ROBOT]
        rows = [["Ticket", issue["state"]], ["Labels", ", ".join(one["name"] for one in issue["labels"]) or "none"]]
        rows += [["Comments by the workflow", str(len(marks))], ["Written twice", str(len(marks) - len(set(marks)))]]
        self.run.show_table(["The ticket system holds", ""], rows)
        if issue["state"] != ending or len(marks) != len(set(marks)):
            raise AssertionError(f"the ticket is {issue['state']}, with {len(marks)} comments: {marks}")

    async def _as(self, person: str, method: str, path: str, body: dict[str, Any]) -> dict[str, Any]:
        """Send a request in a person's name, which the workflow's own account may do."""
        where = f"/api/v1/repos/{HERE['owner']}/{HERE['repo']}{path}"
        async with self.gitea.connection() as http:
            answer = await http.request(method, where, params={"sudo": person}, json=body)
        found: dict[str, Any] = answer.raise_for_status().json()
        return found


async def incident(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Break the checkout and let a customer's ticket repair it, with a person's answer in the ticket.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    desk, how = Desk(stage, run), params.get("how", "")
    await desk.prepare()
    async with Shop() as shop:
        await shop.break_down(by_release=True)
        run.say("Somebody released version 1.5.0 of the checkout by hand. Customers get errors.", "error")
        if how == "lost":
            LOSE_REPLY.touch()
            run.say("The ticket system's next answer will be lost, after it has done the work.", "warn")
        await desk.open(*WRONG_TOTAL)
        run.workflow_id = workflow_id(desk.number)
        following = asyncio.create_task(stage.follow(run, run.workflow_id))
        if how == "off":
            await _outage(stage, desk)
        run.say(f"The workflow will ask in the ticket. Answer there as {OWNER} (password temporal-demo), or here.")
        await desk.answered(following)
        view = await following
        fixed = "fixed" in str(view.result)
        await desk.compare("closed" if fixed else "open")
        await shop.repair()
    said = {
        "lost": "The comment was written, but nobody heard so. The second attempt looked into the ticket first, found "
        "the comment by its mark, and did not write another one.",
        "off": "The workflow did the rest while the ticket system was away, and wrote into it when it was back.",
    }
    run.say(said.get(how, "A ticket is one workflow. The webhook started it, plain steps collected the facts, a model "
            "advised, a person decided in the ticket, and the same workflow repaired the shop and closed the "
            "ticket."), "point")  # fmt: skip


async def _outage(stage: Stage, desk: Desk) -> None:
    """Switch the ticket system off while the workflow collects its facts, and on again at the press of a button."""
    cluster, run = stage.company.kubernetes, desk.run
    await cluster.scale("tickets", 0)
    await cluster.settled("tickets", 0)
    run.say("The ticket system is off. The workflow has something to write into it.", "error")
    try:
        await press(run, "on", "Switch the ticket system on again")
    finally:
        await cluster.scale("tickets", 1)
    await cluster.settled("tickets", 1)
    run.say("It is back.", "ok")


async def silence(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Open an urgent ticket that nobody answers.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    desk = Desk(stage, run)
    await desk.prepare()
    await desk.open(*ADDRESS, urgent=True)
    run.workflow_id = workflow_id(desk.number)
    await stage.follow(run, run.workflow_id)
    await desk.compare("open")
    run.say("It looked into the ticket itself, reminded the person on call, set a label, and gave up after the time "
            "that the ticket's urgency allows. Both waits are timers in the workflow. No other program watches the "
            "clock.", "point")  # fmt: skip


async def webhooks(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Deliver a webhook twice, or never.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    desk, twice = Desk(stage, run), params.get("how") != "never"
    await desk.prepare()
    await switch_hook(desk.gitea, on=twice)
    try:
        if twice:
            issue = await desk.open(*ADDRESS)
            await asyncio.gather(*(_deliver_again(stage, issue) for _ in range(3)))
            run.say("Delivered the news about it three more times.", "warn")
        else:
            run.say("The webhook is off: the ticket system tells nobody anything.", "error")
            await desk.open(*ADDRESS, urgent=True)
            await stage.client.get_schedule_handle(SWEEP_ID).trigger()
            run.say("A schedule looks for unknown tickets every five minutes. It looks now.", "step")
        run.workflow_id = workflow_id(desk.number)
        while await desk.question() is None:
            await asyncio.sleep(0.5)
        following = asyncio.create_task(stage.follow(run, run.workflow_id))
        await desk.answered(following, "hand over")
        await following
    finally:
        await switch_hook(desk.gitea, on=True)
    await desk.compare("open")
    run.say("The ticket's number is the Workflow ID, so there is one workflow for it however often it is started, and "
            "a comment counts once whether it was delivered or found.", "point")  # fmt: skip


async def _deliver_again(stage: Stage, issue: dict[str, Any]) -> None:
    """Send the news about a new ticket to the receiver, signed as the ticket system signs it."""
    body = json.dumps({"action": "opened", "issue": issue, "sender": issue["user"]}).encode()
    signature = sign(HOOK_KEY.read_text(encoding="utf-8").strip(), body)
    headers = {SIGNATURE: signature, EVENT: "issues", DELIVERY: str(uuid4()), "Content-Type": "application/json"}
    await stage.company.kubernetes.call("webhooks", "POST", "/products/gitea", content=body, headers=headers)


async def describe(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Read a product's own description, and say what every operation would be as a step.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    product = products()[str(params.get("product", "gitea"))]
    began = time.monotonic()
    found = await product.operations()
    run.say(f"Read {product.name}'s description of itself in {time.monotonic() - began:.1f} s: {product.description}")
    run.say(f"{len(found)} operations. Each one is a step under its own name, such as {product.id}.{_example(found)}."
            , "ok")  # fmt: skip
    free = [one for one in found.values() if one.repeatable]
    run.show_table(
        ["Its requests", "How many", "When an answer is lost"],
        [
            ["GET, HEAD, PUT, DELETE", len(free), "sent again until there is an answer"],
            ["POST, PATCH", len(found) - len(free), "looks first whether it was done, or stops and says so"],
        ],
    )
    if not product.is_connected:
        prefix = product.id.upper().replace("-", "_")
        run.say(f"Not connected: nothing was called. {prefix}_URL and {prefix}_KEY in .env connect it.", "warn")
    run.say("Nobody wrote a connector. The HTTP method says which requests may be repeated, and Retry-After says "
            "when.", "point")  # fmt: skip


def _example(found: dict[str, Operation]) -> str:
    """Pick an operation that makes something, for the narration."""
    makes = [name for name, one in found.items() if one.method == "POST" and ("ssue" in name or "ncident" in name)]
    return next(iter(sorted(makes, key=len)), next(iter(found)))
