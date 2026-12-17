"""A ticket that works on itself, against a scripted ticket system over real HTTP.

The shop and the model are replaced by functions with the same names as the steps that use them.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import httpx
import pytest
from temporalio import activity
from temporalio.client import Client, WorkflowHandle
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

from blocks.inbox import Message
from connect import call as calling
from connect import hooks
from live.shared import Advice, Evidence, Release
from services import webhooks
from tickets import door, shared
from tickets.sweep import find_unknown
from tickets.workflow import SweepWorkflow, TicketWorkflow, chosen
from tools import record_histories as histories

from .ticket_server import TicketServer

CHOICES = ["roll back", "restart", "hand over"]


class Shop:
    """The shop and the model, as the steps see them."""

    def __init__(self, works: list[bool], advises: str | None = "roll back") -> None:
        """Say whether the checkout works after each fix, and what the model recommends."""
        self.works, self.advises, self.fixes = works, advises, []

    def steps(self) -> list[Any]:
        """The steps of the same names."""

        @activity.defn
        async def read_log() -> list[str]:
            """The error in the shop's log."""
            return ["3 times: ERROR checkout failed: KeyError: 'TAX_RATE'"]

        @activity.defn
        async def list_releases() -> list[Release]:
            """The bad release and the one before it."""
            return [Release("1.5.0", 1.0, "a person"), Release("1.4.0", 0.0, "the pipeline")]

        @activity.defn
        async def ask_model(evidence: Evidence) -> Advice:
            """The advice this shop was made with."""
            if self.advises is None:
                raise ApplicationError("the model is off", non_retryable=True)
            return Advice("A setting is missing.", "KeyError: 'TAX_RATE'", self.advises)

        @activity.defn
        async def apply_fix(fix: str, version: str) -> str:
            """Write the fix down."""
            self.fixes.append((fix, version))
            return "done"

        @activity.defn
        async def checkout_works() -> bool:
            """The next answer this shop was made with."""
            return self.works.pop(0)

        return [read_log, list_releases, ask_model, apply_fix, checkout_works]


@asynccontextmanager
async def desk(env: WorkflowEnvironment, shop: Shop, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Client]:
    """Run the worker of the tickets, on a queue and with ids that no other test has.

    Args:
        env: The test server.
        shop: The shop it repairs.
        monkeypatch: Puts the names back afterwards.

    Yields:
        The client to talk to the workflow with.
    """
    mine = uuid.uuid4().hex[:8]
    monkeypatch.setattr(door, "QUEUE", mine)
    for module in (door, __import__("tickets.sweep", fromlist=["x"])):
        monkeypatch.setattr(module, "workflow_id", lambda number: f"{mine}-{number}")
    steps = [calling.call_product, find_unknown, *shop.steps()]
    async with Worker(env.client, task_queue=mine, workflows=[TicketWorkflow, SweepWorkflow], activities=steps):
        yield env.client


async def opened(client: Client, tickets: TicketServer, *labels: str) -> WorkflowHandle[Any, str]:
    """Open ticket 2 and tell its workflow.

    Args:
        client: The client.
        tickets: The ticket system.
        *labels: The ticket's labels.

    Returns:
        The workflow.
    """
    issue = tickets.open(2, *labels)
    assert await door.deliver(client, issue, Message("d1", "opened"))
    return client.get_workflow_handle(door.workflow_id(2))


async def ended(env: WorkflowEnvironment, handle: WorkflowHandle[Any, str]) -> str:
    """Wait for the end, skipping the time in which nothing happens.

    Args:
        env: The test server.
        handle: The workflow.

    Returns:
        Its result.
    """
    async with env.time_skipping_unlocked():  # only the handle of a start does this by itself
        return await handle.result()


async def asked(handle: WorkflowHandle[Any, str]) -> dict[str, Any]:
    """Wait until the workflow asks.

    Args:
        handle: The workflow.

    Returns:
        The question and its choices.
    """
    for _ in range(200):
        if question := await handle.query("awaiting"):
            return question
        await asyncio.sleep(0.05)
    raise AssertionError("it never asked")


async def write(client: Client, tickets: TicketServer, person: str, text: str) -> bool:
    """Write into ticket 2, and deliver the news about it.

    Args:
        client: The client.
        tickets: The ticket system.
        person: Who writes.
        text: The comment.

    Returns:
        Whether it was passed on to the workflow.
    """
    return await door.deliver(client, tickets.issues[2], door.comment(tickets.write(2, person, text)))


# ------------------------------------------------------------------------------------------------ the workflow


async def test_record_a_ticket_from_its_opening_to_its_end(
    env: WorkflowEnvironment, tickets: TicketServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    shop = Shop([False, True])
    async with desk(env, shop, monkeypatch) as client:
        with env.auto_time_skipping_disabled():
            handle = await opened(client, tickets)
            assert sorted((await asked(handle))["options"]) == ["hand over", "restart", "roll back"]
            await write(client, tickets, "demo", "what is this?")
            await write(client, tickets, "sam", "Roll back!")
            await write(client, tickets, "demo", "> the line before\nRoll back, please")
            while len(tickets.said(2)) < 6:
                await asyncio.sleep(0.05)
            await asked(handle)
            await write(client, tickets, "demo", "restart")
            assert await handle.result() == "fixed: restart"
        history = await handle.fetch_history()
    assert shop.fixes == [("roll back", "1.5.0"), ("restart", "1.5.0")]
    said = tickets.said(2)
    assert said[0].startswith("Thank you, @sam.") and "KeyError" in said[1] and "**roll back**" in said[1]
    assert said[2].startswith("@demo: I need one of these") and said[3].startswith("@sam: only somebody")
    assert "did not help" in said[4] and said[-1].endswith("I close this ticket.") and len(said) == 7
    assert tickets.issues[2]["state"] == "closed"
    assert "xxxx" not in history.to_json()  # what nobody asked for is not in the history
    await Replayer(workflows=[TicketWorkflow]).replay_workflow(history)
    if histories.recording():
        histories.save("ticket", history)


async def test_a_comment_that_was_never_delivered_is_found(
    env: WorkflowEnvironment, tickets: TicketServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with desk(env, Shop([True]), monkeypatch) as client:
        with env.auto_time_skipping_disabled():
            handle = await opened(client, tickets)
            await asked(handle)
            tickets.write(2, "demo", "yes")  # and nobody is told
        result = await ended(env, handle)
    assert result.startswith("fixed") and tickets.issues[2]["state"] == "closed"


async def test_nobody_answers_an_urgent_ticket(
    env: WorkflowEnvironment, tickets: TicketServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    shop = Shop([], advises=None)
    async with desk(env, shop, monkeypatch) as client:
        handle = await opened(client, tickets, shared.URGENT)
        assert await ended(env, handle) == "handed over to a person"
    labels = [label["name"] for label in tickets.issues[2]["labels"]]
    assert labels == [shared.URGENT, shared.WAITING, shared.NEEDS_PERSON]
    assert [text for text in tickets.said(2) if "still waiting" in text] == ["@demo: I am still waiting for an answer."]
    assert not shop.fixes and tickets.issues[2]["state"] == "open"


async def test_a_person_who_closes_the_ticket_ends_it(
    env: WorkflowEnvironment, tickets: TicketServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with desk(env, Shop([]), monkeypatch) as client:
        with env.auto_time_skipping_disabled():
            handle = await opened(client, tickets)
            await asked(handle)
            await door.deliver(client, tickets.issues[2], Message("d9", "closed", {"by": "demo"}))
            assert await handle.result() == "closed by a person"
            assert not await write(client, tickets, "demo", "roll back"), "a ticket is worked on once"


async def test_a_button_on_the_page_answers_as_well(
    env: WorkflowEnvironment, tickets: TicketServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with desk(env, Shop([]), monkeypatch) as client:
        with env.auto_time_skipping_disabled():
            handle = await opened(client, tickets)
            await asked(handle)
            await handle.execute_update("decide", "hand over")
            assert await handle.result() == "handed over to a person"


async def test_every_comment_is_written_once_whatever_the_ticket_system_answers(
    env: WorkflowEnvironment, tickets: TicketServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with desk(env, Shop([]), monkeypatch) as client:
        tickets.refusals = [(503, {}), (429, {"Retry-After": "1"}), (500, {})]
        calling.LOSE_REPLY.touch()
        await ended(env, await opened(client, tickets, shared.URGENT))
    assert not calling.LOSE_REPLY.exists(), "the answer was lost"
    said = tickets.said(2)
    assert len(said) == len(set(said)) == 4


async def test_the_sweep_starts_what_nobody_was_told_about(
    env: WorkflowEnvironment, tickets: TicketServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with desk(env, Shop([]), monkeypatch) as client:
        await ended(env, await opened(client, tickets, shared.URGENT))
        tickets.open(3, shared.URGENT)
        for found in ([1, 3], []):  # ticket 1 was there from the beginning, ticket 2 is known
            swept = await client.execute_workflow(SweepWorkflow.run, id=uuid.uuid4().hex, task_queue=door.QUEUE)
            assert swept == found


# ------------------------------------------------------------------------------------------------ the answer


@pytest.mark.parametrize(
    ("text", "choice"),
    [
        ("Roll back", "roll back"),
        ("**roll-back** please", "roll back"),
        ("/restart", "restart"),
        ("Yes.", "roll back"),
        ("> Answer with roll back\nhand over, I take it", "hand over"),
        ("Do not roll back", None),
        ("yesterday it worked", None),
        ("", None),
    ],
)
def test_only_a_clear_answer_counts(text: str, choice: str | None) -> None:
    assert chosen(text, CHOICES) == choice


# ------------------------------------------------------------------------------------------------ the door


@pytest.mark.parametrize(
    ("event", "sender", "kind"),
    [
        ("issues.opened", "sam", "opened"),
        ("issues.closed", "demo", "closed"),
        ("issues.closed", "temporal", None),
        ("issue_comment.created", "demo", "comment"),
        ("issue_comment.created", "temporal", None),
        ("issues.label_updated", "demo", None),
    ],
)
def test_the_door_knows_what_matters(event: str, sender: str, kind: str | None) -> None:
    written = {"id": 5, "body": "yes", "user": {"login": sender}}
    message = door.message_about(hooks.News("d1", event, {"sender": {"login": sender}, "comment": written}))
    assert (message.kind if message else None) == kind


async def test_a_delivery_starts_one_workflow_however_often_it_comes(
    quiet_server: WorkflowEnvironment, tickets: TicketServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GITEA_HOOK_KEY", "both")
    issue = tickets.open(2)
    body = json.dumps({"action": "opened", "issue": issue, "sender": issue["user"]}).encode()
    headers = {hooks.SIGNATURE: hooks.sign("both", body), hooks.EVENT: "issues", hooks.DELIVERY: "d1"}
    api = webhooks.build(quiet_server.client)
    door_client = httpx.AsyncClient(transport=httpx.ASGITransport(app=api), base_url="http://door")
    async with api.router.lifespan_context(api), door_client as http:
        for _ in range(3):
            answer = await http.post("/products/gitea", content=body, headers=headers)
            assert answer.json() == {"message": "delivered"}
        assert (await http.post("/products/gitea", content=body)).status_code == 401
        assert (await http.post("/products/other", content=body, headers=headers)).status_code == 401
    history = await quiet_server.client.get_workflow_handle(shared.workflow_id(2)).fetch_history()
    started = [event for event in history.events if event.HasField("workflow_execution_started_event_attributes")]
    assert len(started) == 1
