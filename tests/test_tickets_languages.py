"""A ticket that works on itself, once for each pairing of the two languages.

The ticket system is the scripted one of ``ticket_server.py`` over real HTTP, as in ``test_tickets.py``. The shop and
the model are not replaced by functions here: a Java worker cannot be given a Python function, so both languages run
their real steps against the pretend cluster and the scripted model of ``test_live_languages.py``. Each case runs in
Python and then in a pairing, and both must write the same comments, ask Temporal for the same steps and timers, and
leave the ticket the same.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import re
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

import pytest
from temporalio.api.enums.v1 import EventType
from temporalio.client import WorkflowHandle
from temporalio.common import WorkflowIDReusePolicy
from temporalio.service import RPCError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from blocks.inbox import Message
from connect import call as calling
from connect import products as known
from live import steps
from tickets import door, shared
from tickets import sweep as sweeping
from tickets.workflow import SweepWorkflow, TicketWorkflow

from .languages import java_missing, java_worker, own_server, steps_on
from .model_server import say
from .test_live_languages import AGE, ROLL_BACK, World, ended, make_world, question, same_world, went
from .ticket_server import TicketServer

CHOICES = ["roll back", "restart", "hand over"]

MARK = re.compile(r"<!-- (\S+)/\w{8}/(\d+) -->")
"""The invisible mark in a comment: the workflow, the first letters of its run, and the comment's number."""

FIRST_NUMBER = 1001
"""The number of the first ticket of this file. No other number in a history has four digits and begins like it."""


# ------------------------------------------------------------------------------------------------ the ticket system


@dataclass
class Office:
    """The ticket system of this file, and the files about it that both languages share.

    Attributes:
        tickets: The ticket system, as the product ``gitea``.
        folder: Where its description is kept, and the file that loses one answer.
        prefix: What the Workflow ID of every ticket of this file begins with, in both languages.
        opened: The numbers of the tickets that were opened since the system was last made new.
    """

    tickets: TicketServer
    folder: Path
    prefix: str = field(default_factory=lambda: f"t{uuid.uuid4().hex[:8]}")
    opened: list[int] = field(default_factory=list)
    _numbers: Iterator[int] = field(default_factory=lambda: itertools.count(FIRST_NUMBER), repr=False)

    def __post_init__(self) -> None:
        """List the product for both languages."""
        self.product = known.Product("gitea", "Gitea", "", "/swagger.v1.json", "token {key}", url=self.tickets.url)
        lines = ["[gitea]", 'name = "Gitea"', 'about = ""', f'url = "{self.tickets.url}"']
        lines += ['description = "/swagger.v1.json"', 'sign_in = "token {key}"', ""]
        (self.folder / "products.toml").write_text("\n".join(lines), encoding="utf-8")

    @property
    def lose_reply(self) -> Path:
        """The file that makes the next answer to a POST get lost, for both languages."""
        return self.folder / "lose-reply"

    @property
    def settings(self) -> dict[str, str]:
        """The variables of a Java worker's environment that point it at this ticket system."""
        return {
            "CONNECT_PRODUCTS": str(self.folder / "products.toml"),
            "CONNECT_STATE": str(self.folder),
            "TICKETS_WORKFLOW_ID": self.prefix,
        }

    def workflow_id(self, number: int) -> str:
        """Name a ticket's workflow, as both languages do in this file.

        Args:
            number: The ticket's number.

        Returns:
            The workflow id.
        """
        return f"{self.prefix}-{number}"

    def fresh(self) -> None:
        """Make the ticket system new: no tickets, nothing refused, nothing asked."""
        for kept in (self.tickets.issues, self.tickets.comments, self.tickets.refusals, self.tickets.requests):
            kept.clear()
        self.opened.clear()
        self.lose_reply.unlink(missing_ok=True)

    def open(self, *labels: str) -> dict[str, Any]:
        """Open a ticket as the customer, under a number that no other ticket of this file has.

        Every run needs a ticket of its own, because a ticket's workflow has the ticket's number in its id and is
        started once.

        Args:
            *labels: The ticket's labels.

        Returns:
            The ticket, as the ticket system describes it.
        """
        self.opened.append(next(self._numbers))
        return self.tickets.open(self.opened[-1], *labels)

    def plain(self, entries: Any) -> Any:
        """Take out of what a run did what belongs to this run alone, so two runs of one case can be compared.

        Args:
            entries: What a run asked Temporal for, or anything else made of lists, records, texts and numbers.

        Returns:
            The same, with each ticket's number as the place it had among the opened ones, each mark without its
            run, and every age of a release as "some time".
        """
        places = {number: f"(ticket {place})" for place, number in enumerate(self.opened, 1)}

        def clean(value: Any) -> Any:
            """Do the same to one value and to everything in it."""
            if isinstance(value, str):
                text = AGE.sub("(some time) ago", MARK.sub(r"<!-- \1/(this run)/\2 -->", value))
                for number, place in places.items():
                    text = re.sub(rf"\b{number}\b", place, text)
                return text
            if isinstance(value, list | tuple):
                return [clean(one) for one in value]
            if isinstance(value, dict):
                return {name: clean(one) for name, one in value.items()}
            return places.get(value, value) if type(value) is int else value

        return clean(entries)


# ------------------------------------------------------------------------------------------------ the fixtures


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone, in place of the session's (see ``own_server``), that skips time when told.

    Left to skip by itself while a result is awaited, the server's clock can end years further on than the run needed,
    and a Java worker takes no more steps once that clock is far enough ahead of its own. Here a test says how long
    its ticket waits (``ended``), and the clock moves that far and no further.
    """
    async with own_server() as environment:
        with environment.auto_time_skipping_disabled():
            yield environment


@pytest.fixture(scope="module")
def world(tmp_path_factory: pytest.TempPathFactory) -> Iterator[World]:
    """The pretend cluster and the scripted model that the steps of both languages repair the shop with."""
    made = make_world(tmp_path_factory.mktemp("shop"))
    yield made
    made.close()


@pytest.fixture(scope="module")
def office(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Office]:
    """The ticket system that both languages work in."""
    made = Office(TicketServer(), tmp_path_factory.mktemp("tickets"))
    yield made
    made.tickets.close()


@pytest.fixture(scope="module")
async def java(env: WorkflowEnvironment, world: World, office: Office) -> AsyncIterator[str]:
    """Run the worker of the tickets in Java for the tests of this file; yields its task queue."""
    if missing := java_missing():
        pytest.skip(missing)
    async with java_worker(env, "tickets.Worker", "--slots", "8", **world.settings, **office.settings) as queue:
        yield queue


@pytest.fixture(autouse=True)
def one_office(state_dir: Path, world: World, office: Office, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Point Python's workflow and steps at the ticket system, the cluster and the model that the Java worker uses."""
    same_world(world, monkeypatch)
    monkeypatch.setattr(known, "STATE", office.folder)
    monkeypatch.setattr(calling, "LOSE_REPLY", office.lose_reply)
    monkeypatch.setattr(calling, "products", lambda: {"gitea": office.product})
    for module in ("tickets.door", "tickets.sweep"):
        monkeypatch.setattr(f"{module}.workflow_id", office.workflow_id)
    office.fresh()
    yield
    world.model_down.unlink(missing_ok=True)


@pytest.fixture
async def python_worker(env: WorkflowEnvironment, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    """Run the worker of the tickets in Python on a task queue of its own; yields the queue's name."""
    queue = f"tickets-test-{uuid.uuid4().hex[:8]}"
    monkeypatch.setattr("tickets.door.QUEUE", queue)  # where Python's sweep starts a ticket's workflow
    async with Worker(
        env.client,
        task_queue=queue,
        workflows=[TicketWorkflow, SweepWorkflow],
        activities=[calling.call_product, sweeping.find_unknown, *steps.ALL],
    ):
        yield queue


@dataclass(frozen=True)
class Desk:
    """Where tickets are worked on in one pairing of languages.

    Attributes:
        env: The test's Temporal Service.
        workflows: The language that runs the workflows.
        steps: The language that runs the steps.
        java: The task queue of the Java worker.
        python: The task queue of the Python worker.
        office: The ticket system.
    """

    env: WorkflowEnvironment
    workflows: str
    steps: str
    java: str = field(repr=False)
    python: str = field(repr=False)
    office: Office = field(repr=False)

    def queue(self, language: str) -> str:
        """Name the task queue of one language's worker.

        Args:
            language: ``python`` or ``java``.

        Returns:
            The task queue.
        """
        return self.java if language == "java" else self.python

    @property
    def memo(self) -> dict[str, Any] | None:
        """The memo that sends a run's steps to the other language's worker, when the pairing is mixed."""
        return steps_on(None if self.steps == self.workflows else self.queue(self.steps))

    async def open(self, *labels: str) -> tuple[int, WorkflowHandle[Any, str]]:
        """Open a ticket and tell its workflow, as the receiver of the webhooks does (``door.deliver``).

        The request is the door's own, one Signal-With-Start, and names besides the pairing's task queue and where
        its steps run.

        Args:
            *labels: The ticket's labels.

        Returns:
            The ticket's number, and its workflow.
        """
        ticket = door.ticket_of(self.office.open(*labels))
        handle = await self.env.client.start_workflow(
            shared.WORKFLOW,
            ticket,
            id=self.office.workflow_id(ticket.number),
            task_queue=self.queue(self.workflows),
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            start_signal="message",
            start_signal_args=[Message("d1", "opened")],
            static_summary=f"#{ticket.number} {ticket.title}",
            memo=self.memo,
            result_type=str,
        )
        return ticket.number, handle

    async def write(self, number: int, person: str, text: str) -> bool:
        """Write into a ticket, and deliver the news about it through the door.

        Args:
            number: The ticket.
            person: Who writes.
            text: The comment.

        Returns:
            Whether it was passed on to the workflow.
        """
        tickets = self.office.tickets
        return await door.deliver(
            self.env.client, tickets.issues[number], door.comment(tickets.write(number, person, text))
        )

    async def said(self, number: int, count: int) -> list[str]:
        """Wait until the workflow has written so many comments into a ticket, and waits for what comes next.

        The comment is in the ticket before its step has ended. A message that came before the workflow went on
        would find it with no wait to make, and one that came after would find it waiting with a timer: the history
        would depend on which was first. So this waits until the workflow has gone on.

        Args:
            number: The ticket.
            count: How many comments.

        Returns:
            The comments, without their marks.
        """
        await until(lambda: len(self.office.tickets.said(number)) >= count)
        await settled(self.env.client.get_workflow_handle(self.office.workflow_id(number)))
        return self.office.tickets.said(number)


PAIRINGS = [("java", "java"), ("java", "python"), ("python", "java")]
"""Which language runs the workflow, and which runs the steps."""


@pytest.fixture(params=PAIRINGS, ids=lambda pairing: f"{pairing[0]} workflow, {pairing[1]} steps")
def desk(
    request: pytest.FixtureRequest, env: WorkflowEnvironment, java: str, python_worker: str, office: Office
) -> Desk:
    """One pairing of languages for a test."""
    workflows, with_steps = request.param
    return Desk(env, workflows, with_steps, java, python_worker, office)


@pytest.fixture
def python(env: WorkflowEnvironment, java: str, python_worker: str, office: Office) -> Desk:
    """The workflow and the steps in Python, to compare a pairing with."""
    return Desk(env, "python", "python", java, python_worker, office)


# ------------------------------------------------------------------------------------------------ helpers


async def until(true: Callable[[], bool]) -> None:
    """Wait until something is so.

    Args:
        true: Says whether it is.
    """
    for _ in range(600):
        if true():
            return
        await asyncio.sleep(0.05)
    raise AssertionError("it never happened")


OPENS = {EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED}
"""The events after which something runs until one of ``CLOSES`` says it ended."""

CLOSES = {
    EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
    EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED,
    EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
    EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED,
    EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
    EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED,
    EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT,
}


async def settled(handle: WorkflowHandle[Any, Any]) -> None:
    """Wait until a workflow runs no step and has no work of its own left: it waits, or it has ended.

    Args:
        handle: The workflow.
    """
    for _ in range(600):
        history = await handle.fetch_history()
        open_ = 0
        for event in history.events:
            open_ += (event.event_type in OPENS) - (event.event_type in CLOSES)
        if open_ <= 0:
            return
        await asyncio.sleep(0.05)
    raise AssertionError("the workflow never settled")


@dataclass
class Seen:
    """What one ticket's run did, to compare with the same case in another pairing.

    Attributes:
        result: How it ended.
        went: The steps and the timers it asked Temporal for, their results and its end.
        signals: The messages it was given, in the order they came.
        said: The comments the workflow wrote.
        labels: The ticket's labels at the end.
        state: Whether the ticket is open.
        asked: What the ticket system was asked.
    """

    result: str
    went: Any
    signals: Any
    said: list[str]
    labels: list[str]
    state: str
    asked: Any


async def seen(desk: Desk, number: int, handle: WorkflowHandle[Any, str], result: str) -> Seen:
    """Collect what a ticket's run that has ended did.

    Args:
        desk: Where it ran.
        number: The ticket.
        handle: Its workflow.
        result: How it ended.

    Returns:
        What it did, without what belongs to this run alone. A message can come a moment sooner or later than a
        step's result, so the messages are listed apart from the rest.
    """
    office = desk.office
    entries = went(await handle.fetch_history())
    issue = office.tickets.issues[number]
    return Seen(
        result,
        office.plain([entry for entry in entries if entry[0] != "signal"]),
        office.plain([entry for entry in entries if entry[0] == "signal"]),
        office.plain(office.tickets.said(number)),
        [label["name"] for label in issue["labels"]],
        issue["state"],
        office.plain(office.tickets.requests),
    )


def labels_of(run: Seen, kind: str = "step") -> list[str]:
    """List the labels of what a run asked Temporal for.

    Args:
        run: The run.
        kind: ``step`` or ``timer``.

    Returns:
        The labels, in the order it asked.
    """
    return [entry[2 if kind == "step" else 1] for entry in run.went if entry[0] == kind]


async def a_moment_ago(env: WorkflowEnvironment) -> float:
    """Name the moment the bad release was made: a hundred seconds before now, by the clock the workflows read.

    Args:
        env: The test server.

    Returns:
        The moment, in Unix seconds. A test asks once, so every run of its case sees the same release.
    """
    return (await env.get_current_time()).timestamp() - 100


def broken_shop(world: World, released: float, *advice: dict[str, Any]) -> None:
    """Put the shop into the state of the incident: version 1.5.0 runs since a moment ago, and every order fails.

    Args:
        world: The cluster and the model.
        released: When 1.5.0 was released, in Unix seconds.
        *advice: What the model says, each time it is asked.
    """
    world.cluster.runs("1.5.0", before="1.4.0", at=released)
    world.model.begin(*(say(json.dumps(one)) for one in advice))


# ------------------------------------------------------------------------------------------------ the workflow


async def test_a_ticket_from_its_opening_to_its_end(
    env: WorkflowEnvironment, desk: Desk, python: Desk, world: World
) -> None:
    released = await a_moment_ago(env)
    runs = []
    for side in (python, desk):
        desk.office.fresh()
        broken_shop(world, released, ROLL_BACK, ROLL_BACK)
        number, handle = await side.open()
        asks = await question(handle)
        assert asks == {"question": "The model says: roll back. Do it?", "options": CHOICES, "timeout_seconds": 600.0}
        assert not world.cluster.changes, "nothing changes before somebody who may decide said so"
        assert await side.write(number, "demo", "what is this?")
        assert (await side.said(number, 3))[2].startswith("@demo: I need one of these")
        assert await side.write(number, "sam", "Restart!")
        assert (await side.said(number, 4))[3].startswith("@sam: only somebody")
        assert await side.write(number, "demo", "> the line before\nRestart, please")  # and it does not help
        await side.said(number, 6)
        assert (await question(handle))["options"] == CHOICES
        assert await side.write(number, "demo", "**roll-back** please")
        result = await ended(env, handle)
        assert world.cluster.release == "1.4.0"
        runs.append(await seen(side, number, handle, result))
    assert runs[1] == runs[0]
    theirs = runs[1]
    assert theirs.result == "fixed: roll back" and theirs.state == "closed" and not theirs.labels
    assert [entry[3] for entry in theirs.went if entry[:2] == ["step", "apply_fix"]] == [
        ["restart", "1.5.0"],
        ["roll back", "1.5.0"],
    ]
    said = theirs.said
    assert said[0] == "Thank you, @sam. I am looking at the checkout now." and len(said) == 7
    assert said[1].splitlines() == [
        "The checkout runs **1.5.0**, released by a person, by hand. It wrote:",
        "",
        "```",
        "3 times: ERROR checkout failed: KeyError: 'TAX_RATE'",
        "INFO checkout 1.5.0 started",
        "```",
        "",
        "A model says: 1.5.0 reads a setting that is not there. It recommends **roll back**. Checked by plain code:",
        "",
        "- [x] the line it quotes is real",
        "- [x] not tried before",
        "- [x] there is a release to go back to",
        "- [x] 1.5.0 came just before this ((some time) ago)",
        "",
        "The model says: roll back. Do it? Answer with **roll back**, **restart**, **hand over**.",
    ]
    assert said[2] == "@demo: I need one of these: **roll back**, **restart**, **hand over**."
    assert said[3] == "@sam: only somebody who may change this project decides."
    assert said[4] == "Done: restart. It did not help. I look again." and "- [ ] not tried before" not in said[5]
    assert said[6] == "Done: roll back. Ten test orders went through. I close this ticket."
    assert "xxxx" not in json.dumps(theirs.went), "what nobody asked for is not in the history"
    waits = [
        "deadline for: The model says: roll back. Do it?",
        *["look into the ticket, in case a message was lost"] * 3,
    ]
    assert labels_of(theirs, "timer")[:4] == waits, "one wait for the page, and a new one for a comment after each"


async def test_a_comment_that_came_before_the_question_is_the_answer(
    env: WorkflowEnvironment, desk: Desk, python: Desk, world: World
) -> None:
    released = await a_moment_ago(env)
    runs = []
    for side in (python, desk):
        desk.office.fresh()
        broken_shop(world, released, ROLL_BACK)
        # The workflow's first comment is refused once, so it is surely still at its beginning when the answer comes.
        desk.office.tickets.refusals.append((503, {}))
        number, handle = await side.open()
        await until(lambda: bool(desk.office.tickets.requests))
        assert await side.write(number, "demo", "Roll back")
        result = await ended(env, handle)
        runs.append(await seen(side, number, handle, result))
    assert runs[1] == runs[0]
    assert runs[1].result == "fixed: roll back" and len(runs[1].signals) == 2
    # The message was there, so nothing waits for one: the only timer is the page's.
    assert labels_of(runs[1], "timer") == ["deadline for: The model says: roll back. Do it?"]


async def test_a_comment_that_was_never_delivered_is_found(
    env: WorkflowEnvironment, desk: Desk, python: Desk, world: World
) -> None:
    released = await a_moment_ago(env)
    runs = []
    for side in (python, desk):
        desk.office.fresh()
        broken_shop(world, released, ROLL_BACK)
        number, handle = await side.open()
        await question(handle)
        desk.office.tickets.write(number, "demo", "Yes.")  # and nobody is told
        result = await ended(env, handle, waits=120)
        runs.append(await seen(side, number, handle, result))
    assert runs[1] == runs[0]
    assert runs[1].result == "fixed: roll back" and runs[1].state == "closed"
    assert "Look for an answer" in labels_of(runs[1]) and len(runs[1].signals) == 1, "only the opening was delivered"


async def test_nobody_answers_an_urgent_ticket(
    env: WorkflowEnvironment, desk: Desk, python: Desk, world: World
) -> None:
    released = await a_moment_ago(env)
    world.model_down.touch()
    runs = []
    for side in (python, desk):
        desk.office.fresh()
        broken_shop(world, released)
        number, handle = await side.open(shared.URGENT)
        asks = await question(handle)
        assert asks["question"] == "No advice from the model. What should be done?" and asks["timeout_seconds"] == 45.0
        result = await ended(env, handle, waits=45)
        assert not world.cluster.changes
        runs.append(await seen(side, number, handle, result))
    assert runs[1] == runs[0]
    theirs = runs[1]
    assert theirs.result == "handed over to a person" and theirs.state == "open"
    assert theirs.labels == [shared.URGENT, shared.WAITING, shared.NEEDS_PERSON]
    assert [text for text in theirs.said if "still waiting" in text] == ["@demo: I am still waiting for an answer."]
    assert theirs.said[-1] == "@demo: this one needs a person. I changed nothing more." and len(theirs.said) == 4
    assert "A model says" not in theirs.said[1] and theirs.said[1].endswith(
        "Answer with **roll back**, **restart**, **hand over**."
    )
    timers = [entry[1:] for entry in theirs.went if entry[0] == "timer"]
    assert timers[0] == ["deadline for: No advice from the model. What should be done?", 45.0]
    assert set(map(tuple, timers[1:])) == {("look into the ticket, in case a message was lost", 15.0)}


async def test_a_person_who_closes_the_ticket_ends_it(
    env: WorkflowEnvironment, desk: Desk, python: Desk, world: World
) -> None:
    released = await a_moment_ago(env)
    runs = []
    for side in (python, desk):
        desk.office.fresh()
        broken_shop(world, released, ROLL_BACK)
        number, handle = await side.open()
        await question(handle)
        issue = desk.office.tickets.issues[number]
        assert await door.deliver(env.client, issue, Message("d9", "closed", {"by": "demo"}))
        result = await ended(env, handle)
        assert not await side.write(number, "demo", "roll back"), "a ticket is worked on once"
        assert not world.cluster.changes
        runs.append(await seen(side, number, handle, result))
    assert runs[1] == runs[0]
    assert runs[1].result == "closed by a person" and len(runs[1].said) == 2


async def test_a_button_on_the_page_answers_as_well(
    env: WorkflowEnvironment, desk: Desk, python: Desk, world: World
) -> None:
    released = await a_moment_ago(env)
    runs = []
    for side in (python, desk):
        desk.office.fresh()
        broken_shop(world, released, ROLL_BACK)
        number, handle = await side.open()
        await question(handle)
        assert await handle.execute_update("decide", "hand over", result_type=str) == "recorded: hand over"
        result = await ended(env, handle)
        assert await handle.query("awaiting") is None
        runs.append(await seen(side, number, handle, result))
    assert runs[1] == runs[0]
    assert runs[1].result == "handed over to a person" and runs[1].labels == [shared.NEEDS_PERSON]


async def test_only_a_clear_answer_counts_in_both_languages(
    env: WorkflowEnvironment, desk: Desk, python: Desk, world: World
) -> None:
    released = await a_moment_ago(env)
    runs = []
    for side in (python, desk):
        desk.office.fresh()
        broken_shop(world, released, ROLL_BACK, ROLL_BACK)
        number, handle = await side.open()
        await question(handle)
        for count, unclear in enumerate(("Do not roll back", "yesterday it worked", ""), 3):
            assert await side.write(number, "demo", unclear)
            assert (await side.said(number, count))[-1].startswith("@demo: I need one of these")
        assert await side.write(number, "demo", "/restart")
        await side.said(number, 7)
        await question(handle)
        assert await side.write(number, "demo", "> Answer with roll back\nhand over, I take it")
        result = await ended(env, handle)
        runs.append(await seen(side, number, handle, result))
    assert runs[1] == runs[0]
    assert runs[1].result == "handed over to a person" and world.cluster.release == "1.5.0"
    assert [entry[3] for entry in runs[1].went if entry[:2] == ["step", "apply_fix"]] == [["restart", "1.5.0"]]


async def test_every_comment_is_written_once_whatever_the_ticket_system_answers(
    env: WorkflowEnvironment, desk: Desk, python: Desk, world: World
) -> None:
    released = await a_moment_ago(env)
    world.model_down.touch()
    runs = []
    for side in (python, desk):
        desk.office.fresh()
        broken_shop(world, released)
        desk.office.tickets.refusals += [(503, {}), (429, {"Retry-After": "1"}), (500, {})]
        desk.office.lose_reply.touch()
        number, handle = await side.open(shared.URGENT)
        result = await ended(env, handle, waits=90)  # the waits between the attempts, and then nobody answers
        assert not desk.office.lose_reply.exists(), "the answer was lost"
        runs.append(await seen(side, number, handle, result))
    assert runs[1] == runs[0]
    said = runs[1].said
    assert runs[1].result == "handed over to a person" and len(said) == len(set(said)) == 4
    comments = "/repos/demo/checkout/issues/(ticket 1)/comments"
    first = [["POST", comments], ["GET", comments], ["GET", comments], ["GET", comments], ["POST", comments]]
    assert runs[1].asked[:6] == [*first, ["GET", comments]], "refused, refused, refused, done and lost, found"


async def begun(handle: WorkflowHandle[Any, Any]) -> list[Any]:
    """Read what a run was started with, and the first message it was given.

    Args:
        handle: The run.

    Returns:
        The workflow's name, what it was given, the name of the first signal and what that one carried.
    """
    events = [event async for event in handle.fetch_history_events()]
    start = events[0].workflow_execution_started_event_attributes
    signal = next(event for event in events if event.HasField("workflow_execution_signaled_event_attributes"))
    first = signal.workflow_execution_signaled_event_attributes
    given, carried = (json.loads(part.payloads[0].data) for part in (start.input, first.input))
    return [start.workflow_type.name, given, first.signal_name, carried]


async def test_the_sweep_starts_what_nobody_was_told_about(
    env: WorkflowEnvironment, desk: Desk, python: Desk, world: World
) -> None:
    released = await a_moment_ago(env)
    for side in (python, desk):
        desk.office.fresh()
        broken_shop(world, released)
        forgotten = desk.office.open()["number"]
        known_one, handle = await side.open()
        await question(handle)
        assert await door.deliver(env.client, desk.office.tickets.issues[known_one], Message("d9", "closed", {}))
        assert await ended(env, handle) == "closed by a person"
        later = desk.office.open(shared.URGENT)["number"]
        started = []
        try:
            for found in ([forgotten, later], []):  # the one in the middle is known, although its work has ended
                swept = await env.client.execute_workflow(
                    shared.SWEEP,
                    id=f"sweep-{uuid.uuid4().hex[:8]}",
                    task_queue=side.queue(side.workflows),
                    memo=side.memo,
                    result_type=list[int],
                )
                assert swept == found, (side, swept)
                started += swept
            for number in started:
                found_one = env.client.get_workflow_handle(desk.office.workflow_id(number))
                described = await found_one.describe()
                assert described.task_queue == side.queue(side.steps), "it runs where the step that found it does"
                ticket = asdict(door.ticket_of(desk.office.tickets.issues[number]))
                opened = {"id": f"sweep-{number}", "kind": "opened", "data": {}}
                assert await begun(found_one) == [shared.WORKFLOW, ticket, "message", opened], side
        finally:
            for number in (forgotten, later):
                with contextlib.suppress(RPCError):  # the sweep did not start it
                    await env.client.get_workflow_handle(desk.office.workflow_id(number)).terminate()
