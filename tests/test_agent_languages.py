"""The agent's loop in Java, against the one in Python: the same post must go the same way.

Each test of a conversation runs three times: the workflow and the steps in Java; the workflow in Java with the steps
in Python; and the workflow in Python with the steps in Java. Each is compared with the run all in Python, which
``tests/test_agent.py`` tests on its own. Two runs compare when their histories hold the same steps in the same order
with the same labels, inputs, timeouts and retry rule, the same timers, updates and children, and the same results,
and the model was sent the same requests.

Only the models are pretend (``model_server.py``). The tools run in their real sandbox, and the values kept beside the
history (``blobs.py``) are one folder for both languages, as they are in the demonstration.

The plain logic that a workflow or a step calls is compared at the end, without Temporal: the Java program
``agent.Check`` and the Python functions get the same inputs.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import os
import re
import subprocess
import sys
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from temporalio import workflow
from temporalio.client import (
    Client,
    ScheduleActionStartWorkflow,
    ScheduleDescription,
    WithStartWorkflowOperation,
    WorkflowHistory,
)
from temporalio.common import RetryPolicy, WorkflowIDConflictPolicy
from temporalio.exceptions import ActivityError, ApplicationError
from temporalio.service import RPCError, RPCStatusCode
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

import tour.shared as orders
from agent import activities as agent_activities
from agent import blobs, models, rerun, sandbox, start, toolbox, tune
from agent import shared as agent_shared
from agent.actions import ANSWER, action_of, plain
from agent.analysis import CONFIDENCE, ENOUGH, FASTER, STREAMED, Try, at_least, choose, matches, summarise
from agent.compare import TRIES
from agent.history import CLOSED, MODEL, MOST_KEPT, PERSON, Activity, PostRecord, Said, read_post, turns
from agent.rerun import TurnRef
from agent.shared import (
    APPROVAL_SECONDS,
    DECLINED,
    MAX_TURNS,
    PREVIEW,
    STOPPED,
    STOPPED_TEXT,
    BlobRef,
    Conversation,
    ModelCall,
    ModelReply,
    ToolCall,
    ToolRequest,
    conversation_id,
    post_id,
    privileged_queue,
)
from agent.shop import PROCESSES, STOCK, STOCK_SECONDS, USAGE
from agent.stream import Answer
from agent.tune import CheckRequest
from agent.workflows import KEEP_ENTRIES, LABEL_LENGTH, MODEL_SECONDS, TOOL_SECONDS
from tour.shared import workflow_url

from .chats import API_KEY, Chat, Models, until
from .conftest import agent_worker_on, privileged_worker_on
from .languages import (
    ROOT,
    asked,
    java_classpath,
    java_missing,
    java_program,
    java_worker,
    own_server,
    said_to_the_end,
    said_until,
    steps_on,
)
from .model_server import refuse, say, shell, shop_call, use

needs_sandbox = pytest.mark.skipif(bool(sandbox.problem()), reason=sandbox.problem() or "a sandbox can be made")

OTHERS = ["java/java", "java/python", "python/java"]
"""The pairings that have Java in them: the workflow's language, and the steps'."""

PYTHON = "python/python"
"""The pairing every other one is compared with."""

EVERY = pytest.mark.parametrize("pairing", OTHERS)


# ------------------------------------------------------------------------------------------------ the two languages


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone (see ``own_server``), whose clock moves only where a test moves it.

    Left to skip by itself while a result is awaited, the server's clock can end years further on than a run needed,
    and a Java worker takes no more steps once the server's clock is 292 years ahead of its own. So only
    ``test_nobody_answering_is_a_no_in_every_pairing`` moves it, and it is the first test: the server moves its clock
    for nobody once a run was ended with a task that no worker had taken. Every other wait is a real one.
    """
    async with own_server() as environment:
        with environment.auto_time_skipping_disabled():
            yield environment


@dataclass(frozen=True)
class Place:
    """The files both languages share in this file: the agent's state, the order counter, and the two models.

    Attributes:
        folder: Where they are.
        models: The scripted models, and the settings that switch them on.
    """

    folder: Path
    models: Models

    @property
    def agent(self) -> Path:
        """The agent's state folder: the workspaces and the values kept beside the history."""
        return self.folder / "agent"

    @property
    def tour(self) -> Path:
        """The order system's folder, with the counter of order numbers."""
        return self.folder / "tour"

    def settings(self) -> dict[str, str]:
        """Say where a Java program finds the same files: the variables of its environment."""
        return {"AGENT_STATE": str(self.agent), "TOUR_STATE": str(self.tour), "ENV_FILE": str(self.models.settings)}


@pytest.fixture(scope="module")
def place(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Place]:
    """The shared files and the scripted models, for the length of this file."""
    folder = tmp_path_factory.mktemp("agent-languages")
    made = Place(folder, Models(folder))
    made.agent.mkdir()
    made.tour.mkdir()
    yield made
    made.models.close()


@asynccontextmanager
async def privileged_in_java(env: WorkflowEnvironment, queue: str, **settings: str) -> AsyncIterator[None]:
    """Run the privileged worker in Java on a task queue, as ``./bin/java agent.Worker --privileged`` runs it.

    Args:
        env: The test's Temporal Service.
        queue: The privileged task queue that goes with the agent worker's.
        settings: Variables of its environment.
    """
    async with java_program(env, "agent.Worker", "--privileged", "--queue", queue, **settings) as process:
        await said_until(process, "polling task queue")
        assert process.stdout is not None
        rest = asyncio.ensure_future(process.stdout.read())  # what it says later must not fill the pipe
        try:
            yield
        finally:
            rest.cancel()


@pytest.fixture(scope="module")
async def java(env: WorkflowEnvironment, place: Place) -> AsyncIterator[str]:
    """Run the agent worker in Java, and its privileged worker, for the tests of this file; yields its task queue."""
    if lacking := java_missing():
        pytest.skip(lacking)
    async with contextlib.AsyncExitStack() as both:
        queue = await both.enter_async_context(java_worker(env, "agent.Worker", "--slots", "8", **place.settings()))
        await both.enter_async_context(privileged_in_java(env, privileged_queue(queue), **place.settings()))
        yield queue


@pytest.fixture(autouse=True)
def one_state(state_dir: Path, request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Point the Python steps at the files the Java workers use, and give both models an empty script.

    Afterwards a check's choice of another default model is taken back, so the next test starts with the first model.
    """
    if "place" not in request.fixturenames:
        yield  # the comparisons of plain logic make folders of their own
        return
    shared: Place = request.getfixturevalue("place")
    monkeypatch.setattr(agent_shared, "STATE_DIR", shared.agent)
    monkeypatch.setattr(agent_shared, "WORKSPACES", shared.agent / "work")
    monkeypatch.setattr(agent_shared, "MODEL_DOWN", shared.agent / "model-down")
    monkeypatch.setattr(orders, "ORDER_COUNTER", shared.tour / "next-order")
    monkeypatch.setenv("ENV_FILE", str(shared.models.settings))
    shared.models.model.begin()
    shared.models.other.begin()
    yield
    (shared.agent / "default-model.json").unlink(missing_ok=True)


class PairedChat(Chat):
    """A conversation whose workflow runs in one language and whose steps may run in the other."""

    def __init__(self, env: WorkflowEnvironment, queue: str, steps: str | None) -> None:
        """Make a conversation that is not used yet.

        Args:
            env: The test's Temporal Service.
            queue: The task queue of the worker whose language runs the workflow.
            steps: The task queue of the worker whose language runs the steps, where it is another.
        """
        super().__init__(env, queue)
        self.steps_queue = steps

    async def post(self, text: str, model: str = "") -> None:
        """Post something, without waiting for the answer. The workflow is started by its name, as any client can.

        Args:
            text: What the person writes.
            model: The model that should answer. Empty for the default.
        """
        if self.posts:
            self.posts = await self.workflow.execute_update("post", args=[text, model])
            return
        conversation: WithStartWorkflowOperation[Any, Any] = WithStartWorkflowOperation(
            "ConversationWorkflow",
            Conversation(self.id),
            id=conversation_id(self.id),
            task_queue=self.queue,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
            memo={**start.title_memo(text), **(steps_on(self.steps_queue) or {})},
        )
        self.posts = await self.client.execute_update_with_start_workflow(
            "post", args=[text, model], start_workflow_operation=conversation
        )

    async def record(self) -> list[Any]:
        """List what the conversation's workflow and each post's workflow asked for so far: see ``told``.

        Returns:
            The conversation's, then each post's, oldest first.
        """
        said = told(await self.workflow.fetch_history(), self.id)
        for number in range(1, self.posts + 1):
            said += told(await self.client.get_workflow_handle(post_id(self.id, number)).fetch_history(), self.id)
        return said


class Stage:
    """The workers of both languages on one Temporal Service, and what a test starts on them."""

    def __init__(self, env: WorkflowEnvironment, queues: dict[str, str]) -> None:
        """Begin with nothing started.

        Args:
            env: The Temporal Service.
            queues: The agent's task queue of each language's worker.
        """
        self.env, self.queues = env, queues
        self.chats: list[PairedChat] = []
        self.runs: list[str] = []
        """Other workflows to end after the test: the orders that no worker takes, what a program started."""

    def places(self, pairing: str) -> tuple[str, str | None]:
        """Find the task queues of a pairing.

        Args:
            pairing: The workflow's language and the steps', such as ``java/python``.

        Returns:
            The workflow's task queue, and the steps' where it is another.
        """
        runs, steps = (self.queues[language] for language in pairing.split("/"))
        return runs, None if steps == runs else steps

    def chat(self, pairing: str) -> PairedChat:
        """Make a conversation.

        Args:
            pairing: The workflow's language and the steps'.

        Returns:
            The conversation, not used yet.
        """
        queue, steps = self.places(pairing)
        self.chats.append(PairedChat(self.env, queue, steps))
        return self.chats[-1]

    async def end(self) -> None:
        """End what is still open: the conversations, their posts and the other runs."""
        names = [conversation_id(chat.id) for chat in self.chats]
        names += [post_id(chat.id, number) for chat in self.chats for number in range(1, chat.posts + 1)]
        for name in [*names, *self.runs]:
            with contextlib.suppress(RPCError):  # it has ended by itself
                await self.env.client.get_workflow_handle(name).terminate()


@pytest.fixture
async def stage(env: WorkflowEnvironment, java: str) -> AsyncIterator[Stage]:
    """The workers of both languages on the test server, each with its privileged worker, for one test."""
    async with agent_worker_on(env.client) as python, privileged_worker_on(env.client, python.task_queue):
        made = Stage(env, {"java": java, "python": python.task_queue})
        yield made
        await made.end()


# ------------------------------------------------------------------------------------------------ what a run asked for


def told(history: WorkflowHistory, chat: str) -> list[Any]:
    """List what a run asked for and how it went, without what differs from one run to the next.

    Args:
        history: The run's history.
        chat: The conversation's id, which is in every post, every reference and every workspace.

    Returns:
        What ``asked`` lists and after it what ``also`` lists, with the conversation's id, the order numbers and the
        times blanked.
    """
    return [steady(entry, chat) for entry in [*asked(history), *also(history)]]


def also(history: WorkflowHistory) -> list[tuple[Any, ...]]:
    """List what ``asked`` leaves out of a run: its updates, the steps that failed, its timers' ends and its children.

    Args:
        history: A run's history.

    Returns:
        One entry for each of them, in the order they happened.
    """
    said: list[tuple[Any, ...]] = []
    for event in history.events:
        kind = (event.WhichOneof("attributes") or "").removesuffix("_event_attributes")
        if kind == "workflow_execution_update_accepted":
            request = event.workflow_execution_update_accepted_event_attributes.accepted_request.input
            said.append(("update", request.name, [json.loads(payload.data) for payload in request.args.payloads]))
        elif kind == "workflow_execution_update_completed":
            outcome = event.workflow_execution_update_completed_event_attributes.outcome
            values = [json.loads(payload.data) for payload in outcome.success.payloads]
            said.append(("updated", values, outcome.failure.message))
        elif kind == "activity_task_failed":
            failure = event.activity_task_failed_event_attributes.failure
            details = failure.application_failure_info
            said.append(("step failed", failure.message, details.type, details.non_retryable))
        elif kind in ("timer_fired", "timer_canceled", "workflow_execution_cancel_requested"):
            said.append((kind,))
        elif kind == "start_child_workflow_execution_initiated":
            child = event.start_child_workflow_execution_initiated_event_attributes
            given = [json.loads(payload.data) for payload in child.input.payloads]
            said.append(("child", child.workflow_type.name, child.workflow_id, given))
        elif kind == "child_workflow_execution_completed":
            result = event.child_workflow_execution_completed_event_attributes.result
            said.append(("child ended", [json.loads(payload.data) for payload in result.payloads]))
        elif kind == "child_workflow_execution_canceled":
            said.append(("child cancelled",))
        elif kind == "workflow_execution_continued_as_new":
            afresh = event.workflow_execution_continued_as_new_event_attributes
            given = [json.loads(payload.data) for payload in afresh.input.payloads]
            said.append(("afresh", afresh.workflow_type.name, given))
    return said


TIMES = {"began", "first", "seconds"}
"""What a run measures: when a step began and how long it took. No two runs measure the same."""


def steady(value: Any, chat: str) -> Any:
    """Take out what differs from one run to the next: the conversation's id, an order's number, and the times.

    Args:
        value: Part of what a run asked for.
        chat: The conversation's id.

    Returns:
        The same, with those blanked.
    """
    if isinstance(value, str):
        return re.sub(r"\border-\d+", "order-N", value.replace(chat, "<chat>") if chat else value)
    if isinstance(value, list | tuple):
        return [steady(entry, chat) for entry in value]
    if isinstance(value, dict):
        return {
            name: 0 if name in TIMES and isinstance(entry, int | float) else steady(entry, chat)
            for name, entry in value.items()
        }
    return value


def alike(records: list[Any]) -> None:
    """Assert that a pairing's run went as the run all in Python did, and name the first entry that differs.

    Args:
        records: The record of the run in Python, and the record of the run in the pairing.

    Raises:
        AssertionError: They differ.
    """
    ours, theirs = (json.loads(json.dumps(record)) for record in records)
    if ours == theirs:
        return
    flat = [
        list(record[0]) + list(record[1:]) if record and isinstance(record[0], list) else record
        for record in (ours, theirs)
    ]
    for place, (one, other) in enumerate(zip(*flat, strict=False)):
        assert one == other, f"entry {place} differs:\nPython:  {one}\npairing: {other}"
    assert ours == theirs, f"one has {len(flat[0])} entries and the other {len(flat[1])}"


def nameless(value: Any) -> Any:
    """Leave out the names of the values kept beside the history: a value that holds an order's number has its own.

    Args:
        value: What ``told`` lists, or part of it.

    Returns:
        The same, with every value's name written as ``<cid>``.
    """
    if isinstance(value, list):
        return [nameless(entry) for entry in value]
    if isinstance(value, dict):
        return {name: "<cid>" if name == "cid" else nameless(entry) for name, entry in value.items()}
    return value


def calm(said: list[Any]) -> list[Any]:
    """Leave out how a cancelled step ended: it says so when it hears of it, sooner or later, or not at all.

    Args:
        said: What ``told`` lists.

    Returns:
        The same without those entries.
    """
    return [entry for entry in said if entry[0] != "step cancelled"]


def step_queues(history: WorkflowHistory) -> dict[str, set[str]]:
    """List the task queues that a run asked for each of its steps on.

    Args:
        history: The run's history.

    Returns:
        The queues' names, by the step's name.
    """
    queues: dict[str, set[str]] = {}
    for event in history.events:
        if event.HasField("activity_task_scheduled_event_attributes"):
            scheduled = event.activity_task_scheduled_event_attributes
            queues.setdefault(scheduled.activity_type.name, set()).add(scheduled.task_queue.name)
    return queues


@workflow.defn(name="AsksForAStep", sandboxed=False)
class AsksForAStep:
    """Asks for one step by its name on a task queue, once, and says how it went: any language may answer it."""

    @workflow.run
    async def run(self, name: str, queue: str, given: list[Any]) -> list[Any]:
        """Ask for the step.

        Args:
            name: The step's name.
            queue: The task queue it is asked for on.
            given: Its arguments.

        Returns:
            ``["done", result]``, or ``["failed", type, non_retryable, message]``.
        """
        try:
            done = await workflow.execute_activity(
                name,
                args=given,
                task_queue=queue,
                start_to_close_timeout=timedelta(seconds=60),
                retry_policy=RetryPolicy(maximum_attempts=1),
            )
        except ActivityError as error:
            cause = error.cause
            if isinstance(cause, ApplicationError):
                return ["failed", cause.type, cause.non_retryable, cause.message]
            return ["failed", type(cause).__name__, False, str(cause)]
        return ["done", done]


@asynccontextmanager
async def asker(client: Client) -> AsyncIterator[Callable[[str, str, list[Any]], Awaitable[list[Any]]]]:
    """Run ``AsksForAStep`` on a worker of its own; yields what asks for one step.

    Args:
        client: The connection to the test's Temporal Service.
    """
    queue = f"asks-{uuid.uuid4().hex[:8]}"

    async def ask(name: str, on: str, given: list[Any]) -> list[Any]:
        """Ask for one step on a task queue, and say how it went."""
        said: list[Any] = await client.execute_workflow(
            AsksForAStep.run, args=[name, on, given], id=f"asks-{uuid.uuid4().hex[:8]}", task_queue=queue
        )
        return said

    async with Worker(client, task_queue=queue, workflows=[AsksForAStep]):
        yield ask


# ------------------------------------------------------------------------------------------------ the clock moves


@EVERY
async def test_nobody_answering_is_a_no_in_every_pairing(pairing: str, place: Place, stage: Stage) -> None:
    """The first test of the file, because it moves the test server's clock: see ``env``."""
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(where)
        place.models.model.begin(shop_call("order laptop 2400"), say("Then not."))
        await chat.post("Order a laptop")
        await until(lambda chat=chat: chat.post_workflow.query("awaiting"))  # type: ignore[misc]
        await stage.env.sleep(APPROVAL_SECONDS)  # nobody answers for ten minutes, which the test server skips
        assert (await chat.answered())["text"] == "Then not."
        assert place.models.model.sent(1, "tool") == [DECLINED]
        records.append(await chat.record())
    alike(records)
    assert ["timer_fired"] in records[1]


# ------------------------------------------------------------------------------------------------ the loop


@EVERY
async def test_an_answer_without_tools_is_one_model_call_in_every_pairing(
    pairing: str, place: Place, stage: Stage
) -> None:
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(where)
        place.models.model.begin(say("Hello."))
        assert await chat.ask("  Hi  ") == "Hello."
        (step,) = await chat.steps()
        assert (step["label"], step["activity"], step["kind"], step["response"], step["tools"]) == (
            "Agentic turn 1",
            "call_model",
            "model",
            "Hello.",
            [],
        )
        reply = await chat.post_workflow.result()
        assert (reply.turns, reply.tokens_in, reply.tokens_out) == (1, 100, 7)
        assert await chat.post_workflow.query("stage") == "answered"
        assert await chat.workflow.query("stage") == "waiting for a post"
        state = await chat.workflow.query("state")
        assert (state["posts"], state["busy"]) == (1, False)
        assert [(entry["kind"], entry["text"], entry["post"]) for entry in state["log"]] == [
            ("user", "Hi", 1),
            ("assistant", "Hello.", 1),
        ]
        (request,) = place.models.model.requests
        assert [message["role"] for message in request["messages"]] == ["system", "user"]
        assert place.models.model.keys == [f"Bearer {API_KEY}"]
        records.append([await chat.record(), place.models.model.requests])
    alike(records)
    assert [entry[:3] for entry in records[1][0] if entry[0] == "step"] == [["step", "call_model", "Agentic turn 1"]]


@needs_sandbox
@EVERY
async def test_a_tool_call_and_its_result_go_back_to_the_model_in_every_pairing(
    pairing: str, place: Place, stage: Stage
) -> None:
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(where)
        place.models.model.begin(
            use(("write_file", {"path": "/work/made.txt", "content": "6 times 7\n"})),
            shell("echo is $((6 * 7)) >> made.txt; cat made.txt"),
            use(("read_file", {"path": "made.txt"}), ("list_files", {})),
            say("It is 42."),
        )
        assert await chat.ask("What is 6 times 7?") == "It is 42."
        wrote, made, read, listed = place.models.model.sent(3, "tool")  # every tool's result so far
        assert (wrote, made, read) == ("wrote 10 bytes to made.txt\n", "6 times 7\nis 42\n", "6 times 7\nis 42\n")
        assert listed == "        16  made.txt\n"
        assert (place.agent / "work" / chat.id / "made.txt").read_text() == "6 times 7\nis 42\n"
        steps = await chat.steps()
        assert [step["activity"] for step in steps] == [
            "call_model",
            "run_tool",
            "call_model",
            "run_tool",
            "call_model",
            "run_tool",
            "run_tool",
            "call_model",
        ]
        assert [step["label"] for step in steps[1::2]][:2] == [
            "Tool: write: /work/made.txt",
            "Tool: shell: echo is $((6 * 7)) >> made.txt; cat made.txt",
        ]
        reply = await chat.post_workflow.result()
        assert (reply.turns, reply.tokens_in, reply.tokens_out) == (4, 400, 28)
        records.append([await chat.record(), place.models.model.requests])
    alike(records)


@needs_sandbox
@EVERY
async def test_a_value_kept_beside_the_history_reads_the_same_in_the_other_language(
    pairing: str, place: Place, stage: Stage
) -> None:
    """A long tool output is kept in ``blobs.py``; a step of either language reads back what the other kept."""
    records = []
    async with asker(stage.env.client) as ask:
        for where in (PYTHON, pairing):
            chat = stage.chat(where)
            place.models.model.begin(shell("head -c 5000 /dev/zero | tr '\\0' x"), say("That is long."))
            assert await chat.ask("Print five thousand x") == "That is long."
            assert place.models.model.sent(1, "tool") == ["x" * 5000]
            tool = (await chat.steps())[1]
            assert len(tool["output"]) == PREVIEW and tool["full"]["scope"] == chat.id
            post = await read_post(chat.client, post_id(chat.id, 1), 1)
            assert [turn.request for turn in turns(post)] == place.models.model.requests  # Python reads them back
            given = [post_id(chat.id, 1), 1]
            java, python = [
                await ask("recorded_turns", stage.queues[language], given) for language in ("java", "python")
            ]
            assert java == python and len(java[1]) == 2  # and Java reads them back the same
            records.append([await chat.record(), place.models.model.requests])
    alike(records)


# ------------------------------------------------------------------------------------------------ people decide


@EVERY
async def test_an_approved_order_runs_on_the_privileged_queue_in_every_pairing(
    pairing: str, place: Place, stage: Stage
) -> None:
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(where)
        place.models.model.begin(shop_call("order dock 10"), say("Ordered."))
        await chat.post("Order a dock")
        assert await chat.decide("approve") == "The agent wants to run: shop order dock 10"
        assert (await chat.answered())["text"] == "Ordered."
        placed = json.loads(place.models.model.sent(1, "tool")[0])
        stage.runs.append(placed["id"])
        assert (placed["item"], placed["amount"], placed["note"]) == ("dock", 10.0, "on its way")
        assert [step["activity"] for step in await chat.steps()] == ["call_model", "shop_order", "call_model"]
        steps = stage.queues[where.split("/")[1]]
        queues = step_queues(await chat.post_workflow.fetch_history())
        assert queues["shop_order"] == {privileged_queue(steps)} and queues["call_model"] == {steps}
        order = await stage.env.client.get_workflow_handle(placed["id"]).describe()
        assert order.task_queue == orders.TASK_QUEUE + ("-java" if where.endswith("java") else "")
        # The order's number is in the context after the order, so its name differs: the context itself may not.
        context = blobs.get_json((await chat.post_workflow.result()).context)
        said = [nameless(await chat.record()), steady(context, chat.id), steady(place.models.model.requests, chat.id)]
        records.append(said)
    alike(records)
    assert ["update", "decide", ["approve"]] in records[1][0]


@EVERY
async def test_a_declined_order_is_not_placed_in_every_pairing(pairing: str, place: Place, stage: Stage) -> None:
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(where)
        before = (place.tour / "next-order").read_text() if (place.tour / "next-order").exists() else ""
        place.models.model.begin(shop_call("order laptop 2400"), say("Then not."))
        await chat.post("Order a laptop")
        await chat.decide("decline")
        assert (await chat.answered())["text"] == "Then not."
        assert place.models.model.sent(1, "tool") == [DECLINED]
        assert [step["activity"] for step in await chat.steps()] == ["call_model", "call_model"]
        assert ((place.tour / "next-order").read_text() if before else "") == before  # no order number was taken
        records.append([await chat.record(), place.models.model.requests])
    alike(records)
    assert ["update", "decide", ["decline"]] in records[1][0]


@pytest.mark.parametrize("language", ["java", "python"])
async def test_the_privileged_tools_are_refused_on_the_agents_own_queue_in_either_language(
    language: str, stage: Stage
) -> None:
    queue = stage.queues[language]
    ours = privileged_queue(agent_shared.TASK_QUEUE + ("-java" if language == "java" else ""))
    async with asker(stage.env.client) as ask:
        for command in ("order laptop 2400", "decide order-1001 approve"):
            call = ToolCall("shop", json.dumps({"command": command}), "call-0")
            assert await ask("run_tool", queue, [ToolRequest("a1", call)]) == [
                "failed",
                "PrivilegedTool",
                True,
                f"shop {command} changes something: it runs only on the task queue {ours}, after a person agreed",
            ]
        call = ToolCall("shop", json.dumps({"command": "decide order-1001 approve"}), "call-0")
        assert await ask("shop_order", privileged_queue(queue), [ToolRequest("a1", call)]) == [
            "failed",
            "WrongTool",
            True,
            "shop_order runs only shop order",
        ]
        call = ToolCall("shop", json.dumps({"command": "order dock 10"}), "call-0")
        failed, _, _, message = await ask("shop_order", queue, [ToolRequest("a1", call)])
        assert failed == "failed" and "shop_order" in message and "not registered" in message, message


# ------------------------------------------------------------------------------------------------ things break


@EVERY
async def test_a_post_can_be_stopped_in_every_pairing(pairing: str, place: Place, stage: Stage) -> None:
    """The model is down, so Temporal waits to try again; the stop cancels the post's workflow and its step."""
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(where)
        place.models.model.begin(*[refuse(429)] * 50)
        await chat.post("Are you there?")
        await until(lambda: asyncio.sleep(0, len(place.models.model.requests) >= 2))
        await chat.stop()
        assert (await chat.answered())["kind"] == STOPPED
        stopped = await read_post(chat.client, post_id(chat.id, 1), 1)
        assert stopped.status == "canceled" and [activity.ended for activity in stopped.activities] == [stopped.ended]
        place.models.model.begin(say("Here I am."))
        assert await chat.ask("And now?") == "Here I am."
        assert [message["content"] for message in place.models.model.requests[0]["messages"][1:]] == ["And now?"]
        state = await chat.workflow.query("state")
        assert [entry["text"] for entry in state["log"]][1] == STOPPED_TEXT
        records.append(calm(await chat.record()))
    alike(records)
    assert ["update", "stop", []] in records[1] and ["cancelled"] in records[1]


@EVERY
async def test_a_post_that_goes_round_in_circles_is_stopped_in_every_pairing(
    pairing: str, place: Place, stage: Stage
) -> None:
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(where)
        place.models.model.begin(*[shop_call("launch rocket")] * (MAX_TURNS + 5))
        await chat.post("Keep going")
        entry = await chat.answered(60)
        assert (
            entry["kind"] == "error"
            and entry["text"] == f"TooManyTurns: stopped after {MAX_TURNS} turns without an answer"
        )
        assert len(place.models.model.requests) == MAX_TURNS
        assert place.models.model.sent(1, "tool") == [f"usage: shop {USAGE}"]
        records.append(await chat.record())
    alike(records)
    assert records[1][-1] == ["failed", f"stopped after {MAX_TURNS} turns without an answer", "TooManyTurns"]


@EVERY
async def test_a_request_the_model_refuses_is_an_error_not_a_loop_in_every_pairing(
    pairing: str, place: Place, stage: Stage
) -> None:
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(where)
        place.models.model.begin(refuse(400))
        await chat.post("Something impossible")
        entry = await chat.answered()
        assert entry["kind"] == "error" and entry["text"] == "ModelRefused: the model refused the request: HTTP 400 no"
        assert len(place.models.model.requests) == 1
        records.append(await chat.record())
    alike(records)


# ------------------------------------------------------------------------------------------------ the programs


async def in_python(
    program: Any,
    client: Client,
    queue: str,
    line: list[str],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> list[str]:
    """Run one of Python's programs of a terminal in this process, on a task queue of the test.

    Args:
        program: The module with the program's ``main``: ``agent.start`` or ``agent.tune``.
        client: The connection the program gets when it connects.
        queue: The task queue it starts workflows on, in place of the one every Python worker of the demo polls.
        line: Its command line.
        monkeypatch: Takes the changes back after the test.
        capsys: Reads what is printed in this process.

    Returns:
        The lines printed while it ran: its own, and those of the steps of this process's worker.
    """

    async def connected() -> Client:
        """Give the program the test's connection."""
        return client

    monkeypatch.setattr(program, "connect", connected)
    monkeypatch.setattr(program, "TASK_QUEUE", queue)
    monkeypatch.setattr(sys, "argv", [program.__name__, *line])
    capsys.readouterr()
    await program.main()
    return capsys.readouterr().out.splitlines()


NO_WORKER_HEARTBEATS = "WARN HeartbeatManager - Server does not support worker heartbeats"
"""How the Java SDK's ``io.temporal.internal.worker.HeartbeatManager`` begins the line it logs on the test server."""

EVICTED = "WARN DeterministicRunnerImpl - Promise completed with exception and was never accessed."
"""How the Java SDK begins what it logs, with a stack trace, when a stopping worker drops a workflow that waits."""


def ours_only(lines: list[str]) -> list[str]:
    """Leave out what the Java SDK itself logs on a worker's console: the demo's code says the rest.

    Args:
        lines: What the worker printed.

    Returns:
        The same without those lines.
    """
    kept: list[str] = []
    trace = False
    for line in lines:
        if line.startswith(EVICTED):
            trace = True
            continue
        if trace and (line.startswith("\t") or line.startswith("io.temporal.failure.")):
            continue
        trace = False
        if not line.startswith(NO_WORKER_HEARTBEATS):
            kept.append(line)
    return kept


def timeless(lines: list[str], chat: str) -> list[str]:
    """Write a step's lines without what differs from one run to the next: the conversation, and how long it took.

    Args:
        lines: The lines.
        chat: The conversation's id.

    Returns:
        The same lines.
    """
    return [re.sub(r"\d+\.\d s$", "<seconds> s", line.replace(chat, "<chat>")) for line in lines]


async def started_with(client: Client, workflow_id: str, chat: str) -> list[Any]:
    """Say what a run was started with.

    Args:
        client: The connection to the test's Temporal Service.
        workflow_id: The run's workflow id.
        chat: The conversation's id, which is left out of the answer.

    Returns:
        The workflow's name, what it was given and its memo.
    """
    history = await client.get_workflow_handle(workflow_id).fetch_history()
    first = history.events[0].workflow_execution_started_event_attributes
    given = [json.loads(payload.data) for payload in first.input.payloads]
    memo = {name: json.loads(value.data) for name, value in first.memo.fields.items()}
    return [first.workflow_type.name, steady(given, chat), memo]


async def test_the_workers_and_the_start_program_say_what_pythons_say(
    place: Place, stage: Stage, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The programs as a person starts them: on the task queues of their language, which none of them is told."""
    env, there = stage.env, place.settings()
    address, namespace = env.client.service_client.config.target_host, env.client.namespace
    text = "  Say   hello,\nplease "
    chats = {language: uuid.uuid4().hex[:10] for language in ("java", "python")}
    for chat in chats.values():  # what the programs start is ended with the test
        stage.runs += [conversation_id(chat), post_id(chat, 1), post_id(chat, 2)]
    async with (
        java_program(env, "agent.Worker", **there) as worker,
        java_program(env, "agent.Worker", "--privileged", **there) as privileged,
    ):
        assert await said_until(worker, "polling task queue") == (
            f"worker a1 polling task queue '{agent_shared.TASK_QUEUE}-java' on {address} "
            f"(namespace {namespace}), 5 activities at a time. Ctrl-C kills it; SIGTERM drains it."
        )
        assert await said_until(privileged, "polling task queue") == (
            f"worker a1 polling task queue '{agent_shared.PRIVILEGED_QUEUE}-java' on {address} "
            f"(namespace {namespace}), 5 activities at a time. Ctrl-C kills it; SIGTERM drains it."
        )
        place.models.model.begin(shell("echo hello"), say("Said."), say("Again."))
        async with java_program(env, "agent.Start", text, "--chat", chats["java"], **there) as program:
            printed = await said_to_the_end(program)
        async with java_program(env, "agent.Start", "And again", "--chat", chats["java"], **there) as program:
            printed += await said_to_the_end(program)
        worker.terminate()
        privileged.terminate()
        worked = ours_only(await said_to_the_end(worker))
        await said_to_the_end(privileged)
    names = [conversation_id(chats["java"]), post_id(chats["java"], 1), conversation_id(chats["java"])]
    assert printed == [
        f"conversation {chats['java']}: {workflow_url(namespace, names[0])}",
        f"post 1: {workflow_url(namespace, names[1])}",
        "Said.",
        f"conversation {chats['java']}: {workflow_url(namespace, names[2])}",
        f"post 2: {workflow_url(namespace, post_id(chats['java'], 2))}",
        "Again.",
    ]
    ending = ["worker a1: SIGTERM, finishing running steps (up to 30 s)", "worker a1 stopped cleanly"]
    assert worked[-2:] == ending, "\n".join(worked)

    place.models.model.begin(shell("echo hello"), say("Said."), say("Again."))
    queue = stage.queues["python"]
    lines = await in_python(start, env.client, queue, [text, "--chat", chats["python"]], monkeypatch, capsys)
    lines += await in_python(start, env.client, queue, ["And again", "--chat", chats["python"]], monkeypatch, capsys)
    ours = [said.replace(chats["python"], chats["java"]) for said in lines]
    assert [said for said in ours if said in printed] == printed
    steps = [said for said in ours if said not in printed]
    assert timeless(steps, chats["java"]) == timeless(worked[:-2], chats["java"]) and len(steps) == 7
    for workflow_id in (conversation_id, lambda chat: post_id(chat, 1), lambda chat: post_id(chat, 2)):
        started = await started_with(env.client, workflow_id(chats["java"]), chats["java"])
        assert started == await started_with(env.client, workflow_id(chats["python"]), chats["python"])
    assert (await started_with(env.client, conversation_id(chats["java"]), chats["java"]))[2] == {
        start.TITLE: "Say hello, please"
    }


TEMPORAL = ROOT / "bin" / "temporal"
"""The development server, for what the test server does not have: schedules."""


@pytest.fixture(scope="module")
async def local() -> AsyncIterator[WorkflowEnvironment]:
    """A development server for this file, which has schedules."""
    if lacking := java_missing():
        pytest.skip(lacking)
    if not TEMPORAL.exists():
        pytest.skip("bin/temporal is not there: ./bin/setup")
    async with await WorkflowEnvironment.start_local(
        dev_server_existing_path=str(TEMPORAL), dev_server_log_level="error"
    ) as environment:
        yield environment


@pytest.fixture
async def local_stage(local: WorkflowEnvironment, place: Place) -> AsyncIterator[Stage]:
    """The workers of both languages on the development server, for one test."""
    async with (
        java_worker(local, "agent.Worker", "--slots", "8", **place.settings()) as java,
        agent_worker_on(local.client) as python,
    ):
        made = Stage(local, {"java": java, "python": python.task_queue})
        yield made
        await made.end()


def scheduled(description: ScheduleDescription) -> tuple[Any, ...]:
    """Say what a schedule does and when, without the names that each language has of its own.

    Args:
        description: What the Temporal Service says about the schedule.

    Returns:
        The workflow it starts and with what, its limits, its times, its policy and whether it is paused. A range of
        the times is written with its end and its step: Python sends both, and Java leaves out what the start says.
        A run's time limit that is not set is none: Python sends nothing, and Java's SDK sends zero seconds, which
        the Temporal Service reads as no limit.
    """
    action, spec = description.schedule.action, description.schedule.spec
    assert isinstance(action, ScheduleActionStartWorkflow)
    given = [json.loads(payload.data) for payload in action.args]
    timeouts = (action.execution_timeout, action.run_timeout, action.task_timeout)
    limits = (*(timeout or None for timeout in timeouts), action.retry_policy, action.memo)
    times = [
        [
            [(one.start, max(one.end, one.start), one.step or 1) for one in part]
            for part in (day.second, day.minute, day.hour, day.day_of_month, day.month, day.year, day.day_of_week)
        ]
        for day in spec.calendars
    ]
    rest = (spec.intervals, spec.cron_expressions, spec.skip, spec.start_at, spec.end_at, spec.jitter)
    paused = description.schedule.state.paused
    return action.workflow, given, limits, times, rest, spec.time_zone_name, description.schedule.policy, paused


async def test_the_schedule_program_switches_on_the_check_that_pythons_switches_on(
    place: Place, local_stage: Stage, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """On the development server, which has schedules. Each language has a schedule of its own: both can be on."""
    local, there = local_stage.env, place.settings()
    queue = local_stage.queues["python"]
    ours, theirs = (local.client.get_schedule_handle(name) for name in (f"{tune.SCHEDULE_ID}-java", tune.SCHEDULE_ID))

    async def java_says(*line: str) -> list[str]:
        """Run the Java program and return what it printed."""
        async with java_program(local, "agent.Tune", *line, **there) as program:
            return await said_to_the_end(program)

    try:
        assert await java_says("on") == [f"{ours.id}: on"]
        assert await in_python(tune, local.client, queue, ["on"], monkeypatch, capsys) == [f"{theirs.id}: on"]
        mine, other = await ours.describe(), await theirs.describe()
        for described, unset in ((mine, timedelta(0)), (other, None)):  # see ``scheduled``
            action = described.schedule.action
            assert isinstance(action, ScheduleActionStartWorkflow)
            assert [action.execution_timeout, action.run_timeout, action.task_timeout] == [unset] * 3
        assert scheduled(mine) == scheduled(other) and scheduled(mine)[:2] == (
            "CheckModelsWorkflow",
            [dataclasses.asdict(CheckRequest())],
        )
        action = mine.schedule.action
        assert isinstance(action, ScheduleActionStartWorkflow)
        assert (action.id, action.task_queue) == (f"{tune.CHECK_ID}-java", f"{agent_shared.TASK_QUEUE}-java")
        await ours.pause()
        assert await java_says("on") == [f"{ours.id}: on"]  # switched on again, it goes on
        assert not (await ours.describe()).schedule.state.paused
        for _ in range(2):  # and what is off can be switched off
            assert await java_says("off") == [f"{ours.id}: off"]
            with pytest.raises(RPCError) as gone:
                await ours.describe()
            assert gone.value.status == RPCStatusCode.NOT_FOUND
    finally:
        await tune.switch(local.client, False)
        with contextlib.suppress(RPCError):  # it is there only when the test failed before the program took it away
            await ours.delete()

    models.choose("other", "A test chose it.", 1.0)  # nobody has asked it anything, so the check ends at once
    printed = await java_says("now", "--queue", local_stage.queues["java"])
    assert printed == await in_python(tune, local.client, queue, ["now"], monkeypatch, capsys)
    assert printed == ["default: other", "The default model has no recorded turn to compare the others on."]
    checks = [local.client.get_workflow_handle(f"{tune.CHECK_ID}{language}-now") for language in ("-java", "")]
    assert told(await checks[0].fetch_history(), "") == told(await checks[1].fetch_history(), "")


# ------------------------------------------------------------------------------------------------ the same plain logic


def check(what: str, cases: list[Any], **settings: str) -> list[Any]:
    """Run the Java program ``agent.Check`` on some cases.

    Args:
        what: Which of its checks.
        cases: The cases, each of which goes in as one line of JSON.
        settings: Variables of the program's environment.

    Returns:
        What it says about each case.
    """
    if lacking := java_missing():
        pytest.skip(lacking)
    said = subprocess.run(
        ["java", "-Xmx384m", "-cp", java_classpath(), "agent.Check", what],
        input="".join(json.dumps(case) + "\n" for case in cases),
        env={**os.environ, **settings},
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert said.returncode == 0, said.stderr
    answers = [json.loads(line) for line in said.stdout.split("\n") if line]  # not at a rare character
    assert len(answers) == len(cases), said.stderr
    return answers


def plainly(value: Any) -> Any:
    """Write a value as JSON and read it again, so that it is made of what the Java program's answer is made of.

    Args:
        value: A dataclass, or anything made of lists, mappings, texts and numbers.

    Returns:
        The same, as JSON has it.
    """
    plain_value = (
        dataclasses.asdict(value) if dataclasses.is_dataclass(value) and not isinstance(value, type) else value
    )
    return json.loads(json.dumps(plain_value))


RARE = "naïve 日本語 \U0001f600 line break\x7f\x01"
"""Text outside ASCII, with a character Java keeps in two halves, one only Python calls a line's end, and controls."""


def test_java_names_a_tool_call_as_python_does() -> None:
    given: list[Any] = [
        {"command": "stock laptop"},
        {"command": "order dock 10", "description": "Order"},
        {"path": "primes.py", "content": "print(2)"},
        {"path": "/work/a b.txt"},
        {"command": "", "path": "", "query": RARE, "limit": 2.5, "deep": {"yes": True, "no": None}},
        {"command": ["shop", "recent"]},
        {"command": 7},
        '{"command": "recent"}',
        '{"command": "recent"} and more',
        "not JSON at all",
        '[1, 2.0, "three", null, true]',
        "17",
        "1e3",
        "null",
        '"only text"',
        {},
        [],
        ["a", RARE],
    ]
    tools = ["shell", "read_file", "write_file", "list_files", "shop", "bash", RARE]
    cases: list[dict[str, Any]] = [{"name": name, "arguments": arguments} for name in tools for arguments in given]
    expected = []
    for case in cases:
        name, shown = plain(case["name"], case["arguments"])
        expected.append({"plain": [name, shown], "action": action_of(name, shown)})
    assert check("actions", cases) == expected
    assert len({answer["action"] for answer in expected}) > 6


def test_java_reads_a_tool_call_as_python_does() -> None:
    commands: list[Any] = [
        "order laptop 2400",
        "  decide   order-1001 approve ",
        "stock dock",
        "orders",
        "",
        None,
        7,
        ["order", "x"],
        f"order {RARE} 5",
        "order laptop 5",
    ]
    calls = [
        ToolCall(name, json.dumps({"command": command}), "call-1") for name in ("shop", "shell") for command in commands
    ]
    calls += [
        ToolCall("shop", "not JSON", "c"),
        ToolCall("shop", '["order", "x"]', "c"),
        ToolCall("read_file", "{}", ""),
    ]
    calls.append(ToolCall("write_file", json.dumps({"path": "x" * 100, "content": RARE}), "c"))
    queues = ["agent", "agent-java", "agent-test-1", "agent.worker-test-2", "orders", ""]
    cases = [{"call": dataclasses.asdict(call), "queues": queues} for call in calls]
    expected: list[dict[str, Any]] = []
    for call in calls:
        name, shown = plain(call.name, call.arguments)
        expected.append(
            {
                "arguments": toolbox.arguments(call),
                "words": toolbox.shop_words(call),
                "privileged": toolbox.privileged(call),
                "question": toolbox.question(call),
                "label": f"{name}: {shown}"[:LABEL_LENGTH],
                "offered": toolbox.TOOLS,
                "queues": [privileged_queue(queue) for queue in queues],
            }
        )
    assert check("tools", cases) == plainly(expected)
    assert [answer["privileged"] for answer in expected[:4]] == [True, True, False, False]
    assert expected[0]["queues"][:4] == [
        "agent-privileged",
        "agent-privileged-java",
        "agent-privileged-test-1",
        "agent-privileged.worker-test-2",
    ]


def test_java_keeps_values_beside_the_history_as_python_does(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The same value has the same name in both languages, and each reads what the other kept."""
    monkeypatch.setattr(agent_shared, "STATE_DIR", tmp_path)
    values: list[Any] = [
        {"model": "m", "messages": [{"role": "user", "content": RARE}], "stream": True, "n": [1, 2.5, None, False]},
        [],
        'only text \\ " / \t\n',
        {"b": 1, "a": {"z": [], "y": {}}},
    ]
    texts = ["short", "x" * PREVIEW, "x" * (PREVIEW + 1), "\U0001f600" * (PREVIEW + 3), RARE * 700]
    cases = []
    for place, (value, text) in enumerate(zip(values * 2, texts * 2, strict=False)):
        scope = f"chat_{place}-x"
        theirs = blobs.put(f"{text} from Python".encode(), scope)
        cases.append({"value": value, "text": text, "scope": scope, "theirs": dataclasses.asdict(theirs)})
    gone = BlobRef("0" * 64, 0, "chat-gone")
    changed = blobs.put(b"before", "chat-changed")
    blobs._path(changed).write_bytes(b"after")
    bad = {"cid": "../../etc", "key_epoch": 0, "scope": "chat-bad"}
    for broken in (dataclasses.asdict(gone), dataclasses.asdict(changed), bad):
        cases.append({"value": 1, "text": "", "scope": "chat-ok", "theirs": broken})
    said = check("blobs", cases, AGENT_STATE=str(tmp_path))
    for case, answer in zip(cases, said, strict=True):
        ours = blobs.put_json(case["value"], case["scope"])
        assert answer["json"] == dataclasses.asdict(ours), case  # the same bytes: the same name
        assert answer["read"] == case["value"] == blobs.get_json(BlobRef(**answer["json"]))
        preview, full = blobs.keep(case["text"], case["scope"])
        assert answer["kept"] == [preview, dataclasses.asdict(full) if full else None]
        assert answer["whole"] == case["text"] == blobs.whole(preview, BlobRef(**answer["kept"][1]) if full else None)
        try:
            expected = blobs.get(BlobRef(**case["theirs"])).decode()
        except blobs.BlobError as error:
            expected = f"BlobError: {error}"
        except ValueError as error:
            expected = f"ValueError: {error}"
        assert answer["theirs"] == expected
    assert [answer["theirs"].split(":")[0] for answer in said[-3:]] == ["BlobError", "BlobError", "ValueError"]


def test_java_lists_a_posts_model_calls_as_python_does(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(agent_shared, "STATE_DIR", tmp_path)
    request = {"model": "scripted", "messages": [{"role": "user", "content": RARE}], "stream": True}
    sent = blobs.put_json(request, "chat-1")
    long = json.dumps({"command": "x" * (PREVIEW + 10)})
    preview, full = blobs.keep(long, "chat-1")
    call = ModelCall("scripted", 1766000000.25, 0.5, 1.75, 100, 7)
    replies = [
        ModelReply("I look.", [ToolCall("shop", '{"command": "stock laptop"}', "call_1_0")], "hm", sent, sent, call),
        ModelReply("", [ToolCall("shell", preview, "c", full), ToolCall("write_file", '{"path": "a"}', "d")], "", sent),
        ModelReply("Gone.", [], "", BlobRef("1" * 64, 0, "chat-1")),
        ModelReply("No request.", []),
        ModelReply(RARE, [], "", sent, None, call),
    ]
    cases = [[dataclasses.asdict(reply) for reply in replies[:cut]] for cut in range(6)]
    expected: list[list[dict[str, Any]]] = []
    for case in cases:
        post = PostRecord("post-1-1", 1, RARE)
        post.activities = [Activity("Agentic turn", MODEL, 0.0, reply=reply) for reply in replies[: len(case)]]
        expected.append(
            [
                {
                    "number": turn.number,
                    "request": turn.request,
                    "text": turn.said.text,
                    "tools": [dataclasses.asdict(tool) for tool in turn.said.tools],
                    "action": turn.said.action,
                    "shown": turn.said.shown,
                    "full": turn.said.full,
                    "call": dataclasses.asdict(turn.call) if turn.call else None,
                    "facts": dataclasses.asdict(
                        rerun._facts(turn, TurnRef(post.workflow_id, 1, turn.number), post.text)
                    ),
                }
                for turn in turns(post)
            ]
        )
    asked = [{"text": RARE, "replies": case} for case in cases]
    assert check("turns", plainly(asked), AGENT_STATE=str(tmp_path)) == plainly(expected)
    assert [len(found) for found in expected] == [0, 1, 2, 2, 2, 3]
    assert expected[2][1]["tools"][0]["arguments"] == long


def test_java_compares_two_choices_as_python_does() -> None:
    stock = {"name": "shop", "arguments": '{"command": "stock laptop", "description": "Look"}'}
    same = {"name": "shop", "arguments": '{"description": "Look", "command": "stock laptop"}'}
    other = {"name": "shop", "arguments": '{"command": "stock dock"}'}
    order = {"name": "shop", "arguments": '{"command": "order dock 10"}'}
    choices = [
        {"text": "We have 14.", "tools": []},
        {"text": "We have 12.", "tools": []},
        {"text": "", "tools": []},
        {"text": "I look.", "tools": [stock]},
        {"text": "", "tools": [same]},
        {"text": "", "tools": [other]},
        {"text": "", "tools": [stock, order]},
        {"text": RARE * 500, "tools": [{"name": "write_file", "arguments": json.dumps({"path": RARE * 200})}]},
    ]
    cases: list[dict[str, Any]] = [{"then": then, "now": now} for then in choices for now in choices]
    expected = []
    for case in cases:
        then, now = (
            Said(choice["text"], [ToolCall(tool["name"], tool["arguments"]) for tool in choice["tools"]])
            for choice in (case["then"], case["now"])
        )
        result = Try("model", now.action, now.shown[: rerun.MOST_SHOWN], now.full[: rerun.MOST_KEPT])
        if (alike := matches(then, now)) is not None:
            result.same = "yes" if alike else "no"
            result.why = "The same, word for word." if alike else f"Then: {then.action}. Now: {now.action}."
        expected.append(plainly(result))
    assert check("compared", cases) == expected
    assert {answer["same"] for answer in expected} == {"yes", "no", ""}


def test_java_adds_up_the_tries_as_python_does() -> None:
    def tries(model: str, same: int, total: int, seconds: float, first: float = 0.0, failed: int = 0) -> list[Try]:
        """Make the tries of one model, of which some took the recorded step and some got no answer."""
        return [
            Try(
                model,
                same="yes" if place < same else "no",
                first=first * (1 + place % 3),
                seconds=seconds * (1 + place % 7) / 3,
                tokens_out=7 + place,
                error="It did not answer." if place >= total - failed else "",
            )
            for place in range(total)
        ]

    names = {"old": "Old", "new": RARE}
    cases: list[dict[str, Any]] = [
        {"tries": tries("old", 18, 20, 1.0, 0.1) + tries("new", 18, 20, 0.5, 0.07)},
        {"tries": tries("old", 18, 20, 1.0, 0.1) + tries("new", 17, 20, 0.5, 0.07)},
        {"tries": tries("old", 20, 21, 1.0, 0.1) + tries("new", 21, 21, 0.81, 0.3)},
        {"tries": tries("old", 5, 5, 1.0) + tries("new", 5, 5, 0.1)},
        {"tries": tries("old", 20, 30, 0.3, 0.3, failed=4) + tries("new", 25, 30, 0.1, 0.01, failed=30)},
        {"tries": tries("old", 20, 20, 0.001, 0.001) + tries("new", 20, 20, 0.0001)},
        {"tries": tries("old", 3, 3, 120)},
        {"tries": []},
    ]
    for case in cases:
        case |= {"current": "old", "other": "new", "names": names, "tries": [plainly(one) for one in case["tries"]]}
    expected = []
    for case in cases:
        made = [Try(**one) for one in case["tries"]]
        current, other = summarise("old", made), summarise("new", made)
        expected.append(
            {
                "current": plainly(current),
                "other": plainly(other),
                "shares": [current.share, other.share],
                "choice": plainly(choose(current, other, names)),
            }
        )
    assert check("sums", cases) == expected  # the numbers to the last digit, and so the words
    assert [answer["choice"]["replace"] for answer in expected][:4] == [True, False, False, False]


def test_java_reads_a_models_answer_as_python_does() -> None:
    def event(piece: Any) -> str:
        """Write one event of a stream."""
        return "data: " + json.dumps(piece)

    def delta(**said: Any) -> str:
        """Write one piece of an answer."""
        return event({"choices": [{"index": 0, "delta": said}]})

    call = {"index": 1, "id": "call-1", "function": {"name": "shell", "arguments": '{"comm'}}
    more = {"index": 1, "id": "ignored", "function": {"arguments": 'and": "ls"}'}}
    whole = {"id": "call-9", "function": {"name": "read_file", "arguments": "{}"}}
    cases: list[dict[str, Any]] = [
        {
            "lines": [
                ": a comment",
                "",
                "event: ping",
                delta(content="We"),
                delta(content=" have " + RARE),
                delta(reasoning="Let me think."),
                delta(reasoning_content="More."),
                delta(role="assistant"),
                delta(content=""),
                delta(content=None),
                delta(tool_calls=[call]),
                delta(tool_calls=[more]),
                delta(tool_calls=[whole]),
                delta(tool_calls=[]),
                event({"choices": [{"delta": {}, "finish_reason": "stop"}]}),
                event({"choices": [], "usage": {"prompt_tokens": 100, "completion_tokens": 7}}),
                "data: [DONE]",
            ]
        },
        {
            "lines": [
                event({"error": {"message": "overloaded", "code": 529}}),
                event({"error": "plain"}),
                event({"usage": {"prompt_tokens": None}}),
                "data: not JSON",
                event({"choices": [{"delta": None, "finish_reason": None}]}),
            ]
        },
    ]
    expected = []
    for case in cases:
        answer = Answer()
        said: list[Any] = []
        for line in case["lines"]:
            try:
                said.append(answer.take(line))
            except ValueError:
                said.append("not JSON")
        expected.append({"said": said, "answer": plainly(answer)})
    assert check("stream", cases) == expected
    assert expected[0]["answer"]["tools"][1] == {"id": "call-1", "name": "shell", "arguments": '{"command": "ls"}'}


def test_java_makes_the_same_title() -> None:
    cases: list[dict[str, Any]] = [
        {"text": text} for text in ("  Hello\n  world\t! ", RARE * 30, "", "   x\x1fy", "a" * 101)
    ]
    assert check("titles", cases) == [start.title_memo(case["text"]) for case in cases]


def test_java_has_the_same_models_and_the_same_default(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    settings = tmp_path / "settings.env"
    lines = [
        "VLLM_URL=http://127.0.0.1:9/v1/",
        "VLLM_MODELS= big as Big Model , org/served:tag ,, plain",
        "VLLM_READS=32000",
        'OLLAMA_MODELS="small as Small"',
        "GROQ_API_KEY=groq-secret",
        "GROQ_MODELS=team/large-120b, small/fast:free as Fast",
        "GEMINI_API_KEY=gemini-secret  # a comment",
        "GEMINI_MODELS=light-latest as Light",
        "MISTRAL_MODELS=never-listed",
        "AGENT_MODEL=groq/small/fast:free",
    ]
    settings.write_text("\n".join(lines) + "\n")
    state = tmp_path / "state"
    monkeypatch.setenv("ENV_FILE", str(settings))
    monkeypatch.setattr(agent_shared, "STATE_DIR", state)
    fields = [["bedrock", "aws.accessKey"], ["x-ai", "baseUrl"], ["vllm", "API_KEY"], ["a.b", "modelId2Go"]]
    call = {"id": "call-0", "type": "function", "function": {"name": "shell", "arguments": "{}"}}
    signed = {"id": "call-1", "function": {"name": "shell", "arguments": "{}"}, "extra_content": {"google": {"x": 1}}}
    request = {
        "temperature": 0.2,
        "model": "another",
        "messages": [{"role": "user", "content": RARE}, {"role": "assistant", "tool_calls": [call, signed]}],
        "chat_template_kwargs": {"enable_thinking": False},
        "stream": True,
    }

    def expected(find: str, choose: str | None = None) -> dict[str, Any]:
        """Say in Python what the Java program is asked for."""
        offered = [
            {
                "id": model.id,
                "label": model.label,
                "url": model.url,
                "served": model.served,
                "reads": model.reads,
                "price": list(model.price) if model.price else None,
                "name": model.name,
                "headers": model.headers,
                "provider": model.provider.id,
                "prepared": model.prepared(request),
            }
            for model in models.offered()
        ]
        try:
            found = models.find(find).id
        except LookupError as error:
            found = f"LookupError: {error}"
        said = {
            "offered": offered,
            "checked": [model.id for model in models.checked()],
            "default": models.default(),
            "request": request,
            "found": found,
            "settings": [models.field_setting(*field) for field in fields],
        }
        if choose:
            said |= {"chosen": models.choose(choose, "It is faster.", 1.5), "default_now": models.default()}
        return said

    there = {"ENV_FILE": str(settings), "AGENT_STATE": str(state)}
    case = {"request": request, "find": "", "fields": fields}
    assert check("models", [case], **there) == [plainly(expected(""))]
    assert [model.id for model in models.offered()][:6] == [
        "big",
        "org/served:tag",
        "plain",
        "small",
        "groq/team/large-120b",
        "groq/small/fast:free",
    ]
    # Java chooses, and Python reads the choice; then Python chooses, and Java reads it.
    (chosen,) = check("models", [case | {"find": "nobody", "choose": "small"}], **there)
    assert chosen["found"] == "LookupError: there is no model nobody"
    assert chosen["default_now"] == models.default() == {"model": "small", "why": "It is faster.", "at": 1.5}
    models.choose("plain", RARE, 1766000000.25)
    monkeypatch.setenv("AGENT_CHECK_MODELS", "plain, groq/team/large-120b")
    (read,) = check("models", [case | {"find": "small"}], **there, AGENT_CHECK_MODELS="plain, groq/team/large-120b")
    assert read == plainly(expected("small"))
    assert (read["default"]["model"], read["checked"]) == ("plain", ["plain", "groq/team/large-120b"])


async def test_java_cannot_replay_a_history_that_python_recorded(env: WorkflowEnvironment) -> None:
    """The recorded histories of ``tests/histories/`` replay in Python only, and Java says where it parts from them.

    Python's SDK names a workflow's steps and timers 1, 2, 3; Java's names each with a number made from the run, and
    has no way to set it. A Java replay compares the names, so it ends at the first step or timer, having matched
    everything before it. A replay changes nothing, but the SDK asks a Temporal Service what it can do first: this
    file's test server answers.
    """
    named = {"activityTaskScheduledEventAttributes": "activityId", "timerStartedEventAttributes": "timerId"}
    cases: list[dict[str, Any]] = []
    firsts = []
    for name, kind in (("post", "PostWorkflow"), ("conversation", "ConversationWorkflow")):
        path = ROOT / "tests" / "histories" / f"agent-{name}-1.0.0.json"
        cases.append({"history": str(path), "workflow": kind})
        events = json.loads(path.read_text())["events"]
        firsts.append(next(event for event in events if set(event) & set(named)))
    address = env.client.service_client.config.target_host
    there = {"TEMPORAL_ADDRESS": address, "TEMPORAL_NAMESPACE": env.client.namespace}
    for reason, event in zip(check("replay", cases, **there), firsts, strict=True):
        (kind,) = set(event) & set(named)
        recorded = event[kind][named[kind]]
        assert f"Failure handling event {event['eventId']} of type '{event['eventType']}'" in reason, reason
        assert f"on check {named[kind]} with an expected value '" in reason, reason
        assert f"and an actual value '{recorded}'" in reason and recorded.isdigit(), reason  # Python's own count


def test_java_has_the_same_words_and_the_same_schedule() -> None:
    schedule = tune.define()
    (first,) = schedule.spec.calendars
    (words,) = check("words", [{}])
    monthly = words.pop("monthly")
    for part in ("day", "hour"):  # a range that names no end is one value: Java leaves the end at zero for it
        monthly[part] = [monthly[part][0], monthly[part][1] or monthly[part][0]]
    assert words == {
        "judge_answers": rerun.JUDGE_ANSWERS,
        "judge_tools": rerun.JUDGE_TOOLS,
        "judge_shape": rerun.JUDGE_SHAPE,
        "posts": rerun.POSTS,
        "refused": list(rerun.REFUSED),
        "numbers": [
            rerun.LONGEST_ANSWER,
            rerun.MOST_SHOWN,
            rerun.MOST_KEPT,
            rerun.MOST_SEARCHED,
            TRIES,
            tune.MOST_TURNS,
            tune.TIMES,
            MAX_TURNS,
            APPROVAL_SECONDS,
            PREVIEW,
            agent_activities.SHELL_SECONDS,
            agent_activities.FILE_SECONDS,
            MODEL_SECONDS,
            TOOL_SECONDS,
            LABEL_LENGTH,
            KEEP_ENTRIES,
            sandbox.MOST_OUTPUT,
            STOCK_SECONDS,
            ENOUGH,
            MOST_KEPT,
            start.TITLE_LENGTH,
        ],
        "shares": [CONFIDENCE, FASTER, STREAMED],
        "texts": [
            STOPPED,
            STOPPED_TEXT,
            DECLINED,
            PERSON,
            MODEL,
            ANSWER,
            sandbox.WORK,
            start.TITLE,
            models.CALLED,
            USAGE,
            PROCESSES,
        ],
        "lists": [
            list(agent_activities.REFUSED),
            agent_activities.FILES,
            list(toolbox.READ_ONLY),
            list(toolbox.PRIVILEGED),
            sandbox.SYSTEM,
            list(CLOSED),
        ],
        "stock": STOCK,
        "least": [at_least(0, 0), at_least(3, 3), at_least(20, 20), at_least(10, 20), at_least(17, 20), at_least(1, 7)],
    }
    assert list(words["judge_shape"]) == list(rerun.JUDGE_SHAPE)  # in this order the judge gives its reason first
    assert schedule.policy.catchup_window is not None
    assert monthly == {
        "day": [first.day_of_month[0].start, first.day_of_month[0].end],
        "hour": [first.hour[0].start, first.hour[0].end],
        "month": [first.month[0].start, first.month[0].end],
        "minute": first.minute[0].start,
        "second": first.second[0].start,
        "zone": schedule.spec.time_zone_name,
        "overlap": f"SCHEDULE_OVERLAP_POLICY_{schedule.policy.overlap.name}",
        "catchup": schedule.policy.catchup_window.total_seconds(),
        "workflow": "CheckModelsWorkflow",
        # The schedule and the checks of the two languages have names of their own, so both can be switched on.
        "id": f"{tune.CHECK_ID}-java",
        "queue": f"{agent_shared.TASK_QUEUE}-java",
        "schedule": f"{tune.SCHEDULE_ID}-java",
    }
