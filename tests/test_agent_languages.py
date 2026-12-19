"""The agent's workflows and steps in Java, against those in Python: the same post must go the same way.

Each test of a conversation runs three times: the workflow and the steps in Java; the workflow in Java with the steps
in Python; and the workflow in Python with the steps in Java. The fourth pairing, all in Python, is
``tests/test_agent.py`` and ``tests/test_performance.py``, and here it is the run every other one is compared with.

Only the models are pretend (``model_server.py``). The harness in its sandbox is the real one, and one harness
serves the workers of both languages, as it does in the demonstration.

The plain logic that a step calls is compared at the end, without Temporal: the Java program ``agent.Check`` and the
Python functions get the same inputs.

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
from collections.abc import AsyncIterator, Iterator
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from temporalio import activity
from temporalio.client import (
    Client,
    ScheduleActionStartWorkflow,
    ScheduleDescription,
    WithStartWorkflowOperation,
    WorkflowFailureError,
    WorkflowHandle,
    WorkflowHistory,
    WorkflowUpdateFailedError,
)
from temporalio.common import WorkflowIDConflictPolicy
from temporalio.converter import DataConverter, value_to_type
from temporalio.exceptions import ApplicationError, WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

import tour.shared as orders
from agent import activities as agent_activities
from agent import library, models, rerun, start, tune
from agent import shared as agent_shared
from agent.actions import ANSWER, action_of, plain
from agent.analysis import CONFIDENCE, ENOUGH, FASTER, STREAMED, Try, at_least, choose, matches, summarise
from agent.compare import TRIES, CompareWorkflow, Comparison
from agent.history import MOST_KEPT, PERSON, STOP, Activity, PostRecord, Said, ToolCall, read_post, turns
from agent.rerun import TurnFacts, TurnRef
from agent.shared import (
    APPROVAL_SECONDS,
    DECLINED,
    INSIDE,
    MAX_TURNS,
    MOST_HANDED_OVER,
    OPENCODE_ID,
    OUTSIDE,
    STOPPED,
    STOPPED_TEXT,
    Conversation,
    Entry,
    Outcome,
    Post,
    conversation_id,
    handed_over,
)
from agent.stream import Answer
from agent.tune import CheckModelsWorkflow, CheckRequest
from agent.workflows import ConversationWorkflow, PostWorkflow
from demo import chat_store
from tour.shared import workflow_url

from .chats import Chat, until
from .conftest import agent_worker_on, orders_worker
from .harness_process import API_KEY, HarnessProcess, missing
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
from .model_server import ModelServer, refuse, say, shell
from .test_cancel import how_it_ended

needs_harness = pytest.mark.skipif(bool(missing()), reason=missing() or "the harness is here")

TEMPORAL = ROOT / "bin" / "temporal"
"""The development server, for what the test server does not have: a search, and advice to start a history afresh."""

AFRESH = 20
"""After how many events the development server of this file advises a workflow to continue as new."""

OTHERS = ["java/java", "java/python", "python/java"]
"""The pairings that have Java in them: the workflow's language, and the steps'."""

PYTHON = "python/python"
"""The pairing every other one is compared with."""

EVERY = pytest.mark.parametrize("pairing", OTHERS)

BOTH = pytest.mark.parametrize("view", [INSIDE, OUTSIDE])


# ------------------------------------------------------------------------------------------------ the two languages


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone, in place of the session's (see ``own_server``), that skips time when told.

    Left to skip by itself while a result is awaited, the server's clock can end ten years further on than the run
    needed, and a Java worker takes no more steps once the server's clock is 292 years ahead of its own. So the clock
    moves only where a test moves it: ``test_nobody_answering_is_a_no_in_every_pairing``, which is the first test
    because the server moves its clock for nobody once a run was ended with a task that no worker had taken. Every
    other wait of this file is a real one, of a few seconds.
    """
    async with own_server() as environment:
        with environment.auto_time_skipping_disabled():
            yield environment


@pytest.fixture(scope="module")
async def harness_process(
    env: WorkflowEnvironment, tmp_path_factory: pytest.TempPathFactory
) -> AsyncIterator[HarnessProcess]:
    """The real agent harness in its sandbox for this file, talking to scripted models and to this file's server."""
    servers = ModelServer("scripted"), ModelServer("other")
    process = HarnessProcess(tmp_path_factory.mktemp("agent"), *servers, env.client.service_client.config.target_host)
    process.start()
    yield process
    process.crash()
    for server in servers:
        server.close()


def where_java_looks(process: HarnessProcess) -> dict[str, str]:
    """Say where a Java program finds what the harness of this file keeps: its sockets, workspaces and settings.

    Args:
        process: The harness.

    Returns:
        The variables of the Java program's environment.
    """
    return {"AGENT_STATE": str(process.settings.parent), "ENV_FILE": str(process.settings)}


@pytest.fixture(scope="module")
async def java(env: WorkflowEnvironment, harness_process: HarnessProcess) -> AsyncIterator[str]:
    """Run the agent worker in Java for the tests of this file; yields its task queue."""
    if lacking := java_missing():
        pytest.skip(lacking)
    async with java_worker(env, "agent.Worker", "--slots", "8", **where_java_looks(harness_process)) as queue:
        yield queue


@pytest.fixture(scope="module")
async def local() -> AsyncIterator[WorkflowEnvironment]:
    """A development server for this file: it can search, and it advises a long history to start afresh early."""
    if lacking := java_missing():
        pytest.skip(lacking)
    if not TEMPORAL.exists():
        pytest.skip("bin/temporal is not there: ./bin/setup")
    advice = ["--dynamic-config-value", f"limit.historyCount.suggestContinueAsNew={AFRESH}"]
    async with await WorkflowEnvironment.start_local(
        dev_server_existing_path=str(TEMPORAL), dev_server_log_level="error", dev_server_extra_args=advice
    ) as environment:
        yield environment


@pytest.fixture(scope="module")
async def local_java(local: WorkflowEnvironment, harness_process: HarnessProcess) -> AsyncIterator[str]:
    """Run a second agent worker in Java, for the development server; yields its task queue."""
    async with java_worker(local, "agent.Worker", "--slots", "8", **where_java_looks(harness_process)) as queue:
        yield queue


@pytest.fixture(autouse=True)
def one_state(state_dir: Path, request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Point the Python steps at the folder the Java worker and the harness keep their files in."""
    if missing() or "harness" not in request.fixturenames:
        yield  # no harness, so no worker either: the comparisons of plain logic make folders of their own
        return
    folder = request.getfixturevalue("harness_process").settings.parent
    monkeypatch.setattr(agent_shared, "STATE_DIR", folder)
    monkeypatch.setattr(agent_shared, "MODEL_DOWN", folder / "model-down")
    yield
    forget_the_default(folder)


def forget_the_default(folder: Path) -> None:
    """Take back a check's choice of another default model, so that the next run starts from the first model again.

    Args:
        folder: The state folder that the workers of both languages use.
    """
    (folder / "default-model.json").unlink(missing_ok=True)


class PairedChat(Chat):
    """A conversation whose workflow runs in one language and whose steps may run in the other."""

    def __init__(self, env: WorkflowEnvironment, queue: str, view: str, steps: str | None) -> None:
        """Make a conversation that is not used yet.

        Args:
            env: The test's Temporal Service.
            queue: The task queue of the worker whose language runs the workflow.
            view: Where Temporal goes round the agent.
            steps: The task queue of the worker whose language runs the steps, where it is another.
        """
        super().__init__(env, queue, view)
        self.steps_queue = steps
        self.said: list[Any] = []

    async def post(self, text: str, model: str = "", harness: str = "") -> None:
        """Post something, without waiting for the answer. The workflow is started by its name, as any client can.

        From outside, the first post starts the conversation in the same call, as ``agent.start`` does it: the
        workflow then never waits for a post that is already on its way.

        Args:
            text: What the person writes.
            model: The model that should answer. Empty for the default.
            harness: The harness that should answer. Empty for the one that comes with the project.
        """
        so_far = await chat_store.conversation(self.client, self.view, self.id) if self.posts else None
        self.posts += 1
        memo = steps_on(self.steps_queue)
        if self.view == INSIDE:
            if self.posts > 1:
                self.said += told(await self.workflow.fetch_history(), self)
            missed = handed_over([Entry(**entry) for entry in so_far["log"]] if so_far else [], harness)
            post = Post(self.id, self.posts, text, model=model, harness=harness, before=missed)
            self.workflow = await self.client.start_workflow(
                "PostWorkflow", post, id=post.id, task_queue=self.queue, memo=memo
            )
            return
        if self.posts > 1:
            assert await self.workflow.execute_update("post", args=[text, model, harness]) == self.posts
            return
        conversation: WithStartWorkflowOperation[Any, Any] = WithStartWorkflowOperation(
            "ConversationWorkflow",
            Conversation(self.id),
            id=conversation_id(self.id),
            task_queue=self.queue,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
            memo=memo,
        )
        number = await self.client.execute_update_with_start_workflow(
            "post", args=[text, model, harness], start_workflow_operation=conversation
        )
        assert number == 1
        self.workflow = self.client.get_workflow_handle(conversation_id(self.id))

    async def record(self) -> list[Any]:
        """List what every workflow of this conversation asked for so far: see ``told``.

        Returns:
            From inside, the posts' workflows one after another. From outside, the one conversation.
        """
        return [*self.said, *told(await self.workflow.fetch_history(), self)]


class Stage:
    """The workers of both languages on one Temporal Service, and what a test starts on them."""

    def __init__(self, env: WorkflowEnvironment, queues: dict[str, str]) -> None:
        """Begin with nothing started.

        Args:
            env: The Temporal Service.
            queues: The task queue of each language's worker.
        """
        self.env, self.queues = env, queues
        self.chats: list[PairedChat] = []
        self.runs: list[WorkflowHandle[Any, Any]] = []

    def places(self, pairing: str) -> tuple[str, str | None]:
        """Find the task queues of a pairing.

        Args:
            pairing: The workflow's language and the steps', such as ``java/python``.

        Returns:
            The workflow's task queue, and the steps' where it is another.
        """
        workflow, steps = (self.queues[language] for language in pairing.split("/"))
        return workflow, None if steps == workflow else steps

    def chat(self, view: str, pairing: str) -> PairedChat:
        """Make a conversation.

        Args:
            view: Where Temporal goes round the agent.
            pairing: The workflow's language and the steps'.

        Returns:
            The conversation, not used yet.
        """
        queue, steps = self.places(pairing)
        self.chats.append(PairedChat(self.env, queue, view, steps))
        return self.chats[-1]

    async def run(self, workflow: str, given: Any, pairing: str) -> WorkflowHandle[Any, Any]:
        """Start a workflow by its name, as any client can.

        Args:
            workflow: The workflow's name.
            given: What it is started with.
            pairing: The workflow's language and the steps'.

        Returns:
            The started workflow.
        """
        queue, steps = self.places(pairing)
        name = f"{workflow.lower()}-{uuid.uuid4().hex[:8]}"
        self.runs.append(
            await self.env.client.start_workflow(workflow, given, id=name, task_queue=queue, memo=steps_on(steps))
        )
        return self.runs[-1]

    async def end(self) -> None:
        """End what is still open: a conversation's timer would hold up the next test that skips time."""
        for chat in self.chats:
            for number in range(1, chat.posts + 1) if chat.view == INSIDE else [0]:
                name = Post(chat.id, number, "").id if number else conversation_id(chat.id)
                with contextlib.suppress(RPCError):  # it has ended by itself, or was never started
                    await self.env.client.get_workflow_handle(name).terminate()
        for run in self.runs:
            with contextlib.suppress(RPCError):
                await run.terminate()


@pytest.fixture
async def stage(env: WorkflowEnvironment, java: str, harness: HarnessProcess) -> AsyncIterator[Stage]:
    """The workers of both languages on the test server, for one test."""
    async with agent_worker_on(env.client) as python:
        made = Stage(env, {"java": java, "python": python.task_queue})
        yield made
        await made.end()


@pytest.fixture
async def local_stage(local: WorkflowEnvironment, local_java: str, harness: HarnessProcess) -> AsyncIterator[Stage]:
    """The workers of both languages on the development server, for one test."""
    async with Worker(
        local.client,
        task_queue=f"agent-test-{uuid.uuid4().hex[:8]}",
        workflows=[ConversationWorkflow, PostWorkflow, CompareWorkflow, CheckModelsWorkflow],
        activities=[*agent_activities.ALL, *rerun.ALL],
    ) as python:
        made = Stage(local, {"java": local_java, "python": python.task_queue})
        yield made
        await made.end()


# ------------------------------------------------------------------------------------------------ what a run asked for


def told(history: WorkflowHistory, chat: PairedChat | None = None) -> list[tuple[Any, ...]]:
    """List what a run asked for and how it went, without what differs from one run to the next.

    Args:
        history: The run's history.
        chat: The conversation, whose id is in every post and every context. None for a run that has none.

    Returns:
        What ``asked`` lists and after it what ``also`` lists. The conversation's id is blanked. Of a turn's record
        stays what the model's script decides: the status, the response, the tools and their outputs, the questions
        for a person and the counts. Of a try stays everything but its times.
    """
    said: list[tuple[Any, ...]] = []
    for entry in [*asked(history), *also(history)]:
        if entry[0] == "result" and entry[1] and isinstance(entry[1][0], dict) and "context" in entry[1][0]:
            outcome = entry[1][0]
            tools = [(tool["name"], tool["input"], tool["output"], tool["ok"]) for tool in outcome["tools"]]
            counts = (outcome["model_calls"], outcome["tokens_in"], outcome["tokens_out"], len(outcome["calls"]))
            asks = [ask["what"] for ask in outcome["asks"]]
            said.append(("result", outcome["status"], outcome["response"], tools, asks, counts))
        else:
            said.append(tuple(_steady(part, chat.id if chat else "") for part in entry))
    return said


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
            said.append(("child", child.workflow_type.name, given))
        elif kind == "child_workflow_execution_completed":
            result = event.child_workflow_execution_completed_event_attributes.result
            said.append(("child ended", [json.loads(payload.data) for payload in result.payloads]))
        elif kind == "workflow_execution_continued_as_new":
            afresh = event.workflow_execution_continued_as_new_event_attributes
            given = [json.loads(payload.data) for payload in afresh.input.payloads]
            said.append(("afresh", afresh.workflow_type.name, given))
    return said


def step_queues(history: WorkflowHistory) -> set[str]:
    """List the task queues that a run asked for its steps on.

    Args:
        history: The run's history.

    Returns:
        The queues' names.
    """
    return {
        event.activity_task_scheduled_event_attributes.task_queue.name
        for event in history.events
        if event.HasField("activity_task_scheduled_event_attributes")
    }


def _steady(value: Any, chat: str) -> Any:
    """Take out what differs from one run to the next: the conversation's id, a question's id, and a try's times."""
    if isinstance(value, str):
        timeless = re.sub(r"\d+\.\d\d s", "<seconds> s", re.sub(r"\bper_\w+", "<question>", value))
        return timeless.replace(chat, "<chat>") if chat else timeless
    if isinstance(value, list | tuple):
        return [_steady(entry, chat) for entry in value]
    if isinstance(value, dict):
        timed = "at_least" in value or {"same", "full", "error"} <= set(value)  # sums, or one try: timed anew
        kept = {name: entry for name, entry in value.items() if not (timed and name in TIMES)}
        return {name: _steady(entry, chat) for name, entry in kept.items()}
    return value


TIMES = {"first", "seconds", "tokens_per_second"}
"""What a try and the sums of tries have measured. No two runs measure the same."""


def calm(said: list[Any]) -> list[Any]:
    """Leave out how a cancelled step ended: it says so when it hears of it, sooner or later, or not at all.

    A turn that is cut off while a tool runs ends one of three ways, in either language, by the clock: it hears of the
    cancel at its next heartbeat; or the harness, told to let go, ends the turn first, and the step fails with
    ``it was stopped``; or the run has ended by then, and nothing of it is recorded.

    Args:
        said: What ``told`` lists.

    Returns:
        The same without those entries.
    """
    return [entry for entry in said if entry[0] != "step cancelled" and entry[:2] != ("step failed", LET_GO)]


LET_GO = "the harness stopped: it was stopped"
"""How a turn fails when the harness was told to let go of its post while the turn ran."""


# ------------------------------------------------------------------------------------------------ the clock moves


@needs_harness
@EVERY
async def test_nobody_answering_is_a_no_in_every_pairing(pairing: str, harness: HarnessProcess, stage: Stage) -> None:
    """The first test of the file, because it moves the test server's clock: see ``env``."""
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(INSIDE, where)
        harness.model.begin(shell("shop order laptop 2400"), say("Then not."))
        await chat.post("Order a laptop")
        await until(lambda chat=chat: chat.workflow.query("awaiting"))  # type: ignore[misc]
        await stage.env.sleep(APPROVAL_SECONDS)  # nobody answers for ten minutes, which the test server skips
        assert (await chat.workflow.result())["text"] == "Then not."
        assert DECLINED in harness.model.sent(1, "tool")[0]
        records.append(await chat.record())
    assert records[1] == records[0]
    assert ("timer_fired",) in records[1]


# ------------------------------------------------------------------------------------------------ the two views


@needs_harness
@EVERY
async def test_from_inside_each_turn_is_an_activity_in_every_pairing(
    pairing: str, harness: HarnessProcess, stage: Stage
) -> None:
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(INSIDE, where)
        harness.model.begin(shell("echo 6 times 7 is $((6 * 7)) > made; cat made"), say("It is 42."))
        assert await chat.ask("What is 6 times 7?") == "It is 42."
        first, second = await chat.steps()
        assert (first["label"], first["status"], first["model_calls"]) == ("Agentic turn 1", "more", 1)
        assert first["tools"][0]["output"].strip() == "6 times 7 is 42"
        assert (second["label"], second["status"], second["response"]) == ("Agentic turn 2", "done", "It is 42.")
        reply = await chat.workflow.result()
        assert (reply["turns"], reply["tokens_in"], reply["tokens_out"]) == (2, 200, 14)
        assert [step["context"] for step in await chat.steps()] == harness.model.texts
        assert (harness.work / f"inside-{chat.id}" / "made").read_text() == "6 times 7 is 42\n"
        assert await chat.workflow.query("stage") == "answered"
        records.append(await chat.record())
    assert records[1] == records[0]
    assert [entry[:3] for entry in records[1] if entry[0] == "step"] == [
        ("step", "agentic_turn", "Agentic turn 1"),
        ("step", "agentic_turn", "Agentic turn 2"),
    ]


@needs_harness
@EVERY
async def test_from_outside_the_whole_post_is_one_activity_in_every_pairing(
    pairing: str, harness: HarnessProcess, stage: Stage
) -> None:
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(OUTSIDE, where)
        harness.model.begin(shell("echo 6 times 7 is $((6 * 7)) > made; cat made"), say("It is 42."))
        assert await chat.ask("  What is 6 times 7?  ") == "It is 42."
        (step,) = await chat.steps()
        assert (step["label"], step["status"], step["model_calls"]) == ("Post 1", "done", 2)
        assert step["tools"][0]["output"].strip() == "6 times 7 is 42"
        assert [step["context"] for step in await chat.steps()] == harness.model.texts[-1:]
        assert (harness.work / f"outside-{chat.id}" / "made").read_text() == "6 times 7 is 42\n"
        assert await chat.workflow.query("stage") == "waiting for a post"
        state = await chat.workflow.query("state")
        assert (state["posts"], state["busy"]) == (1, False)
        assert [(entry["kind"], entry["text"]) for entry in state["log"]] == [
            ("user", "What is 6 times 7?"),
            ("assistant", "It is 42."),
        ]
        records.append(await chat.record())
    assert records[1] == records[0]
    assert [entry[:3] for entry in records[1] if entry[0] in ("step", "timer")] == [
        ("step", "answer_post", "Post 1"),
        ("timer", "Wait for the next post", 86400.0),
    ]


@needs_harness
@BOTH
@EVERY
async def test_another_model_goes_on_with_the_same_conversation_in_every_pairing(
    pairing: str, view: str, harness: HarnessProcess, stage: Stage
) -> None:
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(view, where)
        harness.model.begin(say("Hello Sam."), say("Still Sam."))
        harness.other.begin(say("You are Sam."))
        await chat.ask("I am Sam", "scripted")
        assert await chat.ask("Who am I?", "other") == "You are Sam."
        (request,) = harness.other.requests
        assert [message["role"] for message in request["messages"]] == ["system", "user", "assistant", "user"]
        assert request["model"] == "other"
        assert (await chat.steps())[0]["calls"][0]["model"] == "other"
        assert await chat.ask("Sure?", "scripted") == "Still Sam."  # and back again
        assert (harness.model.keys, harness.other.keys) == ([f"Bearer {API_KEY}"] * 2, [""])
        records.append(await chat.record())
    assert records[1] == records[0]


@needs_harness
@EVERY
async def test_a_post_that_goes_round_in_circles_is_stopped_in_every_pairing(
    pairing: str, harness: HarnessProcess, stage: Stage
) -> None:
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(INSIDE, where)
        harness.model.begin(*[shell("true")] * (MAX_TURNS + 5))
        await chat.post("Keep going")
        entry = await chat.answered()
        assert entry["kind"] == "error" and f"after {MAX_TURNS} turns" in entry["text"]
        assert len(harness.model.requests) == MAX_TURNS
        with pytest.raises(WorkflowFailureError) as failed:
            await chat.workflow.result()
        assert isinstance(failed.value.cause, ApplicationError) and failed.value.cause.type == "TooManyTurns"
        records.append(await chat.record())
    assert records[1] == records[0]
    assert records[1][-1] == ("failed", f"stopped after {MAX_TURNS} turns without an answer", "TooManyTurns")


# ------------------------------------------------------------------------------------------------ things break


@needs_harness
@BOTH
@EVERY
async def test_a_post_can_be_stopped_while_the_model_is_down_in_every_pairing(
    pairing: str, view: str, harness: HarnessProcess, stage: Stage
) -> None:
    """Temporal is waiting to try again, so no activity runs that could hear of it: the workflow tells the harness."""
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(view, where)
        harness.model.begin(*[refuse(429)] * 50)
        await chat.post("Are you there?")
        await until(lambda: asyncio.sleep(0, len(harness.model.requests) >= 2))
        await chat.stop()
        assert (await chat.answered())["kind"] == STOPPED
        stopped = await read_post(chat.client, chat.workflow.id, chat.posts)
        assert stopped.ended and [step.ended for step in stopped.activities] == [stopped.ended]
        harness.model.begin(say("Here I am."))
        assert await chat.ask("And now?") == "Here I am."
        if view == OUTSIDE:  # from inside it is a search, which the test server does not have
            assert await chat_store.count_posts(chat.client, view, chat.id) == 2
            assert (await chat.workflow.query("state"))["log"][1]["text"] == STOPPED_TEXT
        assert [step["response"] for step in await chat.steps()] == ["Here I am."]
        records.append(calm(await chat.record()))
    assert records[1] == records[0]
    assert ("step", "stop_agent", "Stop the agent") in [entry[:3] for entry in records[1]]
    assert ("cancelled",) in records[1] if view == INSIDE else ("update", "stop", []) in records[1]


@needs_harness
@pytest.mark.parametrize(
    ("pairing", "view"),
    [("java/java", INSIDE), ("java/java", OUTSIDE), ("java/python", OUTSIDE), ("python/java", INSIDE)],
)
async def test_a_crashed_harness_carries_on_in_every_pairing(
    pairing: str, view: str, harness: HarnessProcess, stage: Stage
) -> None:
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(view, where)
        harness.model.begin(shell("echo one"), shell("sleep 30"), shell("echo two"), say("Both."))
        await chat.post("Count to two, slowly")
        await until(lambda: asyncio.sleep(0, len(harness.model.requests) == 2))
        await asyncio.sleep(0.5)
        harness.crash()
        harness.start()
        assert (await chat.answered())["text"] == "Both."
        assert len(harness.model.requests) == 4  # the finished turn was not repeated
        assert any(step["attempts"] > 1 for step in await chat.steps())
        records.append([entry for entry in await chat.record() if entry[0] != "result"])
    assert records[1] == records[0]  # the steps and their inputs; the record of the cut-off tool is the harness's


@needs_harness
@EVERY
async def test_from_inside_temporal_retries_a_model_that_is_down_in_every_pairing(
    pairing: str, harness: HarnessProcess, stage: Stage
) -> None:
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(INSIDE, where)
        harness.model.begin(refuse(503), refuse(429), say("Here I am."))
        assert await chat.ask("Are you there?") == "Here I am."
        (step,) = await chat.steps()
        assert step["attempts"] == 3
        assert len(set(harness.model.texts)) == 1  # the same context each time
        records.append(await chat.record())
    assert records[1] == records[0]


@needs_harness
@EVERY
async def test_from_outside_the_harness_retries_by_itself_in_every_pairing(
    pairing: str, harness: HarnessProcess, stage: Stage
) -> None:
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(OUTSIDE, where)
        harness.model.begin(refuse(503), say("Here I am."))
        assert await chat.ask("Are you there?") == "Here I am."
        (step,) = await chat.steps()
        assert step["attempts"] == 1
        records.append(await chat.record())
    assert records[1] == records[0]


@needs_harness
@BOTH
@EVERY
async def test_a_request_the_model_refuses_is_an_error_not_a_loop_in_every_pairing(
    pairing: str, view: str, harness: HarnessProcess, stage: Stage
) -> None:
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(view, where)
        harness.model.begin(refuse(400), say("Better."))
        await chat.post("Something impossible")
        entry = await chat.answered()
        assert entry["kind"] == "error" and "the harness stopped" in entry["text"]
        assert await chat.ask("Something possible") == "Better."
        records.append(await chat.record())
    assert records[1] == records[0]
    (failed,) = [entry for entry in records[1] if entry[0] == "step failed"]
    assert failed[1].startswith("the harness stopped: ") and failed[2:] == ("HarnessEnded", True)


# ------------------------------------------------------------------------------------------------ people decide


@needs_harness
@BOTH
@EVERY
async def test_an_order_needs_a_persons_approval_in_every_pairing(
    pairing: str, view: str, harness: HarnessProcess, stage: Stage, env: WorkflowEnvironment
) -> None:
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(view, where)
        harness.model.begin(shell("shop order dock 10"), say("Ordered."))
        await chat.post("Order a dock")
        assert await chat.decide("approve") == "The agent wants to run: shop order dock 10"
        assert (await chat.answered())["text"] == "Ordered."
        placed = json.loads(harness.model.sent(1, "tool")[0])
        async with orders_worker(env.client, orders.TASK_QUEUE):
            assert "shipped" in await env.client.get_workflow_handle(placed["id"]).result()
        records.append([entry for entry in await chat.record() if entry[0] != "result"])
        assert ("timer", f"{PERSON}The agent wants to run: shop order dock 10", float(APPROVAL_SECONDS)) in records[-1]
    assert records[1] == records[0]  # the results name the order, which is another one each time


@needs_harness
@BOTH
@EVERY
async def test_a_declined_order_is_not_placed_in_every_pairing(
    pairing: str, view: str, harness: HarnessProcess, stage: Stage
) -> None:
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(view, where)
        harness.model.begin(shell("shop order laptop 2400"), say("Then not."))
        await chat.post("Order a laptop")
        question = await until(lambda chat=chat: chat.workflow.query("awaiting"))  # type: ignore[misc]
        with pytest.raises(WorkflowUpdateFailedError) as refused:
            await chat.workflow.execute_update("decide", "perhaps")
        assert isinstance(refused.value.cause, ApplicationError)
        said_no = (str(refused.value.cause), refused.value.cause.type)
        await chat.decide("decline")
        assert (await chat.answered())["text"] == "Then not."
        assert DECLINED in harness.model.sent(1, "tool")[0]
        post = await read_post(chat.client, chat.workflow.id, 1)
        assert len(post.waits) == 1 and len(post.calls) == 2
        records.append([await chat.record(), question["options"], said_no])
    assert records[1] == records[0]


@needs_harness
@EVERY
async def test_one_post_at_a_time_in_every_pairing(pairing: str, harness: HarnessProcess, stage: Stage) -> None:
    """An update that arrives while a post is answered is refused before it is written anywhere."""
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(OUTSIDE, where)
        harness.model.begin(say("Hello."), shell("sleep 1"), say("Done."))
        await chat.ask("Hello")
        refusals = []
        for name, given in (("stop", []), ("decide", ["approve"])):  # nothing is being answered, nobody was asked
            with pytest.raises(WorkflowUpdateFailedError) as refused:
                await chat.workflow.execute_update(name, args=given)
            assert isinstance(refused.value.cause, ApplicationError)
            refusals.append((name, refused.value.cause.message, refused.value.cause.type))
        await chat.post("Wait")
        for text in ("And another", "  "):
            with pytest.raises(WorkflowUpdateFailedError) as refused:
                await chat.workflow.execute_update("post", args=[text, "", ""])
            assert isinstance(refused.value.cause, ApplicationError)
            refusals.append((text, refused.value.cause.message, refused.value.cause.type))
        assert (await chat.workflow.query("state"))["busy"]
        assert (await chat.answered())["text"] == "Done."
        records.append([await chat.record(), refusals])
    assert records[1] == records[0]
    assert [refusal[1:] for refusal in records[1][1]] == [
        ("no post is being answered", "ValueError"),
        ("nothing is waiting for a decision", "ValueError"),
        ("the agent is still answering the last post", "ValueError"),
        ("write something first", "ValueError"),
    ]
    assert [entry[1] for entry in records[1][0] if entry[0] == "update"] == ["post", "post"]


# ------------------------------------------------------------------------------------------------ the comparison


async def compare(stage: Stage, chat: PairedChat, pairing: str, model: str = "other", repeats: int = 1) -> Any:
    """Run the last post's inputs again on another model.

    Args:
        stage: The workers.
        chat: The conversation.
        pairing: The languages of the comparing workflow and of its steps.
        model: The other model.
        repeats: How often each model gets each input.

    Returns:
        The comparison's report, and what the run asked for.
    """
    comparison = Comparison(model, chat.workflow.id, chat.posts, times=repeats)
    run = await stage.run("CompareWorkflow", comparison, pairing)
    report = await run.result()
    assert await run.query("report") == report
    return report, told(await run.fetch_history())


@needs_harness
@BOTH
@EVERY
async def test_a_model_gets_exactly_the_recorded_inputs_in_every_pairing(
    pairing: str, view: str, harness: HarnessProcess, stage: Stage
) -> None:
    chat = stage.chat(view, pairing)  # the post is answered in the pairing, and both languages read its record
    harness.model.begin(shell("touch made; echo hello"), say("Done."))
    await chat.ask("Make a file in the shell")
    recorded = harness.model.requests
    (harness.work / f"{view}-{chat.id}" / "made").unlink()
    records = []
    for where in (PYTHON, pairing):
        harness.model.begin(
            shell("touch made; echo hello"), say("Done."), say('{"why": "both say so", "pair": "agree"}')
        )
        harness.other.begin(shell("touch made; echo hello"), say("It is done."))
        report, record = await compare(stage, chat, where)
        assert [request | {"model": "scripted"} for request in harness.other.requests] == recorded
        assert [[one["same"] for one in entry["tries"]] for entry in report["turns"]] == [
            ["yes", "yes"],
            ["yes", "yes"],
        ]
        assert report["turns"][1]["tries"][1]["why"] == "both say so"
        assert not (harness.work / f"{view}-{chat.id}" / "made").exists()  # a try never runs a tool
        assert (report["done"], report["total"], report["current"], report["other"]) == (4, 4, "scripted", "other")
        records.append([record, harness.model.requests[-1], harness.other.keys, harness.model.keys])
    assert records[1] == records[0]  # the same steps, the same facts about the turns, and the same words to the judge
    labels = [entry[2] for entry in records[1][0] if entry[0] == "step"]
    assert labels[:4] == [None, "Find the recorded turns", "Wake up Scripted", "Wake up Other"]
    assert labels[4:6] == [f"Turn 1 of {chat.workflow.id} on Scripted", f"Turn 1 of {chat.workflow.id} on Other"]
    assert labels[-1] == "Is that the same?"


@needs_harness
@EVERY
async def test_another_action_is_another_step_and_nobody_has_to_judge_it_in_every_pairing(
    pairing: str, harness: HarnessProcess, stage: Stage
) -> None:
    chat = stage.chat(INSIDE, PYTHON)
    harness.model.begin(say("We have 14."))
    await chat.ask("Are there laptops?")
    records = []
    for where in (PYTHON, pairing):
        harness.model.begin(say("We have 14."), say("We have 14."))
        harness.other.begin(shell("shop stock laptop"), refuse(400))
        report, record = await compare(stage, chat, where, repeats=2)
        tries = report["turns"][0]["tries"]
        own, others = ([one for one in tries if one["model"] == name] for name in ("scripted", "other"))
        assert [one["same"] for one in own] == ["yes", "yes"]
        assert [(one["action"], one["same"]) for one in others] == [("check stock", "no"), ("", "no")]
        assert others[0]["why"] == "Then: answer. Now: check stock."
        assert others[1]["error"] == others[1]["why"] == "Its server refused the input: HTTP 400."
        assert len(harness.model.requests) == 2  # two tries and no question to the judge
        assert report["summaries"][1]["failed"] == 1 and not report["replace"]
        assert report["why"].startswith("Too few tries to decide: 2 of 20. So far Other took the same step 0 of 2")
        records.append(record)
    assert records[1] == records[0]


@needs_harness
@EVERY
async def test_a_model_against_itself_and_a_judge_that_disagrees_in_every_pairing(
    pairing: str, harness: HarnessProcess, stage: Stage
) -> None:
    chat = stage.chat(INSIDE, pairing)
    harness.model.begin(say("We have 14."))
    await chat.ask("How many laptops are there?")
    records = []
    for where in (PYTHON, pairing):
        harness.model.begin(say("We have 14."), shell("shop stock laptop"))
        report, itself = await compare(stage, chat, where, "scripted", repeats=2)
        assert [(one["same"], one["tries"]) for one in report["summaries"]] == [(1, 2)] and not report["replace"]
        assert report["why"] == "Scripted against itself: how often it takes the same step again."
        harness.model.begin(say("We have 14."), say('{"why": "14 against 12", "pair": "contradict"}'))
        harness.other.begin(say("We have 12."))
        report, judged = await compare(stage, chat, where)
        assert [(one["same"], one["why"]) for one in report["turns"][0]["tries"]][1] == ("no", "14 against 12")
        words = harness.model.sent(1, "user")[0]
        assert "How many laptops" in words and "THEN:\nWe have 14." in words and "NOW:\nWe have 12." in words
        records.append([itself, judged, harness.model.requests[1]])
    assert records[1] == records[0]


@needs_harness
@EVERY
async def test_a_judge_nobody_can_reach_and_a_post_that_is_gone_in_every_pairing(
    pairing: str, harness: HarnessProcess, stage: Stage
) -> None:
    chat = stage.chat(INSIDE, PYTHON)
    harness.model.begin(say("Yes."))
    await chat.ask("Is this a long text? " + "word " * 5000)
    records = []
    for where in (PYTHON, pairing):
        harness.model.begin(say("Yes."), refuse(500), refuse(500), refuse(500))
        harness.other.begin(say("Yes, it is."))
        report, unjudged = await compare(stage, chat, where)
        assert report["turns"][0]["tries"][1]["why"] == "Nobody could judge it, so it counts as different."
        assert len(harness.model.requests) == 1 + TRIES
        run = stage.runs[-1]
        history = await run.fetch_history()
        assert sum(event.ByteSize() for event in history.events) < 25_000  # a comparison does not copy the contexts
        gone = await stage.run("CompareWorkflow", Comparison("other", "post-that-is-gone", 1), where)
        report = await asyncio.wait_for(gone.result(), 60)  # a step that tried for ever would never end
        assert report["why"] == "Nothing is recorded that could be run again." and not report["turns"]
        records.append([unjudged, told(await gone.fetch_history())])
    assert records[1] == records[0]
    (failed,) = [entry for entry in records[1][0] if entry[0] == "step failed"]
    assert failed[2:] == ("HTTPStatusError", False) and failed[1].startswith("Server error '500 ")


# ------------------------------------------------------------------------------------------------ the monthly check


@dataclasses.dataclass
class Upset:
    """One of the pretend steps that does not go well, the first time it is asked for.

    Attributes:
        step: The step's name.
        fails: Whether it fails for good. Otherwise it goes on until it is cancelled.
        began: Set when the step begins.
    """

    step: str
    fails: bool = False
    began: asyncio.Event = dataclasses.field(default_factory=asyncio.Event)

    async def strike(self, step: str) -> None:
        """Do to a step what this says, when it is that step and it is asked for the first time.

        Args:
            step: The name of the step that runs.

        Raises:
            ApplicationError: The step fails for good.
        """
        if step != self.step or self.began.is_set():
            return
        self.began.set()
        if self.fails:
            raise ApplicationError("It is not there.", type="Gone", non_retryable=True)
        while True:  # until a heartbeat tells the step that it was cancelled
            activity.heartbeat()
            await asyncio.sleep(0.1)


@contextlib.asynccontextmanager
async def pretend_steps(client: Client, seconds: float, same: bool, upset: Upset | None = None) -> AsyncIterator[str]:
    """Run a Python worker whose tries answer at once, with the times a test wants; yields its task queue.

    The first model needs a second for each turn. The steps that read and write the default are the real ones.

    Args:
        client: The connection to the test's Temporal Service.
        seconds: What the second model needs for a turn.
        same: Whether it takes the same steps.
        upset: The step that does not go well. None when all of them do.
    """
    first, second, *_ = models.offered()
    trouble = upset or Upset("")

    @activity.defn(name="latest_turns")
    async def latest_turns(model_id: str, most: int) -> list[TurnFacts]:
        """List turns without looking for them: the test server has no search."""
        await trouble.strike("latest_turns")
        return [TurnFacts(TurnRef("post-1-1", 1, place), "", ANSWER, "", model_id) for place in range(1, most + 1)]

    @activity.defn(name="try_turn")
    async def try_turn(request: rerun.TryRequest) -> Try:
        """Answer at once, with the time the test wants."""
        await trouble.strike("try_turn")
        if trouble.step == "judge":  # plain code cannot tell whether it is the same, so the judge is asked
            return Try(request.model, ANSWER, full="Yes, it is.", seconds=1.0)
        if request.model == first.id:
            return Try(first.id, ANSWER, same="yes", seconds=1.0)
        return Try(second.id, ANSWER, same="yes" if same else "no", seconds=seconds)

    @activity.defn(name="warm_up")
    async def warm_up(model_id: str) -> None:
        """Wake nobody up."""
        await trouble.strike("warm_up")

    @activity.defn(name="judge")
    async def judge(request: rerun.JudgeRequest) -> rerun.Verdict:
        """Say that it is the same, without reading it."""
        await trouble.strike("judge")
        return rerun.Verdict(True, "Both say yes.")

    pretended: list[Any] = [latest_turns, try_turn, warm_up, judge]
    others = [step for step in rerun.ALL if step.__name__ not in [step.__name__ for step in pretended]]
    queue = f"check-{uuid.uuid4().hex[:8]}"
    async with Worker(
        client,
        task_queue=queue,
        workflows=[CheckModelsWorkflow, CompareWorkflow],
        activities=[*others, *pretended],
    ):
        yield queue


@needs_harness
@pytest.mark.parametrize(
    ("seconds", "same", "reason"),
    [(0.5, True, "Use Other: "), (0.5, False, "same step 0 of 20"), (0.9, True, "under 20%"), (0.125, True, "0.12 s")],
)
async def test_the_check_in_java_decides_as_the_one_in_python(
    seconds: float, same: bool, reason: str, harness: HarnessProcess, stage: Stage
) -> None:
    """The check and its comparisons are workflows in Java; the steps answer at once from Python, as told."""
    first, second, *_ = models.offered()
    records = []
    async with pretend_steps(stage.env.client, seconds, same) as pretend:
        for workflow, steps in ((pretend, None), (stage.queues["java"], pretend)):
            forget_the_default(harness.settings.parent)
            run = await stage.env.client.start_workflow(
                "CheckModelsWorkflow",
                CheckRequest(ENOUGH, 1),
                id=f"check-{uuid.uuid4().hex[:8]}",
                task_queue=workflow,
                memo=steps_on(steps),
            )
            stage.runs.append(run)
            report = await run.result()
            better = reason.startswith("Use ") or reason.endswith(" s")
            assert (report["changed"], report["model"], report["turns"]) == (
                better,
                second.id if better else first.id,
                ENOUGH,
            )
            assert reason in report["why"][0] and report["why"][0].startswith("Use " if better else "Keep ")
            assert models.default()["model"] == report["model"]
            assert models.default()["why"] == (report["why"][0] if better else "It is the first in the list.")
            child = await stage.env.client.get_workflow_handle(f"{run.id}-1").fetch_history()
            assert step_queues(child) == {pretend}  # a comparison asks for its steps where its check does
            records.append([report, asked(await run.fetch_history()), also(await run.fetch_history()), asked(child)])
    assert records[1] == records[0]  # to the last digit: the sums are worked out by the workflow


UPSETS = [
    ("CompareWorkflow", "try_turn", True, ["COMPLETED"], ["COMPLETED"], '"error": "Gone: It is not there."'),
    ("CompareWorkflow", "warm_up", False, ["CANCELED"], ["CANCELED"], '["cancelled"]'),
    ("CompareWorkflow", "try_turn", False, ["COMPLETED"], ["CANCELED"], '"error": "Cancelled"'),
    ("CompareWorkflow", "judge", False, ["COMPLETED"], ["CANCELED"], "Nobody could judge it, so it counts as"),
    (
        "CheckModelsWorkflow",
        "warm_up",
        True,
        ["COMPLETED", "FAILED"],
        ["COMPLETED", "FAILED"],
        "other could not be compared: Activity task failed",
    ),
    ("CheckModelsWorkflow", "latest_turns", False, ["CANCELED"], ["CANCELED"], '["cancelled"]'),
    ("CheckModelsWorkflow", "try_turn", False, ["COMPLETED"] * 2, ["CANCELED"] * 2, '"error": "Cancelled"'),
    (
        "CheckModelsWorkflow",
        "warm_up",
        False,
        ["COMPLETED", "CANCELED"],
        ["CANCELED", "CANCELED"],
        "other could not be compared: Cancelled",
    ),
]
"""The step that fails or is cancelled; how Python's workflow and its child end, and Java's; and Python's words."""


@needs_harness
@pytest.mark.parametrize(("workflow", "step", "fails", "python_ends", "java_ends", "words"), UPSETS)
async def test_a_step_that_fails_or_is_cancelled_in_java_and_in_python(
    workflow: str,
    step: str,
    fails: bool,
    python_ends: list[str],
    java_ends: list[str],
    words: str,
    harness: HarnessProcess,
    stage: Stage,
) -> None:
    """The workflows are in Java; the steps are pretend ones in Python, and one of them fails or is cancelled.

    A failure goes the same way in both. So does a cancel in a step that the workflow cannot do without. A cancel in
    a try or in a comparison does not: Python's workflow hears of a cancel once, counts that try as failed, goes on
    and returns its report. Temporal closes a workflow in Java as cancelled once a cancel was asked for, whatever it
    returns, so the one in Java ends at the cancel.
    """
    first, second, *_ = models.offered()
    turn = TurnFacts(TurnRef("post-1-1", 1, 1), "", ANSWER, "", first.id)
    given = Comparison(second.id, turns=[turn], times=2) if workflow == "CompareWorkflow" else CheckRequest(2, 1)
    records: list[list[Any]] = []
    for language in ("python", "java"):
        upset = Upset(step, fails)
        forget_the_default(harness.settings.parent)
        async with pretend_steps(stage.env.client, 0.5, True, upset) as pretend:
            queue, steps = (pretend, None) if language == "python" else (stage.queues["java"], pretend)
            run = await stage.env.client.start_workflow(
                workflow, given, id=f"{workflow.lower()}-{uuid.uuid4().hex[:8]}", task_queue=queue, memo=steps_on(steps)
            )
            stage.runs.append(run)
            await asyncio.wait_for(upset.began.wait(), 30)
            if not fails:
                await run.cancel()
            with contextlib.suppress(WorkflowFailureError):
                await asyncio.wait_for(run.result(), 60)
            runs = [run, stage.env.client.get_workflow_handle(f"{run.id}-1")][: len(python_ends)]
            ended = [await how_it_ended(one) for one in runs]
            records.append([ended, [calm(told(await one.fetch_history())) for one in runs]])
    assert [record[0] for record in records] == [python_ends, java_ends]
    assert words in json.dumps(records[0][1])
    if java_ends == python_ends:
        assert records[1] == records[0]
        return
    further = []
    for theirs, ours in zip(records[0][1], records[1][1], strict=True):  # the same steps, as far as Java's went
        asked_for, all_of_them = ([entry for entry in said if entry[0] == "step"] for said in (ours, theirs))
        assert asked_for == all_of_them[: len(asked_for)]
        further.append(len(all_of_them) - len(asked_for))
    # Python's went on with the tries that were left. In a warm-up there is nothing to go on with: its child ends.
    assert any(further) == (step != "warm_up")
    assert ("cancelled",) in records[1][1][0] and ("cancelled",) not in records[0][1][0]


async def recorded_posts(stage: Stage, harness: HarnessProcess, pairing: str) -> list[str]:
    """Have two posts answered from inside, and wait until a search finds them.

    Args:
        stage: The workers on the development server.
        harness: The harness, whose first model answers.
        pairing: The languages that answer the posts.

    Returns:
        The posts' workflow ids, the newest first.
    """
    found: list[str] = []
    for text in ("One.", "Two."):
        chat = stage.chat(INSIDE, pairing)
        harness.model.begin(say(text))
        assert await chat.ask(f"Say {text}") == text
        await chat.workflow.result()
        found.insert(0, chat.workflow.id)

    async def searchable() -> bool:
        """Say whether a search finds both posts as completed."""
        seen = [post.id async for post in stage.env.client.list_workflows(rerun.POSTS, limit=2)]
        return seen == found

    await until(searchable)
    return found


@needs_harness
@EVERY
async def test_the_check_finds_the_newest_turns_by_a_search_in_every_pairing(
    pairing: str, harness: HarnessProcess, local_stage: Stage
) -> None:
    """On the development server, which has the search: every step is the real one, in the language of the pairing."""
    posts = await recorded_posts(local_stage, harness, pairing)
    records = []
    for where in (PYTHON, pairing):
        harness.model.begin(say("Two."), say("One."))
        harness.other.begin(say("Two."), say("One."))
        run = await local_stage.run("CheckModelsWorkflow", CheckRequest(2, 1), where)
        report = await run.result()
        assert (report["changed"], report["model"], report["turns"]) == (False, "scripted", 2)
        assert report["why"][0].startswith(
            "Too few tries to decide: 2 of 20. So far Other took the same step 2 of 2 times, Scripted itself 2 of 2"
        )
        child = await local_stage.env.client.get_workflow_handle(f"{run.id}-1").fetch_history()
        queue, elsewhere = local_stage.places(where)
        assert step_queues(child) == {elsewhere or queue}  # a comparison asks for its steps where its check does
        records.append([told(await run.fetch_history()), told(child)])
    assert records[1] == records[0]
    found = next(entry[1][0] for entry in records[1][0] if entry[0] == "result" and isinstance(entry[1][0], list))
    assert [(turn["ref"]["workflow_id"], turn["model"], turn["action"]) for turn in found] == [
        (posts[0], "scripted", ANSWER),
        (posts[1], "scripted", ANSWER),
    ]
    steps = [entry[2] for entry in records[1][0] if entry[0] == "step"]
    assert steps == [None, None, "Find the newest turns"]
    assert [entry[1] for entry in records[1][0] if entry[0] == "child"] == ["CompareWorkflow"]


# ------------------------------------------------------------------------------------------------ a long conversation


@needs_harness
@EVERY
async def test_a_long_conversation_starts_afresh_with_its_memory_in_every_pairing(
    pairing: str, harness: HarnessProcess, local_stage: Stage
) -> None:
    """On the development server, which advises a history of twenty events to start afresh."""
    records = []
    for where in (PYTHON, pairing):
        chat = local_stage.chat(OUTSIDE, where)
        harness.model.begin(say("Hello Sam."), say("Sam."), say("Still Sam."))
        await chat.ask("I am Sam")
        first = (await chat.workflow.describe()).run_id
        assert await chat.ask("Who am I?") == "Sam."

        async def afresh(chat: PairedChat = chat, first: str | None = first) -> bool:
            """Say whether the conversation goes on in a new run."""
            return (await chat.workflow.describe()).run_id != first

        await until(afresh)
        before = await local_stage.env.client.get_workflow_handle(chat.workflow.id, run_id=first).fetch_history()
        assert await chat.ask("Sure?") == "Still Sam."
        state = await chat.workflow.query("state")
        assert (state["posts"], len(state["log"])) == (3, 6)
        assert [message["role"] for message in harness.model.requests[2]["messages"]][-5:] == [
            "user",
            "assistant",
            "user",
            "assistant",
            "user",
        ]
        after = await chat.workflow.fetch_history()
        assert step_queues(after) == {chat.steps_queue or chat.queue}  # the new run has the memo of the old one
        records.append([told(before, chat), told(after, chat)])
    assert records[1] == records[0]
    carried = records[1][0][-1]
    assert carried[:2] == ("afresh", "ConversationWorkflow")
    assert (carried[2][0]["posts"], len(carried[2][0]["log"])) == (2, 4)


# ------------------------------------------------------------------------------------------------ from a terminal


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

    The SDK says once that the test server cannot take a worker's own heartbeats. And a worker that stops while a
    conversation waits for its next post drops that workflow from its memory, and sometimes logs the cancelled wait
    with its stack trace; the workflow goes on elsewhere. Neither is said by the worker's program.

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


async def started_with(client: Client, workflow_id: str, chat: str) -> tuple[Any, ...]:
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
    return first.workflow_type.name, _steady(given, chat), memo


@needs_harness
@BOTH
async def test_the_worker_and_the_start_program_say_what_pythons_say(
    view: str,
    harness: HarnessProcess,
    stage: Stage,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Both programs as a person starts them: on the task queue of their language, which neither is told."""
    env, there = stage.env, where_java_looks(harness)
    address, namespace = env.client.service_client.config.target_host, env.client.namespace
    text, second = "  Say   hello,\nplease ", ["--number", "2"] if view == INSIDE else []
    chats = {language: uuid.uuid4().hex[:10] for language in ("java", "python")}
    names = {
        language: [Post(chat, number, "").id if view == INSIDE else conversation_id(chat) for number in (1, 2)]
        for language, chat in chats.items()
    }
    for language in chats:  # what the programs start is ended with the test
        stage.runs += [env.client.get_workflow_handle(name) for name in names[language]]
    line = ["--view", view, "--chat", chats["java"]]
    async with java_program(env, "agent.Worker", **there) as worker:
        assert await said_until(worker, "polling task queue") == (
            f"worker a1 polling task queue '{agent_shared.TASK_QUEUE}-java' on {address} "
            f"(namespace {namespace}), 5 activities at a time. Ctrl-C kills it; SIGTERM drains it."
        )
        harness.model.begin(shell("echo hello"), say("Said."), say("Again."))
        async with java_program(env, "agent.Start", text, *line, **there) as program:
            printed = await said_to_the_end(program)
        async with java_program(env, "agent.Start", "And again", *line, *second, **there) as program:
            printed += await said_to_the_end(program)
        if view == INSIDE:  # the same post is not started twice
            async with java_program(env, "agent.Start", "And again", *line, *second, **there) as program:
                refused = await said_to_the_end(program)
            assert program.returncode and "WorkflowExecutionAlreadyStarted" in "".join(refused)
        worker.terminate()
        worked = ours_only(await said_to_the_end(worker))
    assert printed == [
        f"conversation {chats['java']}: {workflow_url(namespace, names['java'][0])}",
        "Said.",
        f"conversation {chats['java']}: {workflow_url(namespace, names['java'][1])}",
        "Again.",
    ]
    ending = ["worker a1: SIGTERM, finishing running steps (up to 30 s)", "worker a1 stopped cleanly"]
    assert worked[-2:] == ending, "\n".join(worked)

    line = ["--view", view, "--chat", chats["python"]]
    harness.model.begin(shell("echo hello"), say("Said."), say("Again."))
    queue = stage.queues["python"]
    lines = await in_python(start, env.client, queue, [text, *line], monkeypatch, capsys)
    lines += await in_python(start, env.client, queue, ["And again", *line, *second], monkeypatch, capsys)
    if view == INSIDE:
        with pytest.raises(WorkflowAlreadyStartedError):
            await in_python(start, env.client, queue, ["And again", *line, *second], monkeypatch, capsys)
    ours = [said.replace(chats["python"], chats["java"]) for said in lines]
    assert [said for said in ours if said in printed] == printed
    steps = [said for said in ours if said not in printed]
    assert steps == worked[:-2] and len(steps) == (6 if view == INSIDE else 4)  # a step says when it begins and ends
    for one, other in zip(names["java"], names["python"], strict=True):
        started = await started_with(env.client, one, chats["java"])
        assert started == await started_with(env.client, other, chats["python"])
    assert started[2] == {start.TITLE: "Say hello, please" if view == OUTSIDE else "And again"}


@needs_harness
async def test_the_start_program_tells_a_harness_what_it_missed_as_pythons_does(
    harness: HarnessProcess, local_stage: Stage, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The second post of a conversation whose first post another harness got.

    On the development server: the first post is put on record and ended without a worker, which the test server
    does not get over (see ``env``).
    """
    stage = local_stage
    env, records = stage.env, []
    for language in ("python", "java"):
        chat = uuid.uuid4().hex[:10]
        nobody = f"agent-nobody-{uuid.uuid4().hex[:8]}"  # no worker: the first post only has to be on record
        first = Post(chat, 1, "I am Sam", harness="codex")
        await (await env.client.start_workflow("PostWorkflow", first, id=first.id, task_queue=nobody)).terminate()
        stage.runs.append(env.client.get_workflow_handle(Post(chat, 2, "").id))
        harness.model.begin(say("You are Sam."))
        line = ["Who am I?", "--chat", chat, "--number", "2"]
        if language == "java":
            queue, there = stage.queues["java"], where_java_looks(harness)
            async with java_program(env, "agent.Start", *line, "--queue", queue, **there) as program:
                printed = await said_to_the_end(program)
        else:
            printed = await in_python(start, env.client, stage.queues["python"], line, monkeypatch, capsys)
        assert printed[-1] == "You are Sam."
        records.append([await started_with(env.client, Post(chat, 2, "").id, chat), harness.model.sent(0, "user")])
    assert records[1] == records[0]
    missed = "## The conversation so far\n\nThe person: I am Sam\n\n## The person's next message\n\n"
    assert records[1][0][1][0]["before"] == missed
    assert records[1][1][-1].endswith(missed + "Who am I?")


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


@needs_harness
async def test_the_schedule_program_switches_on_the_check_that_pythons_switches_on(
    harness: HarnessProcess, local_stage: Stage, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """On the development server, which has schedules. Each language has a schedule of its own: both can be on."""
    local, there = local_stage.env, where_java_looks(harness)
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
    assert told(await checks[0].fetch_history()) == told(await checks[1].fetch_history())


# ------------------------------------------------------------------------------------------------ stopped in mid-step


@needs_harness
@BOTH
@EVERY
async def test_a_post_can_be_stopped_while_a_tool_runs_in_every_pairing(
    pairing: str, view: str, harness: HarnessProcess, stage: Stage
) -> None:
    """The last tests of the file: the test server skips no time any more after a workflow ended in mid-step."""
    records = []
    for where in (PYTHON, pairing):
        chat = stage.chat(view, where)
        harness.model.begin(shell("sleep 60"), say("This is never said."))
        await chat.post("Sleep for a minute")
        await until(lambda: asyncio.sleep(0, len(harness.model.requests) == 1))
        await asyncio.sleep(0.5)
        await chat.stop()
        assert (await chat.answered())["kind"] == STOPPED
        harness.model.begin(say("Awake."))
        assert await chat.ask("Wake up") == "Awake."
        records.append(calm(await chat.record()))
    assert records[1] == records[0]


# ------------------------------------------------------------------------------------------------ the plain logic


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


RARE = "na\u00efve \u65e5\u672c\u8a9e \U0001f600 line\u2028break"
"""Text outside ASCII, with a character that Java keeps in two halves and one that only Python calls a line's end."""


def test_java_hands_a_conversation_over_as_python_does() -> None:
    log = [
        Entry("user", "I am Sam", 1),
        Entry("assistant", "Hello Sam.", 1),
        Entry("user", RARE, 2, harness="codex"),
        Entry("error", "the harness stopped", 2, harness="codex"),
        Entry("user", "Who am I?", 3, harness="cline"),
        Entry("stopped", "You stopped this answer.", 3, harness="cline"),
        Entry("assistant", "\U0001f600" * MOST_HANDED_OVER, 4, harness=OPENCODE_ID),
    ]
    cases: list[dict[str, Any]] = [
        {"log": [dataclasses.asdict(entry) for entry in log[:cut]], "harness": harness}
        for cut in range(len(log) + 1)
        for harness in ("", OPENCODE_ID, "codex", "cline", "antigravity")
    ]
    expected = [handed_over([Entry(**entry) for entry in case["log"]], case["harness"]) for case in cases]
    assert check("handed", cases) == expected
    assert len(set(expected)) > 6


def test_java_names_a_tool_call_as_python_does() -> None:
    commands = [{"command": "git", "args": ["status", 2]}, {"path": "notes.txt"}, "ls", 7, None, {"args": ["only"]}]
    given: list[Any] = [
        {"command": "shop stock laptop"},
        {"cmd": "shop order dock 10", "description": "Order"},
        {"commands": commands},
        {"CommandLine": "python3 primes.py"},
        {"path": "primes.py", "content": "print(2)"},
        {"Path": "/work/a b.txt"},
        {"files": ["one.txt", {"path": "two.txt"}]},
        {"command": "", "path": "", "query": RARE, "limit": 2.5, "deep": {"yes": True, "no": None}},
        {"command": ["shop", "recent"]},
        '{"command": "shop recent"}',
        '{"command": "shop recent"} and more',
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
    tools = ["shell", "bash", "exec_command", "run_shell_command", "write", "apply_patch", "read", "glob", "shop", RARE]
    cases: list[dict[str, Any]] = [{"name": name, "arguments": arguments} for name in tools for arguments in given]
    expected = []
    for case in cases:
        name, shown = plain(case["name"], case["arguments"])
        expected.append({"plain": [name, shown], "action": action_of(name, shown)})
    assert check("actions", cases) == expected
    assert len({answer["action"] for answer in expected}) > 6


def test_java_reads_a_turns_record_as_python_does() -> None:
    def tool(name: str, state: dict[str, Any], times: dict[str, Any] | None) -> dict[str, Any]:
        """Make a tool's entry in a message of the harness."""
        return {"type": "tool", "name": name, "state": state} | ({"time": times} if times is not None else {})

    long = "x" * (agent_activities.MAX_TOOL_TEXT - 2) + "\U0001f600" * 5
    first = {
        "content": [
            {"type": "text", "text": "Not the last message, so not the answer."},
            tool("bash", {"status": "completed", "input": {"command": long}, "content": [{"text": long}]}, None),
        ],
        "time": {"created": 1000, "firstToken": 1400, "completed": 1900, "streamed": 1800},
        "tokens": {"input": 100, "output": 7, "reasoning": 3, "cache": {"read": 11, "write": 5}},
        "model": {"id": "scripted", "providerID": "server"},
    }
    failed = {"status": "error", "input": {}, "error": {"message": RARE}, "content": [{"text": "half"}, "junk", {}]}
    second = {
        "content": [
            {"type": "text", "text": "  It is done.  "},
            tool("write", failed, {"ran": 2500, "completed": 2750}),
            tool("shop", {"status": "running", "input": None}, {"ran": 3000}),
            {"type": "reasoning", "text": "thinking"},
            {"type": "text", "text": RARE + "\n"},
        ],
        "time": {"created": 2000, "completed": 2600},
        "model": None,
    }
    third = {"content": [], "time": {"created": 3000}, "tokens": {}}
    asks = [
        {"id": "per_1", "resources": ["shop order dock 10", "x"], "action": "bash"},
        {"id": "per_2", "resources": [], "action": "edit"},
    ]
    cases: list[dict[str, Any]] = [
        {
            "report": {"status": "more", "context": "{}", "sent": [900, 1100, 1300, 1500, 2100], "asks": []},
            "messages": [first],
        },
        {"report": {"status": "asks", "context": RARE, "sent": [], "asks": asks}, "messages": [first, second]},
        {"report": {"status": "done", "context": "", "sent": [2000, 3000], "asks": []}, "messages": [second, third]},
        {"report": {"status": "done", "context": "", "sent": [1], "asks": []}, "messages": []},
    ]
    expected = [plainly(agent_activities._outcome(case["report"], case["messages"])) for case in cases]
    assert check("outcome", cases) == expected
    assert expected[0]["calls"][0] == {
        "model": "scripted",
        "began": 1.3,
        "first": 0.1,
        "seconds": 0.5,
        "tokens_in": 111,
        "tokens_out": 10,
    }


def context(*messages: dict[str, Any], **more: Any) -> str:
    """Write the request a model was sent, as the harness stores it.

    Args:
        *messages: The request's messages.
        **more: The rest of the request.

    Returns:
        The request as JSON.
    """
    return json.dumps({"model": "scripted", "messages": list(messages), **more}, ensure_ascii=False)


def test_java_takes_a_post_apart_as_python_does() -> None:
    def asks_for(*calls: tuple[str, str], content: Any = "") -> dict[str, Any]:
        """Make a model's message that asks for tools."""
        made = [
            {"id": f"call-{place}", "type": "function", "function": {"name": name, "arguments": arguments}}
            for place, (name, arguments) in enumerate(calls)
        ]
        return {"role": "assistant", "content": content, "tool_calls": made}

    unordered = (
        '{"description": "Look", "command": "shop stock laptop", "b": [2, 1.50], "a": {"z": 1, "y": "' + RARE + '"}}'
    )
    system, earlier = {"role": "system", "content": "Be brief."}, {"role": "user", "content": "An earlier post"}
    answered, user = {"role": "assistant", "content": "An earlier answer"}, {"role": "user", "content": "The post"}
    looked = asks_for(("shell", unordered), ("read", "not JSON"), content=[{"text": " I look. "}, {"type": "x"}])
    result = {"role": "tool", "tool_call_id": "call-0", "content": '{"in_stock": 14}'}
    again = asks_for(("write", '["a list"]'), content=None)
    calls = [
        {
            "model": "scripted",
            "began": float(place),
            "first": 0.25,
            "seconds": 0.5 + place,
            "tokens_in": 100 + place,
            "tokens_out": 7,
        }
        for place in range(3)
    ]
    whole = context(system, earlier, answered, user, looked, result, again, result, temperature=0.2, tools=[{"x": 1}])
    cases: list[dict[str, Any]] = [
        {
            "text": "The post",
            "outcome": {"status": "done", "context": whole, "response": "We have 14.", "calls": calls},
        },
        {"text": "The post", "outcome": {"status": "more", "context": whole, "response": "", "calls": calls}},
        {
            "text": RARE * 40,
            "outcome": {"status": "done", "context": whole, "response": RARE * 2000, "calls": calls[:2]},
        },
        {"text": "", "outcome": {"status": "done", "context": context(system, user), "response": "Yes."}},
        {"text": "", "outcome": {"status": "done", "context": context(system), "response": "No user at all."}},
        {"text": "No context", "outcome": {"status": "done", "context": "", "response": "Nothing to take apart."}},
    ]
    expected = []
    for case in cases:
        outcome = value_to_type(Outcome, case["outcome"])
        post = PostRecord("post-1-1", 1, case["text"], activities=[Activity("", "", 0.0, outcome=outcome)])
        found = []
        for turn in turns(post):
            facts = rerun._facts(turn, TurnRef("post-1-1", 1, turn.number), post.text)
            found.append(
                {
                    "number": turn.number,
                    "request": turn.request,
                    "text": turn.said.text,
                    "action": turn.said.action,
                    "shown": turn.said.shown,
                    "full": turn.said.full,
                    "call": plainly(turn.call) if turn.call else None,
                    "facts": plainly(facts),
                }
            )
        expected.append(found)
    assert check("turns", cases) == expected
    assert [len(found) for found in expected] == [3, 2, 3, 1, 1, 0]
    assert (
        expected[0][0]["full"].startswith('shell {"a": {"y": "na\\u00efve')
        and "description" not in expected[0][0]["full"]
    )


def test_java_compares_two_choices_as_python_does() -> None:
    stock = {"name": "shell", "arguments": '{"command": "shop stock laptop", "description": "Look"}'}
    same = {"name": "shell", "arguments": '{"description": "Another reason", "command": "shop stock laptop"}'}
    other = {"name": "shell", "arguments": '{"command": "shop stock dock"}'}
    order = {"name": "shell", "arguments": '{"command": "shop order dock 10"}'}
    choices = [
        {"text": "We have 14.", "tools": []},
        {"text": "We have 12.", "tools": []},
        {"text": "", "tools": []},
        {"text": "I look.", "tools": [stock]},
        {"text": "", "tools": [same]},
        {"text": "", "tools": [other]},
        {"text": "", "tools": [stock, order]},
        {"text": RARE * 500, "tools": [{"name": "write", "arguments": json.dumps({"path": RARE * 200})}]},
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
    assert "under 20%" in expected[2]["choice"]["why"]


def test_java_reads_a_models_answer_as_python_does() -> None:
    def event(piece: Any) -> str:
        """Write one event of a stream."""
        return "data: " + json.dumps(piece)

    def delta(**said: Any) -> str:
        """Write one piece of an answer."""
        return event({"choices": [{"index": 0, "delta": said}]})

    call = {"index": 1, "id": "call-1", "function": {"name": "shell", "arguments": '{"comm'}}
    more = {"index": 1, "id": "ignored", "function": {"arguments": 'and": "ls"}'}}
    whole = {"id": "call-9", "function": {"name": "read", "arguments": "{}"}}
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
                event(
                    {
                        "choices": [],
                        "usage": {
                            "prompt_tokens": 100,
                            "completion_tokens": 7,
                            "prompt_tokens_details": {"cached_tokens": 64},
                        },
                    }
                ),
                "data: [DONE]",
                "data:[DONE]",
            ]
        },
        {
            "lines": [
                event({"error": {"message": "overloaded", "code": 529}}),
                event({"error": {"code": 1, "x": [True]}}),
                event({"error": "plain"}),
                event({"usage": {"prompt_tokens": None}}),
                event({"choices": None}),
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


def test_java_refuses_a_record_that_is_too_large_as_python_does() -> None:
    empty = len(DataConverter.default.payload_converter.to_payloads([Outcome("done", "")])[0].data)
    room = agent_activities.MOST_STORED - empty - 30  # so much text fits, to within what Temporal adds to a value
    cases: list[dict[str, Any]] = [
        {"piece": "x", "times": 1000},
        *({"piece": "x", "times": room + more} for more in range(0, 40, 3)),
        {"piece": "\u00e9", "times": 349_000},
        {"piece": "\u00e9", "times": 350_000},
        {"piece": "\U0001f600", "times": 175_000},
        {"piece": "x", "times": 5_000_000},
    ]
    expected = []
    for case in cases:
        try:
            agent_activities.fits(Outcome("done", case["piece"] * case["times"]))
            expected.append("")
        except ApplicationError as refused:
            expected.append(f"{refused.type}, {str(refused.non_retryable).lower()}: {refused.message}")
    assert check("fits", cases) == expected
    assert expected[0] == expected[-4] == ""  # the smaller one of the two in another script fits
    assert all(refused.startswith("TooLargeToStore, true: this turn's record is 2.0 MB") for refused in expected[-3:-1])
    assert "" in expected[1:15] and any(expected[1:15])  # the line is crossed in between, at the same length


def test_java_makes_the_same_title() -> None:
    cases: list[dict[str, Any]] = [
        {"text": text} for text in ("  Hello\n  world\t! ", RARE * 30, "", "\u00a0 \u2003x\x1fy", "a" * 101)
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
        "GROQ_MODELS=openai/gpt-oss-120b, qwen/qwen3:free as Qwen",
        "GEMINI_API_KEY=gemini-secret  # a comment",
        "GEMINI_MODELS=gemini-flash-lite-latest as Flash-Lite",
        "MISTRAL_MODELS=never-listed",
        "AGENT_MODEL=groq/qwen/qwen3:free",
    ]
    through = next((provider for provider in models.providers() if provider.through_library), None)
    if through is not None:  # Cline's library is here: a provider that only it knows
        entry = through.known["models"][0]["id"]
        lines += [f"{through.name_of('API_KEY')}=library-secret", f"{through.name_of('MODELS')}={entry} as Through"]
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
            "settings": [library.field_setting(*field) for field in fields],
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
        "groq/openai/gpt-oss-120b",
        "groq/qwen/qwen3:free",
    ]
    assert models.default()["why"] == "AGENT_MODEL in .env names it."
    # Java chooses, and Python reads the choice; then Python chooses, and Java reads it.
    (chosen,) = check("models", [case | {"find": "nobody", "choose": "small"}], **there)
    assert chosen["found"] == "LookupError: there is no model nobody"
    assert chosen["default_now"] == models.default() == {"model": "small", "why": "It is faster.", "at": 1.5}
    assert json.loads((state / "default-model.json").read_text()) == chosen["chosen"]
    models.choose("plain", RARE, 1766000000.25)
    monkeypatch.setenv("AGENT_CHECK_MODELS", "plain, groq/openai/gpt-oss-120b")
    (read,) = check("models", [case | {"find": "small"}], **there, AGENT_CHECK_MODELS="plain, groq/openai/gpt-oss-120b")
    assert read == plainly(expected("small"))
    assert (read["default"]["model"], read["checked"]) == ("plain", ["plain", "groq/openai/gpt-oss-120b"])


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
    for name, workflow in (("post", "PostWorkflow"), ("conversation", "ConversationWorkflow")):
        path = ROOT / "tests" / "histories" / f"agent-{name}-1.0.0.json"
        cases.append({"history": str(path), "workflow": workflow})
        events = json.loads(path.read_text())["events"]
        firsts.append(next(event for event in events if set(event) & set(named)))
    address = env.client.service_client.config.target_host
    there = {"TEMPORAL_ADDRESS": address, "TEMPORAL_NAMESPACE": env.client.namespace}
    for reason, event in zip(check("replay", cases, **there), firsts, strict=True):
        (kind,) = set(event) & set(named)
        recorded = event[kind][named[kind]]
        assert f"Failure handling event {event['eventId']} of type '{event['eventType']}'" in reason
        assert f"on check {named[kind]} with an expected value '" in reason
        assert f"and an actual value '{recorded}'" in reason and recorded == "1"
    kinds = [event["eventType"] for event in firsts]
    assert kinds == ["EVENT_TYPE_ACTIVITY_TASK_SCHEDULED", "EVENT_TYPE_TIMER_STARTED"]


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
            MOST_HANDED_OVER,
            agent_activities.MAX_TOOL_TEXT,
            agent_activities.MOST_STORED,
            ENOUGH,
            MOST_KEPT,
            start.TITLE_LENGTH,
        ],
        "shares": [CONFIDENCE, FASTER, STREAMED],
        "texts": [
            STOPPED,
            STOPPED_TEXT,
            DECLINED,
            OPENCODE_ID,
            PERSON,
            STOP,
            ANSWER,
            "harness",
            "server",
            "/work",
            start.TITLE,
            models.CALLED,
        ],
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
