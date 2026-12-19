"""The batch of statements in Java, against the one in Python: the same statements must go the same way.

A batch is a parent workflow and one child workflow for each statement, and a child runs where its parent runs, so in
its parent's language. Each test runs three times: the workflows and the steps in Java; the workflows in Java with the
steps in Python; and the workflows in Python with the steps in Java. The fourth pairing, all in Python, is
``tests/test_platform.py``. The statement that cannot be rendered is a scripted step, so it runs in Python, under the
workflows of each language.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import os
import re
import sys
import uuid
from collections.abc import AsyncIterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from temporalio import activity
from temporalio.api.enums.v1 import ParentClosePolicy, WorkflowIdReusePolicy
from temporalio.client import Client, WorkflowFailureError, WorkflowHandle, WorkflowHistory
from temporalio.exceptions import ApplicationError, CancelledError, FailureError
from temporalio.service import RPCError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from batch import activities, shared
from batch.activities import mailbox, render_statement, send_statement
from batch.shared import BatchRequest, Statement
from batch.workflows import BatchWorkflow, StatementWorkflow

from .languages import (
    ROOT,
    asked,
    java_missing,
    java_program,
    java_worker,
    own_server,
    said_to_the_end,
    steps_on,
)

FAST = 0.01  # seconds per step
SLOW = 3.0  # seconds per step: long enough to cancel a batch while its first statements are being rendered

RULES = ((10.01, 3.0), (1.0, 2.0, 10.0))
"""What a fast step is asked for with: its two timeouts, and the three numbers of its retry rule."""

STARTED = "start_child_workflow_execution_initiated_event_attributes"
BEGAN = "child_workflow_execution_started_event_attributes"
ASKED_TO_STOP = "request_cancel_external_workflow_execution_initiated_event_attributes"
ENDED = {
    "child_workflow_execution_completed_event_attributes": "sent",
    "child_workflow_execution_failed_event_attributes": "failed",
    "child_workflow_execution_canceled_event_attributes": "cancelled",
    "child_workflow_execution_terminated_event_attributes": "terminated",
    "child_workflow_execution_timed_out_event_attributes": "timed out",
    "start_child_workflow_execution_failed_event_attributes": "not started",
}
"""How a statement can end for its batch, by the event that says so in the batch's history."""


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone, in place of the session's (see ``own_server``), that does not skip time.

    Left to skip by itself while a result is awaited, the server's clock often ends ten years further on than the run
    needed, and a Java worker takes no more steps once the server's clock is 292 years ahead of its own. Nothing in
    this file waits for a timer, so the clock is left alone.
    """
    async with own_server() as environment:
        with environment.auto_time_skipping_disabled():
            yield environment


@pytest.fixture(scope="module")
def mail(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The folder of the pretend mail service that the Java worker and the Python steps of this file share."""
    return tmp_path_factory.mktemp("batch")


@pytest.fixture(scope="module")
async def java(env: WorkflowEnvironment, mail: Path) -> AsyncIterator[str]:
    """Run the batch worker in Java for the tests of this file; yields its task queue."""
    if missing := java_missing():
        pytest.skip(missing)
    async with java_worker(env, "batch.Worker", "--slots", "8", BATCH_STATE=str(mail)) as queue:
        yield queue


@pytest.fixture(autouse=True)
def one_mailbox(state_dir: Path, mail: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Point the Python steps at the mail service that the Java worker uses."""
    monkeypatch.setattr(shared, "MAILBOX", mail / "mailbox.json")


@dataclass(frozen=True)
class Batches:
    """Where batches are started in one pairing of languages.

    Attributes:
        client: The connection to the test's Temporal Service.
        queue: The task queue of the worker whose language runs the workflows.
        steps: The task queue of the worker whose language runs the steps, where it is another.
    """

    client: Client
    queue: str
    steps: str | None

    async def start(self, request: BatchRequest) -> WorkflowHandle[Any, Any]:
        """Start a batch.

        Args:
            request: The batch.

        Returns:
            The batch's handle.
        """
        return await self.client.start_workflow(
            "BatchWorkflow", request, id=request.batch_id, task_queue=self.queue, memo=steps_on(self.steps)
        )

    async def send(self, statement: Statement) -> WorkflowHandle[Any, str]:
        """Send one statement as a workflow of its own, and wait until it has ended.

        Args:
            statement: The statement.

        Returns:
            The statement's handle.
        """
        handle = await self.client.start_workflow(
            "StatementWorkflow",
            statement,
            id=f"statement-alone-{uuid.uuid4().hex[:8]}",
            task_queue=self.queue,
            memo=steps_on(self.steps),
            result_type=str,
        )
        await handle.result()
        return handle

    def statement(self, request: BatchRequest, number: int) -> WorkflowHandle[Any, Any]:
        """Find the workflow of one statement of a batch.

        Args:
            request: The batch.
            number: The statement's number in it.

        Returns:
            The statement's handle.
        """
        return self.client.get_workflow_handle(f"statement-{request.batch_id.removeprefix('batch-')}-{number}")


PAIRINGS = [("java", "java"), ("java", "python"), ("python", "java")]
"""Which language runs the workflows, and which runs the steps."""


@pytest.fixture(params=PAIRINGS, ids=lambda pairing: f"{pairing[0]} workflows, {pairing[1]} steps")
def batches(request: pytest.FixtureRequest, env: WorkflowEnvironment, java: str, batch_worker: str) -> Batches:
    """One pairing of languages for a test."""
    queues = {"java": java, "python": batch_worker}
    workflows, steps = (queues[language] for language in request.param)
    return Batches(env.client, workflows, None if steps == workflows else steps)


@pytest.fixture
def python(env: WorkflowEnvironment, batch_worker: str) -> Batches:
    """The workflows and the steps in Python, to compare a pairing with."""
    return Batches(env.client, batch_worker, None)


def _request(count: int, at_once: int, step_seconds: float = FAST) -> BatchRequest:
    """Make a batch with an id of its own."""
    return BatchRequest(f"batch-{uuid.uuid4().hex[:8]}", count, at_once, step_seconds)


def _values(payloads: Any) -> list[Any]:
    """Read what payloads hold."""
    return [json.loads(payload.data) for payload in payloads.payloads]


def family(history: WorkflowHistory) -> list[tuple[Any, ...]]:
    """List what a batch did about its statements, in the order of its history.

    Args:
        history: A batch's history.

    Returns:
        One entry for each statement the batch started, with everything it asked for but the task queue and the
        memo; one for each statement that ended, with how; and one for each it asked to stop.
    """
    said: list[tuple[Any, ...]] = []
    for event in history.events:
        kind = event.WhichOneof("attributes")
        if kind == STARTED:
            child = event.start_child_workflow_execution_initiated_event_attributes
            times = tuple(
                limit.ToTimedelta().total_seconds()
                for limit in (child.workflow_execution_timeout, child.workflow_run_timeout, child.workflow_task_timeout)
            )
            rules = (
                ParentClosePolicy.Name(child.parent_close_policy),
                WorkflowIdReusePolicy.Name(child.workflow_id_reuse_policy),
                child.cron_schedule,
                child.HasField("retry_policy"),
            )
            said.append(("start", child.workflow_id, child.workflow_type.name, _values(child.input), times, rules))
        elif kind == "child_workflow_execution_completed_event_attributes":
            done = event.child_workflow_execution_completed_event_attributes
            said.append(("sent", done.workflow_execution.workflow_id, _values(done.result)))
        elif kind == "child_workflow_execution_failed_event_attributes":
            failed = event.child_workflow_execution_failed_event_attributes
            why = (failed.failure.message, failed.failure.cause.message)
            said.append(("failed", failed.workflow_execution.workflow_id, *why))
        elif kind == "start_child_workflow_execution_failed_event_attributes":
            said.append(("not started", event.start_child_workflow_execution_failed_event_attributes.workflow_id))
        elif kind in ENDED:
            said.append((ENDED[kind], getattr(event, kind).workflow_execution.workflow_id))
        elif kind == ASKED_TO_STOP:
            asks = event.request_cancel_external_workflow_execution_initiated_event_attributes
            said.append(("stop", asks.workflow_execution.workflow_id, asks.child_workflow_only))
    return said


def starts(history: WorkflowHistory) -> list[tuple[Any, ...]]:
    """List the statements a batch started, in the order it started them.

    Args:
        history: A batch's history.

    Returns:
        The entries of ``family`` that are starts.
    """
    return [entry for entry in family(history) if entry[0] == "start"]


def ends(history: WorkflowHistory) -> list[tuple[Any, ...]]:
    """List how the statements of a batch ended. Statements that are open together end in any order, so it is sorted.

    Args:
        history: A batch's history.

    Returns:
        The entries of ``family`` that are ends.
    """
    return sorted(entry for entry in family(history) if entry[0] in ENDED.values())


def most_open(history: WorkflowHistory) -> int:
    """Count how many statements a batch had open at the same time, at most.

    Args:
        history: A batch's history.

    Returns:
        The largest number of statements that were started and had not ended.
    """
    most = now = 0
    for entry in family(history):
        now += 1 if entry[0] == "start" else -1 if entry[0] in ENDED.values() else 0
        most = max(most, now)
    return most


def where(history: WorkflowHistory) -> set[tuple[str, str | None]]:
    """Say where the statements of a batch were started, and where each was told to ask for its steps.

    Args:
        history: A batch's history.

    Returns:
        Each pair that occurs of a statement's task queue and the task queue its memo names for its steps.
    """
    found = set()
    for event in history.events:
        if event.WhichOneof("attributes") == STARTED:
            child = event.start_child_workflow_execution_initiated_event_attributes
            steps = child.memo.fields.get("steps_queue")
            found.add((child.task_queue.name, json.loads(steps.data) if steps else None))
    return found


def same(said: Any, request: BatchRequest) -> Any:
    """Take a batch's own id out of what its histories said, so that two batches can be compared.

    Args:
        said: What was read from the histories of a batch and of its statements.
        request: The batch.

    Returns:
        The same, with ``*`` where the batch's id was.
    """
    return json.loads(json.dumps(said).replace(request.batch_id.removeprefix("batch-"), "*"))


async def how_it_ended(handle: WorkflowHandle[Any, Any]) -> str:
    """Wait until a run has closed, and read how.

    Args:
        handle: The run.

    Returns:
        The run's status, for example ``CANCELED``.
    """
    for _ in range(400):
        status = (await handle.describe()).status
        assert status is not None
        if status.name != "RUNNING":
            return status.name
        await asyncio.sleep(0.05)
    raise AssertionError(f"{handle.id} never closed")


async def until_open(side: Batches, request: BatchRequest, count: int) -> None:
    """Wait until a batch knows that this many of its statements began, and each of them is at its first step.

    Args:
        side: Where the batch runs.
        request: The batch.
        count: How many statements must be open.
    """
    batch = side.client.get_workflow_handle(request.batch_id)
    for _ in range(400):
        kinds: list[str | None] = [event.WhichOneof("attributes") for event in (await batch.fetch_history()).events]
        if kinds.count(BEGAN) == count and kinds[-1] == "workflow_task_completed_event_attributes":
            pending = [await side.statement(request, number).describe() for number in range(1, count + 1)]
            if all(statement.raw_description.pending_activities for statement in pending):
                return
        await asyncio.sleep(0.05)
    raise AssertionError(f"{request.batch_id} never had {count} statements open")


async def test_a_batch_sends_every_statement_once_as_in_python(batches: Batches, python: Batches) -> None:
    runs = []
    for side in (python, batches):
        request = _request(count=30, at_once=10)
        handle = await side.start(request)
        assert await handle.result() == {"sent": 30, "failed": 0, "failed_numbers": []}
        assert mailbox(request.batch_id) == {"requests": 30, "sent": 30}
        assert await handle.query("progress") == {"started": 30, "done": 30, "sent": 30, "failed": 0, "total": 30}
        assert await handle.query("stage") == "30 of 30 statements sent"
        history = await handle.fetch_history()
        assert where(history) == {(side.queue, side.steps)}, "a statement runs where its batch runs"
        assert most_open(history) == 10, "the limit is kept, and used"
        statements = [asked(await side.statement(request, number).fetch_history()) for number in (1, 30)]
        runs.append(same((asked(history), starts(history), ends(history), statements), request))
    assert runs[1] == runs[0]
    assert [entry[1] for entry in runs[0][1]] == [f"statement-*-{number}" for number in range(1, 31)]
    assert [entry[:3] for entry in runs[0][3][0] if entry[0] == "step"] == [
        ["step", "render_statement", "Render"],
        ["step", "send_statement", "Send"],
    ]


async def test_with_room_for_one_each_statement_waits_for_the_one_before_it(batches: Batches, python: Batches) -> None:
    runs = []
    for side in (python, batches):
        request = _request(count=5, at_once=1)
        handle = await side.start(request)
        assert await handle.result() == {"sent": 5, "failed": 0, "failed_numbers": []}
        history = await handle.fetch_history()
        assert most_open(history) == 1
        runs.append(same(family(history), request))
    assert runs[1] == runs[0]
    assert [entry[:2] for entry in runs[0]] == [
        [what, f"statement-*-{number}"] for number in range(1, 6) for what in ("start", "sent")
    ]


@pytest.mark.parametrize("workflows", ["python", "java"])
async def test_one_poisoned_statement_fails_alone_and_the_batch_finishes(
    env: WorkflowEnvironment, java: str, batch_worker: str, workflows: str
) -> None:
    @activity.defn(name="render_statement")
    def poisoned(statement: Statement) -> str:
        """Render every statement but number 7, whose data can never be rendered."""
        if statement.number == 7:
            raise ApplicationError("statement 7 has no customer", non_retryable=True)
        return render_statement(statement)

    side = Batches(env.client, {"python": batch_worker, "java": java}[workflows], f"poisoned-{uuid.uuid4().hex[:8]}")
    assert side.steps is not None
    request = _request(count=20, at_once=5)
    with ThreadPoolExecutor(max_workers=8) as pool:
        async with Worker(
            env.client, task_queue=side.steps, activities=[poisoned, send_statement], activity_executor=pool
        ):
            handle = await side.start(request)
            assert await handle.result() == {"sent": 19, "failed": 1, "failed_numbers": [7]}
    assert mailbox(request.batch_id) == {"requests": 19, "sent": 19}
    assert await handle.query("progress") == {"started": 20, "done": 20, "sent": 19, "failed": 1, "total": 20}
    assert await handle.query("stage") == "19 of 20 statements sent, 1 failed"
    history = await handle.fetch_history()
    assert most_open(history) == 5
    failed = [entry for entry in same(ends(history), request) if entry[0] != "sent"]
    assert failed == [["failed", "statement-*-7", "Activity task failed", "statement 7 has no customer"]]
    seventh = await side.statement(request, 7).fetch_history()
    assert await how_it_ended(side.statement(request, 7)) == "FAILED"
    assert [entry for entry in asked(seventh) if entry[0] != "tries"] == [
        ("step", "render_statement", "Render", [dataclasses.asdict(Statement(request.batch_id, 7, FAST))], *RULES),
        ("failed", "Activity task failed", ""),
    ]


async def test_a_repeated_request_sends_nothing_whichever_language_asks(batches: Batches, python: Batches) -> None:
    statement = Statement(f"batch-{uuid.uuid4().hex[:8]}", 7, FAST)
    first = await python.send(statement)
    again = await batches.send(statement)  # the mail service has the document that Python sent
    once_more = await python.send(statement)
    assert [await handle.result() for handle in (first, again, once_more)] == ["sent", "already sent", "already sent"]
    assert mailbox(statement.batch_id) == {"requests": 3, "sent": 1}
    assert asked(await again.fetch_history()) == asked(await once_more.fetch_history())

    other = Statement(f"batch-{uuid.uuid4().hex[:8]}", 7, FAST)
    assert await (await batches.send(other)).result() == "sent"
    assert await (await python.send(other)).result() == "already sent"
    assert mailbox(other.batch_id) == {"requests": 2, "sent": 1}


async def test_both_languages_write_one_mailbox_and_neither_loses_a_statement(
    batches: Batches, python: Batches
) -> None:
    ours, theirs = _request(count=40, at_once=20), _request(count=40, at_once=20)
    handles = [await python.start(ours), await batches.start(theirs)]
    for handle in handles:
        assert await handle.result() == {"sent": 40, "failed": 0, "failed_numbers": []}
    for request in (ours, theirs):
        assert mailbox(request.batch_id) == {"requests": 40, "sent": 40}


async def test_a_cancelled_batch_asks_its_open_statements_to_stop_and_starts_no_more(
    batches: Batches, python: Batches
) -> None:
    runs = []
    for side in (python, batches):
        request = _request(count=6, at_once=2, step_seconds=SLOW)
        handle = await side.start(request)
        await until_open(side, request, 2)
        await handle.cancel()
        with pytest.raises(WorkflowFailureError) as ended:
            await handle.result()
        assert isinstance(ended.value.cause, CancelledError)
        assert await how_it_ended(handle) == "CANCELED"
        open_ones = [side.statement(request, number) for number in (1, 2)]
        assert [await how_it_ended(statement) for statement in open_ones] == ["CANCELED", "CANCELED"]
        with pytest.raises(RPCError):
            await side.statement(request, 3).describe()  # it was never started
        assert mailbox(request.batch_id) == {"requests": 0, "sent": 0}
        # Statements were still waiting for room, so the batch ended at once, before it heard how the two ended.
        assert await handle.query("progress") == {"started": 2, "done": 0, "sent": 0, "failed": 0, "total": 6}
        history = await handle.fetch_history()
        stopped = [asked(await statement.fetch_history()) for statement in open_ones]
        runs.append(
            same((asked(history), [entry for entry in family(history) if entry[0] != "sent"], stopped), request)
        )
    assert runs[1] == runs[0]
    assert [entry[:2] for entry in runs[0][1]] == [
        ["start", "statement-*-1"],
        ["start", "statement-*-2"],
        ["stop", "statement-*-1"],
        ["stop", "statement-*-2"],
    ]
    assert runs[0][2][0][-1] == ["cancelled"]


async def test_a_batch_cancelled_with_every_statement_open_waits_until_each_has_ended(
    batches: Batches, python: Batches
) -> None:
    runs = []
    for side in (python, batches):
        request = _request(count=3, at_once=3, step_seconds=SLOW)
        handle = await side.start(request)
        await until_open(side, request, 3)
        await handle.cancel()
        with pytest.raises(WorkflowFailureError) as ended:
            await handle.result()
        assert isinstance(ended.value.cause, CancelledError)
        # No statement was waiting for room, so the batch waited for the three it asked to stop, and counted them.
        described = [await side.statement(request, number).describe() for number in (1, 2, 3)]
        assert [statement.status.name for statement in described if statement.status] == ["CANCELED"] * 3
        assert await how_it_ended(handle) == "CANCELED"
        assert await handle.query("progress") == {"started": 3, "done": 3, "sent": 0, "failed": 3, "total": 3}
        assert await handle.query("stage") == "0 of 3 statements sent, 3 failed"
        assert mailbox(request.batch_id) == {"requests": 0, "sent": 0}
        history = await handle.fetch_history()
        asks = [entry for entry in family(history) if entry[0] in ("start", "stop")]
        runs.append(same((asked(history), asks, ends(history)), request))
    assert runs[1] == runs[0]
    assert runs[0][2] == [["cancelled", f"statement-*-{number}"] for number in (1, 2, 3)]


async def test_a_statement_whose_id_is_in_use_ends_the_batch_in_the_same_words(
    env: WorkflowEnvironment, batches: Batches, python: Batches
) -> None:
    runs = []
    for side in (python, batches):
        request = _request(count=4, at_once=2)
        # A run that has the second statement's id, on a task queue that no worker takes work from.
        taken = await env.client.start_workflow(
            "StatementWorkflow",
            Statement(request.batch_id, 2, FAST),
            id=side.statement(request, 2).id,
            task_queue="idle",
        )
        try:
            handle = await side.start(request)
            with pytest.raises(WorkflowFailureError) as ended:
                await handle.result()
            assert isinstance(ended.value.cause, FailureError)
            assert ended.value.cause.message == "Workflow execution already started"
            assert await how_it_ended(handle) == "FAILED"
        finally:
            await taken.terminate()
        # The statement that waited for room took it in the task in which the batch failed, in both languages.
        assert await handle.query("progress") == {"started": 3, "done": 0, "sent": 0, "failed": 0, "total": 4}
        for number in (1, 3):
            assert await how_it_ended(side.statement(request, number)) in ("COMPLETED", "TERMINATED")
        history = await handle.fetch_history()
        runs.append(same((asked(history), [entry for entry in family(history) if entry[0] != "sent"]), request))
    assert runs[1] == runs[0]
    assert runs[0][0] == [["failed", "Workflow execution already started", ""]]
    assert [entry[:2] for entry in runs[0][1]] == [
        ["start", "statement-*-1"],
        ["start", "statement-*-2"],
        ["not started", "statement-*-2"],
        ["start", "statement-*-3"],
    ]


def _whenever(lines: list[str]) -> list[str]:
    """Write each batch id in what a start program printed as ``batch-<time>``, whatever the time was.

    Args:
        lines: What the program printed.

    Returns:
        The same lines without the time.
    """
    return [re.sub(r"batch-\d{6}\b", "batch-<time>", line) for line in lines]


async def _python_said(env: WorkflowEnvironment, *options: str) -> list[str]:
    """Run Python's start program against the test's Temporal Service and return the lines it printed.

    Args:
        env: The test's Temporal Service.
        options: The options of its command line.

    Returns:
        The lines.
    """
    address = env.client.service_client.config.target_host
    settings = {"TEMPORAL_ADDRESS": address, "TEMPORAL_NAMESPACE": env.client.namespace}
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "batch.start",
        *options,
        env={**os.environ, **settings},
        cwd=ROOT,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    out, _ = await asyncio.wait_for(process.communicate(), 120)
    assert process.returncode == 0
    return out.decode().splitlines()


async def test_the_start_program_prints_what_pythons_prints(env: WorkflowEnvironment, java: str) -> None:
    with ThreadPoolExecutor(max_workers=8) as pool:
        async with Worker(
            env.client,
            task_queue=shared.TASK_QUEUE,  # the queue that Python's start program names
            workflows=[BatchWorkflow, StatementWorkflow],
            activities=activities.ALL,
            activity_executor=pool,
        ):
            ours = _whenever(await _python_said(env, "--count", "6", "--at-once", "3"))
    async with java_program(env, "batch.Start", "--count", "6", "--at-once", "3", "--queue", java) as program:
        theirs = _whenever(await said_to_the_end(program))
        assert program.returncode == 0
    assert theirs == ours
    assert ours == [
        "started batch-<time>: http://localhost:8233/namespaces/default/workflows/batch-<time>",
        "{'failed': 0, 'failed_numbers': [], 'sent': 6}",
    ]
