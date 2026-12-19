"""The busy queues' workflows and steps in Java, against those in Python: a job and a price must go the same way.

Each test runs three times: the workflow and its step in Java; the workflow in Java with the step in Python; and the
workflow in Python with the step in Java. The fourth pairing, all in Python, is ``tests/test_distributed.py``; here it
is what the others are compared with. The partner that is asked for prices is the stand-in service itself
(``services/partner.py``), on a socket file of this file's own, so the Java step sends it a real request.

Whose turn it is in a queue, and how many tasks a second a queue gives out, is the Temporal Service's work and the
same for every language. The test server keeps a job's fairness key and does not act on it, and it does not know the
request that sets a queue's limit, so what is tested here is what the two languages hand the service.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import shutil
import threading
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import pytest
import uvicorn
from temporalio import activity
from temporalio.api.failure.v1 import Failure
from temporalio.client import Client, WorkflowExecutionStatus, WorkflowHandle, WorkflowHistory
from temporalio.common import Priority
from temporalio.exceptions import ApplicationError
from temporalio.service import RPCError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

from busy import workflow
from busy.shared import QUEUES, Job, Quote
from busy.worker import PARTS
from services import partner as partner_service

from .languages import asked, java_classpath, java_missing, java_worker, own_server, steps_on

needs_java = pytest.mark.skipif(bool(java_missing()), reason=java_missing())

PAIRINGS = [("java", "java"), ("java", "python"), ("python", "java")]
"""Which language runs the workflow, and which runs its step."""

TOO_MANY = ("the partner has too many requests", "TooMany", 1.0)
"""The failure of a step that the partner refused: its message, its type, and the seconds until its next attempt."""


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone, in place of the session's (see ``own_server``)."""
    async with own_server() as environment:
        yield environment


@pytest.fixture(scope="module")
def socket(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The socket file on which this file's partner listens, for the steps of both languages."""
    return tmp_path_factory.mktemp("busy") / "partner.sock"


class Partner:
    """The partner's service on a socket file, for as long as the block runs. A new one has seen nobody."""

    def __init__(self, socket: Path) -> None:
        """Make the service, not listening yet.

        Args:
            socket: The socket file to listen on.
        """
        self.socket = socket
        config = uvicorn.Config(partner_service.build(), uds=str(socket), log_level="warning")
        self._server = uvicorn.Server(config)
        self._thread = threading.Thread(target=self._server.run, daemon=True)

    async def __aenter__(self) -> Partner:
        """Start the service and wait until it listens.

        Returns:
            The service, to ask what it has seen.
        """
        self.socket.unlink(missing_ok=True)  # as ``python -m services`` does with what a stopped one left behind
        self._thread.start()
        while not self._server.started:
            await asyncio.sleep(0.01)
        return self

    async def __aexit__(self, *error: object) -> None:
        """Stop the service and take its socket file away.

        Args:
            error: What ended the block, if anything did; it is passed on.
        """
        self._server.should_exit = True
        await asyncio.to_thread(self._thread.join)
        self.socket.unlink(missing_ok=True)

    async def seen(self) -> dict[str, int]:
        """Ask the service how many requests it has answered and refused.

        Returns:
            The two counts, under ``answered`` and ``refused``.
        """
        transport = httpx.AsyncHTTPTransport(uds=str(self.socket))
        async with httpx.AsyncClient(transport=transport, base_url="http://partner") as http:
            counts: dict[str, int] = (await http.get("/seen")).raise_for_status().json()
        return counts


@pytest.fixture
async def partner(socket: Path) -> AsyncIterator[Partner]:
    """A partner of one test's own, which has answered nobody yet."""
    async with Partner(socket) as service:
        yield service


@pytest.fixture(autouse=True)
def one_partner(socket: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Point the Python step at the partner that the Java worker asks."""
    monkeypatch.setattr(workflow, "PARTNER", str(socket))


@pytest.fixture(scope="module")
async def java_jobs(env: WorkflowEnvironment) -> AsyncIterator[str]:
    """Run the worker for jobs in Java for the tests of this file; yields its task queue."""
    if missing := java_missing():
        pytest.skip(missing)
    async with java_worker(env, "busy.Worker", "--part", "jobs", "--slots", "8") as queue:
        yield queue


@pytest.fixture(scope="module")
async def java_quotes(env: WorkflowEnvironment, socket: Path) -> AsyncIterator[str]:
    """Run the worker for prices in Java for the tests of this file; yields its task queue."""
    if missing := java_missing():
        pytest.skip(missing)
    async with java_worker(env, "busy.Worker", "--part", "quotes", "--slots", "8", BUSY_PARTNER=str(socket)) as queue:
        yield queue


@pytest.fixture
async def jobs_worker(env: WorkflowEnvironment) -> AsyncIterator[str]:
    """Run the worker for jobs in Python for one test; yields its task queue."""
    queue = f"busy-jobs-test-{uuid.uuid4().hex[:8]}"
    async with Worker(env.client, task_queue=queue, workflows=PARTS["jobs"][0], activities=PARTS["jobs"][1]):
        yield queue


@pytest.fixture
async def quotes_worker(env: WorkflowEnvironment) -> AsyncIterator[str]:
    """Run the worker for prices in Python for one test; yields its task queue."""
    queue = f"busy-quotes-test-{uuid.uuid4().hex[:8]}"
    async with Worker(env.client, task_queue=queue, workflows=PARTS["quotes"][0], activities=PARTS["quotes"][1]):
        yield queue


@dataclass(frozen=True)
class Side:
    """Where one kind of work is started in one pairing of languages.

    Attributes:
        client: The connection to the test's Temporal Service.
        language: The language that runs the workflow.
        queue: The task queue of the worker whose language runs the workflow.
        steps: The task queue of the worker whose language runs the step, where it is another.
        started: Every run that was started here, to end what a failed test left open.
    """

    client: Client
    language: str
    queue: str
    steps: str | None
    started: list[WorkflowHandle[Any, Any]] = field(default_factory=list)

    async def start(
        self, name: str, value: Job | Quote, result: type, priority: Priority = Priority.default
    ) -> WorkflowHandle[Any, Any]:
        """Start a job or a price.

        Args:
            name: The workflow's name.
            value: The job, or what to ask the partner for.
            result: What the workflow returns.
            priority: Whose turn the run takes in the queue.

        Returns:
            The run's handle.
        """
        handle = await self.client.start_workflow(
            name,
            value,
            id=f"busy-test-{uuid.uuid4().hex[:8]}",
            task_queue=self.queue,
            memo=steps_on(self.steps),
            result_type=result,
            priority=priority,
        )
        self.started.append(handle)
        return handle

    async def end(self) -> None:
        """End every run that is still open: one left behind would stop the server from skipping time."""
        for handle in self.started:
            with contextlib.suppress(RPCError):  # it has ended by itself
                await handle.terminate()


def _side(env: WorkflowEnvironment, pairing: tuple[str, str], java: str, python: str) -> Side:
    """Make the place where one pairing's runs are started."""
    queues = {"java": java, "python": python}
    runs, steps = (queues[language] for language in pairing)
    return Side(env.client, pairing[0], runs, None if steps == runs else steps)


def _named(pairing: tuple[str, str]) -> str:
    """Name a pairing in a test's id."""
    return f"{pairing[0]} workflow, {pairing[1]} step"


@pytest.fixture(params=PAIRINGS, ids=_named)
async def jobs(
    request: pytest.FixtureRequest, env: WorkflowEnvironment, java_jobs: str, jobs_worker: str
) -> AsyncIterator[Side]:
    """One pairing of languages for a test of the jobs."""
    side = _side(env, request.param, java_jobs, jobs_worker)
    yield side
    await side.end()


@pytest.fixture(params=PAIRINGS, ids=_named)
async def quotes(
    request: pytest.FixtureRequest, env: WorkflowEnvironment, java_quotes: str, quotes_worker: str
) -> AsyncIterator[Side]:
    """One pairing of languages for a test of the prices."""
    side = _side(env, request.param, java_quotes, quotes_worker)
    yield side
    await side.end()


@pytest.fixture
async def python_jobs(env: WorkflowEnvironment, jobs_worker: str) -> AsyncIterator[Side]:
    """The job workflow and its step in Python, to compare a pairing with."""
    side = Side(env.client, "python", jobs_worker, None)
    yield side
    await side.end()


@pytest.fixture
async def python_quotes(env: WorkflowEnvironment, quotes_worker: str) -> AsyncIterator[Side]:
    """The price workflow and its step in Python, to compare a pairing with."""
    side = Side(env.client, "python", quotes_worker, None)
    yield side
    await side.end()


def _turns(history: WorkflowHistory) -> list[tuple[str, int, str]]:
    """List whose turn a run and its step take in their queues: the priority and the fairness key of each."""
    turns = []
    for event in history.events:
        if event.HasField("workflow_execution_started_event_attributes"):
            turn = event.workflow_execution_started_event_attributes.priority
            turns.append(("run", turn.priority_key, turn.fairness_key))
        elif event.HasField("activity_task_scheduled_event_attributes"):
            turn = event.activity_task_scheduled_event_attributes.priority
            turns.append(("step", turn.priority_key, turn.fairness_key))
    return turns


def _result_as_written(history: WorkflowHistory) -> bytes:
    """Read a finished run's result as the text its language wrote into the history."""
    return bytes(history.events[-1].workflow_execution_completed_event_attributes.result.payloads[0].data)


def _attempts(history: WorkflowHistory) -> int:
    """Count how often a run's one step was tried until it had its answer."""
    (started,) = [event for event in history.events if event.HasField("activity_task_started_event_attributes")]
    return int(started.activity_task_started_event_attributes.attempt)


def _failure(failure: Failure) -> tuple[str, str, float]:
    """Read a step's failure: its message, its type, and the seconds it asks to wait until the next attempt."""
    info = failure.application_failure_info
    return failure.message, info.type, info.next_retry_delay.ToTimedelta().total_seconds()


async def _look(handle: WorkflowHandle[Any, Any]) -> tuple[bool, list[tuple[str, str, float]]]:
    """Say whether a run is still open, and read the last failure of each of its steps that waits for another try."""
    described = await handle.describe()
    steps = described.raw_description.pending_activities
    failures = [_failure(step.last_failure) for step in steps if step.attempt > 1]
    return described.status == WorkflowExecutionStatus.RUNNING, failures


async def _fails_with(handle: WorkflowHandle[Any, Any], message: str, kind: str) -> None:
    """Wait until a run's step has failed with this message and this type and waits to be tried again."""
    last = None
    for _ in range(300):
        for last in (await _look(handle))[1]:
            if last[:2] == (message, kind):
                return
        await asyncio.sleep(0.05)
    raise AssertionError(f"the step's last failure is {last}, not {(message, kind)}")


async def _ended(handles: list[WorkflowHandle[Any, Any]]) -> set[tuple[str, str, float]]:
    """Wait until every run has ended, by the clock on the wall: nothing here lets the test server skip time.

    Args:
        handles: The runs.

    Returns:
        The failures of the steps that were seen waiting to be tried again.
    """
    failures: set[tuple[str, str, float]] = set()
    open_runs = list(handles)
    for _ in range(600):
        for handle in list(open_runs):
            still_open, waiting = await _look(handle)
            failures.update(waiting)
            if not still_open:
                open_runs.remove(handle)
        if not open_runs:
            return failures
        await asyncio.sleep(0.05)
    raise AssertionError(f"{len(open_runs)} runs never ended")


# ------------------------------------------------------------------------------------------------ jobs


async def test_a_job_is_done_the_same_way_and_keeps_its_customer_s_turn(jobs: Side, python_jobs: Side) -> None:
    turn = Priority(priority_key=2, fairness_key="small")
    ours = await python_jobs.start("JobWorkflow", Job("small", 7), str, turn)
    assert await ours.result() == "small 7"
    theirs = await jobs.start("JobWorkflow", Job("small", 7), str, turn)
    assert await theirs.result() == "small 7"
    mine, yours = await ours.fetch_history(), await theirs.fetch_history()
    assert asked(yours) == asked(mine)
    assert asked(yours)[0][:3] == ("step", "do_job", "A job for small")
    # The run carries its customer's name, which is what a queue takes turns by. Its step names no turn of its own
    # in either language: the Temporal Service gives a step its run's.
    assert _turns(yours) == _turns(mine) == [("run", 2, "small"), ("step", 0, "")]
    if jobs.language == "python":
        await Replayer(workflows=[workflow.JobWorkflow]).replay_workflow(yours)


async def test_jobs_of_two_customers_are_all_done_whoever_does_them(jobs: Side) -> None:
    sent = [Job(customer, number) for customer in ("big", "small") for number in range(6)]
    handles = [
        await jobs.start("JobWorkflow", job, str, Priority(fairness_key=job.customer, fairness_weight=1.0))
        for job in sent
    ]
    assert [await handle.result() for handle in handles] == [f"{job.customer} {job.number}" for job in sent]


# ------------------------------------------------------------------------------------------------ prices


async def test_a_price_is_asked_of_the_partner_the_same_way(
    quotes: Side, python_quotes: Side, partner: Partner
) -> None:
    ours = await python_quotes.start("QuoteWorkflow", Quote("batch", 1), float)
    assert await ours.result() == 10.0
    theirs = await quotes.start("QuoteWorkflow", Quote("batch", 1), float)
    assert await theirs.result() == 10.0
    mine, yours = await ours.fetch_history(), await theirs.fetch_history()
    assert asked(yours) == asked(mine)
    step = asked(yours)[0]
    assert step[:4] == ("step", "ask_partner", "Ask the partner for a price", [{"batch": "batch", "number": 1}])
    assert step[5][:2] == (0.5, 1.0), "tried again every half second"
    assert _result_as_written(yours) == _result_as_written(mine) == b"10.0"
    assert await partner.seen() == {"answered": 2, "refused": 0}


async def test_a_refused_price_is_asked_for_again_when_the_partner_says(quotes: Side, partner: Partner) -> None:
    handles = [await quotes.start("QuoteWorkflow", Quote("rush", number), float) for number in range(8)]
    failures = await _ended(handles)
    assert [await handle.result() for handle in handles] == [10.0] * 8
    seen = await partner.seen()
    assert seen["answered"] == 8 and seen["refused"] >= 1, "it answers five in a second and refuses the rest"
    # A refused step says when the partner wants to be asked again, a second later, and is asked for then: every
    # refused price needed one more attempt. By the workflow's own rule it would have come back after half a second,
    # and been refused once more.
    assert failures == {TOO_MANY}
    attempts = sorted([_attempts(await handle.fetch_history()) for handle in handles])
    assert attempts == [1] * (8 - seen["refused"]) + [2] * seen["refused"]


async def test_a_price_waits_for_a_partner_that_is_away_and_fails_in_the_same_words(
    quotes: Side, python_quotes: Side, socket: Path
) -> None:
    for side in (python_quotes, quotes):
        handle = await side.start("QuoteWorkflow", Quote("away", 1), float)
        await _fails_with(handle, "[Errno 2] No such file or directory", "ConnectError")  # it has never run
        socket.touch()  # it ran, and has stopped: its file is there, and nobody listens
        await _fails_with(handle, "[Errno 111] Connection refused", "ConnectError")
        async with Partner(socket) as back:
            await _ended([handle])
            assert await handle.result() == 10.0
            assert await back.seen() == {"answered": 1, "refused": 0}


async def test_in_java_a_price_is_asked_for_until_the_step_answers(env: WorkflowEnvironment, java_quotes: str) -> None:
    tries = []

    @activity.defn
    async def ask_partner(quote: Quote) -> float:
        """Refuse twice, then name a price."""
        tries.append(quote.number)
        if len(tries) < 3:
            raise ApplicationError("too many")
        return 10.0

    queue = f"busy-scripted-{uuid.uuid4().hex[:8]}"
    async with Worker(env.client, task_queue=queue, activities=[ask_partner]):
        price = await env.client.execute_workflow(
            "QuoteWorkflow",
            Quote("b", 1),
            id=uuid.uuid4().hex,
            task_queue=java_quotes,
            memo=steps_on(queue),
            result_type=float,
        )
    assert (price, tries) == (10.0, [1, 1, 1])


# ------------------------------------------------------------------------------------------------ the worker


async def _java(env: WorkflowEnvironment, *line: str) -> asyncio.subprocess.Process:
    """Start a Java program of the demo that reaches the test's Temporal Service.

    Args:
        env: The test's Temporal Service.
        line: The class with the program's ``main``, and its options.

    Returns:
        The running program. What it prints, errors too, is read from its ``stdout``.
    """
    settings = {"TEMPORAL_ADDRESS": env.client.service_client.config.target_host}
    return await asyncio.create_subprocess_exec(
        shutil.which("java") or "java",
        "-Xmx384m",
        "-cp",
        java_classpath(),
        *line,
        env={**os.environ, **settings, "TEMPORAL_NAMESPACE": env.client.namespace},
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )


@needs_java
@pytest.mark.parametrize("part", ["jobs", "quotes"])
async def test_a_part_s_worker_takes_work_from_python_s_queue_with_the_language_at_its_end(
    env: WorkflowEnvironment, part: str
) -> None:
    worker = await _java(env, "busy.Worker", "--part", part)
    assert worker.stdout is not None
    try:
        said = (await asyncio.wait_for(worker.stdout.readline(), 60)).decode()
    finally:
        worker.kill()
        await worker.wait()
    assert said.startswith(f"worker q1 polling task queue '{QUEUES[part]}-java' on "), said
    assert said.rstrip().endswith("5 activities at a time. Ctrl-C kills it; SIGTERM drains it.")


@needs_java
async def test_a_worker_refuses_a_part_that_is_not_one_of_the_two(env: WorkflowEnvironment) -> None:
    worker = await _java(env, "busy.Worker", "--part", "everything")
    said, _ = await asyncio.wait_for(worker.communicate(), 60)
    assert worker.returncode == 2
    assert (
        said.decode().strip() == "error: argument --part: invalid choice: 'everything' (choose from 'jobs', 'quotes')"
    )
