"""The invoice process in Java, in every version of its code, against the same in Python.

Each version runs three times: the workflow and its steps in Java; the workflow in Java with the steps in Python; and
the workflow in Python with the steps in Java. The fourth pairing, all in Python, is ``tests/test_platform.py``; here
it is what the others are compared with. The Java check (``releases.Check``) is given invoices that the Java workers
of this file ran on the test server: each language replays its own histories, and the last tests show why.

The test server takes a worker that names its deployment and build, and does not route by them, so which version an
invoice gets is not tested here. That, and the release steps of ``releases.Deploy``, need a real Temporal Service.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import shutil
import sys
import uuid
from collections.abc import AsyncIterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any

import pytest
from temporalio.client import Client, WorkflowHandle, WorkflowHistory
from temporalio.service import RPCError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

import releases.activities
from releases import v1, v2, v2_patched
from releases.check import CANDIDATES, replay
from releases.shared import Invoice

from .languages import asked, java_classpath, java_missing, java_worker, own_server, steps_on

needs_java = pytest.mark.skipif(bool(java_missing()), reason=java_missing())

PAIRINGS = [("java", "java"), ("java", "python"), ("python", "java")]
"""Which language runs the workflow, and which runs the steps."""

UNCHANGED, DROPPED_IN, PATCHED = CANDIDATES
"""The names of the three versions of the code that a check tries a history against, in both languages."""


@dataclass(frozen=True)
class Version:
    """One version of the invoice's code, and what an invoice that runs on it must show.

    Attributes:
        name: What the tests call it.
        build: The build that its Java worker says it runs.
        settings: What its Java worker needs in its environment.
        code: The workflow class in Python.
        result: How an invoice ends on it.
        labels: The labels of the steps it asks for, in their order.
        continues: The versions of the Java code that can continue an invoice which the Java of this version began.
    """

    name: str
    build: str
    settings: dict[str, str]
    code: type
    result: str
    labels: list[str]
    continues: set[str]


SEND, COLLECT = "Send the invoice", "Collect payment"

VERSIONS = {
    version.name: version
    for version in (
        Version("v1", "v1", {}, v1.InvoiceWorkflow, "paid (version 1)", [SEND, COLLECT], {UNCHANGED, PATCHED}),
        Version(
            "v2",
            "v2",
            {},
            v2.InvoiceWorkflow,
            "paid (version 2)",
            [SEND, "New in version 2: offer early discount", COLLECT],
            {DROPPED_IN},
        ),
        Version(
            "patched",
            "v2",
            {"RELEASES_PATCHED": "yes"},  # no build has the patched code: see ``releases.Shared`` in Java
            v2_patched.InvoiceWorkflow,
            "paid (patched)",
            [SEND, "New: offer early discount", COLLECT],
            {DROPPED_IN, PATCHED},
        ),
    )
}

ONLY_JAVA_CONTINUES = ("patched", DROPPED_IN)
"""The one place where the two checks answer differently, each for its own language's history.

An invoice that the patched code began holds a note of the change. Version 2 without the patch does not ask about the
change. Java's SDK passes over a note that the code does not ask for, and the steps that follow are the ones version 2
takes, so Java can continue the invoice. Python's SDK refuses a note that nothing asks for.
"""


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone, in place of the session's (see ``own_server``)."""
    async with own_server() as environment:
        yield environment


@dataclass(frozen=True)
class Java:
    """The Java worker of one version of the code.

    Attributes:
        version: The version it runs.
        queue: Its task queue.
    """

    version: Version
    queue: str


@pytest.fixture(scope="module", params=list(VERSIONS))
async def java(request: pytest.FixtureRequest, env: WorkflowEnvironment) -> AsyncIterator[Java]:
    """Run the invoice worker in Java, once for each version of the code; yields the version and its task queue."""
    if missing := java_missing():
        pytest.skip(missing)
    version = VERSIONS[request.param]
    async with java_worker(env, "releases.Worker", "--build", version.build, **version.settings) as queue:
        yield Java(version, queue)


@pytest.fixture
async def python(env: WorkflowEnvironment, java: Java) -> AsyncIterator[str]:
    """Run the invoice worker in Python for one test, on the version the Java worker has; yields its task queue."""
    queue = f"invoices-test-{uuid.uuid4().hex[:8]}"
    with ThreadPoolExecutor(4) as pool:
        async with Worker(
            env.client,
            task_queue=queue,
            workflows=[java.version.code],
            activities=releases.activities.ALL,
            activity_executor=pool,
        ):
            yield queue


@dataclass(frozen=True)
class Side:
    """Where invoices are started in one pairing of languages.

    Attributes:
        client: The connection to the test's Temporal Service.
        version: The version of the code that carries them out.
        language: The language that runs the workflow.
        queue: The task queue of the worker whose language runs the workflow.
        steps: The task queue of the worker whose language runs the steps, where it is another.
        started: Every invoice that was started here, to end what a failed test left open.
    """

    client: Client
    version: Version
    language: str
    queue: str
    steps: str | None
    started: list[WorkflowHandle[Any, str]] = field(default_factory=list)

    async def start(self, invoice: Invoice) -> WorkflowHandle[Any, str]:
        """Start an invoice.

        Args:
            invoice: The invoice.

        Returns:
            The invoice's handle.
        """
        handle = await self.client.start_workflow(
            "InvoiceWorkflow",
            invoice,
            id=invoice.invoice_id,
            task_queue=self.queue,
            memo=steps_on(self.steps),
            result_type=str,
        )
        self.started.append(handle)
        return handle

    async def end(self) -> None:
        """End every invoice that is still open: one left behind would stop the server from skipping time."""
        for handle in self.started:
            with contextlib.suppress(RPCError):  # it has ended by itself
                await handle.terminate()


@pytest.fixture(params=PAIRINGS, ids=lambda pairing: f"{pairing[0]} workflow, {pairing[1]} steps")
async def invoices(
    request: pytest.FixtureRequest, env: WorkflowEnvironment, java: Java, python: str
) -> AsyncIterator[Side]:
    """One pairing of languages for a test."""
    queues = {"java": java.queue, "python": python}
    runs, steps = (queues[language] for language in request.param)
    side = Side(env.client, java.version, request.param[0], runs, None if steps == runs else steps)
    yield side
    await side.end()


@pytest.fixture
async def in_python(env: WorkflowEnvironment, java: Java, python: str) -> AsyncIterator[Side]:
    """The workflow and the steps in Python, to compare with."""
    side = Side(env.client, java.version, "python", python, None)
    yield side
    await side.end()


@pytest.fixture
async def in_java(env: WorkflowEnvironment, java: Java) -> AsyncIterator[Side]:
    """The workflow and the steps in Java."""
    side = Side(env.client, java.version, "java", java.queue, None)
    yield side
    await side.end()


def _invoice(terms: float = 60, amount: float = 400.0) -> Invoice:
    """Make an invoice with short steps."""
    return Invoice(f"invoice-{uuid.uuid4().hex[:8]}", amount, terms, step_seconds=0.01)


def _command(language: str, program: str) -> list[str]:
    """Give the command that runs one of the feature's programs in a language.

    Args:
        language: ``python`` or ``java``.
        program: The program's name as Python has it: ``worker``, ``check`` or ``deploy``.

    Returns:
        The command, to which the program's own options are added.
    """
    if language == "python":
        return [sys.executable, "-m", f"releases.{program}"]
    return [shutil.which("java") or "java", "-Xmx384m", "-cp", java_classpath(), f"releases.{program.capitalize()}"]


async def _start(env: WorkflowEnvironment, language: str, program: str, *line: str) -> asyncio.subprocess.Process:
    """Start one of the feature's programs so that it reaches the test's Temporal Service.

    Args:
        env: The test's Temporal Service.
        language: ``python`` or ``java``.
        program: The program's name as Python has it: ``worker``, ``check`` or ``deploy``.
        line: The program's options.

    Returns:
        The running program, with what it prints on ``stdout`` and what it complains of on ``stderr``.
    """
    settings = {"TEMPORAL_ADDRESS": env.client.service_client.config.target_host}
    return await asyncio.create_subprocess_exec(
        *_command(language, program),
        *line,
        env={**os.environ, **settings, "TEMPORAL_NAMESPACE": env.client.namespace},
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )


async def _said(env: WorkflowEnvironment, language: str, program: str, *line: str) -> tuple[int | None, str, str]:
    """Run one of the feature's programs to its end.

    Args:
        env: The test's Temporal Service.
        language: ``python`` or ``java``.
        program: The program's name as Python has it: ``worker``, ``check`` or ``deploy``.
        line: The program's options.

    Returns:
        The program's exit status, what it printed, and what it complained of.
    """
    running = await _start(env, language, program, *line)
    printed, complained = await asyncio.wait_for(running.communicate(), 120)
    return running.returncode, printed.decode(), complained.decode().strip()


def _verdicts(reason: str) -> list[str]:
    """Give what a check prints for an invoice that version 1 began and that only version 2 cannot continue.

    Args:
        reason: The SDK's sentence on why version 2 cannot.

    Returns:
        The three lines.
    """
    return [
        "Version 1, unchanged           safe",
        f"Version 2, dropped in place    BREAKS IT: [TMPRL1100] {reason}",
        "Version 2, patched             safe",
    ]


async def _java_check(env: WorkflowEnvironment, invoice_id: str) -> dict[str, str]:
    """Replay an invoice's history against each version of the Java code, with ``releases.Check``.

    Args:
        env: The test's Temporal Service, which holds the history.
        invoice_id: The invoice's workflow id.

    Returns:
        By the name of the version: ``safe``, or ``BREAKS IT:`` and the reason.
    """
    status, printed, complained = await _said(env, "java", "check", invoice_id)
    assert status == 0, complained
    return {line[:30].rstrip(): line[31:] for line in printed.splitlines()}


async def _python_check(history: WorkflowHistory) -> dict[str, str | None]:
    """Replay a history against each version of the Python code; None for a version that can continue it."""
    return {name: await replay(history, code) for name, code in CANDIDATES.items()}


async def _waits_for_payment(handle: WorkflowHandle[Any, str]) -> None:
    """Wait until an invoice has been sent and its payment terms have begun."""
    for _ in range(400):
        history = await handle.fetch_history()
        if any(event.HasField("timer_started_event_attributes") for event in history.events):
            return
        await asyncio.sleep(0.05)
    raise AssertionError("the invoice never waited for its payment")


def _notes(history: WorkflowHistory) -> list[tuple[str, str, Any]]:
    """List what a workflow's code noted in its history besides its steps: markers and search attributes."""
    notes: list[tuple[str, str, Any]] = []
    for event in history.events:
        if event.HasField("marker_recorded_event_attributes"):
            marker = event.marker_recorded_event_attributes
            details = {name: json.loads(value.payloads[0].data) for name, value in marker.details.items()}
            notes.append(("marker", marker.marker_name, details))
        elif event.HasField("upsert_workflow_search_attributes_event_attributes"):
            fields = event.upsert_workflow_search_attributes_event_attributes.search_attributes.indexed_fields
            notes.extend(("search attribute", name, json.loads(value.data)) for name, value in fields.items())
    return notes


# ------------------------------------------------------------------------------------------------ the three versions


async def test_an_invoice_goes_the_same_way_as_in_python(invoices: Side, in_python: Side) -> None:
    version, invoice = invoices.version, _invoice()
    ours = await in_python.start(invoice)
    assert await ours.result() == version.result
    theirs = await invoices.start(invoice)  # the same invoice again, once the first has ended
    assert await theirs.result() == version.result
    said = asked(await theirs.fetch_history())
    assert said == asked(await ours.fetch_history())
    assert [entry[2] for entry in said if entry[0] == "step"] == version.labels
    assert [entry for entry in said if entry[0] == "timer"] == [("timer", "Payment terms", 60.0)]


@needs_java
async def test_the_steps_print_the_same_lines_on_the_worker_s_console(
    env: WorkflowEnvironment, capsys: pytest.CaptureFixture[str]
) -> None:
    invoice, queue = _invoice(amount=1234.5), f"invoices-lines-{uuid.uuid4().hex[:8]}"
    with ThreadPoolExecutor(2) as pool:
        async with Worker(
            env.client,
            task_queue=queue,
            workflows=[v2.InvoiceWorkflow],
            activities=releases.activities.ALL,
            activity_executor=pool,
        ):
            capsys.readouterr()
            await env.client.execute_workflow("InvoiceWorkflow", invoice, id=invoice.invoice_id, task_queue=queue)
            ours = capsys.readouterr().out.splitlines()
    worker = await _start(env, "java", "worker", "--build", "v2", "--queue", f"{queue}-java")
    assert worker.stdout is not None
    try:
        assert b"polling task queue" in await asyncio.wait_for(worker.stdout.readline(), 60)
        await env.client.execute_workflow("InvoiceWorkflow", invoice, id=invoice.invoice_id, task_queue=f"{queue}-java")
        theirs = [(await asyncio.wait_for(worker.stdout.readline(), 30)).decode().rstrip("\n") for _ in ours]
    finally:
        worker.kill()
        await worker.wait()
    assert theirs == ours
    assert ours == [
        f"{invoice.invoice_id}  send_invoice           sent, $1,234.50",
        f"{invoice.invoice_id}  offer_early_discount   offered 2% for paying early",
        f"{invoice.invoice_id}  collect_payment        collected $1,234.50",
    ]


# ------------------------------------------------------------------------------------------------ the check


async def test_the_java_check_says_which_code_can_continue_an_invoice(
    env: WorkflowEnvironment, in_java: Side, in_python: Side
) -> None:
    version = in_java.version
    theirs = await in_java.start(_invoice())
    assert await theirs.result() == version.result
    verdicts = await _java_check(env, theirs.id)
    assert {name for name, verdict in verdicts.items() if verdict == "safe"} == version.continues
    for name in set(CANDIDATES) - version.continues:
        # A step where the history has the wait, or the wait where it has a step: the code took another path.
        assert re.fullmatch(
            r"BREAKS IT: \[TMPRL1100\] Event \d+ of type EVENT_TYPE_(TIMER_STARTED|ACTIVITY_TASK_SCHEDULED) does not "
            r"match command type COMMAND_TYPE_(SCHEDULE_ACTIVITY_TASK|START_TIMER)",
            verdicts[name],
        ), verdicts[name]

    # Python's check says the same of an invoice that Python's code of this version began, but for one case.
    ours = await in_python.start(_invoice())
    assert await ours.result() == version.result
    continues = {name for name, reason in (await _python_check(await ours.fetch_history())).items() if reason is None}
    differs = {ONLY_JAVA_CONTINUES[1]} if version.name == ONLY_JAVA_CONTINUES[0] else set()
    assert continues == version.continues - differs


@pytest.mark.parametrize("java", ["v1"], indirect=True)
async def test_each_check_prints_the_same_lines_for_a_waiting_invoice_with_its_own_words_for_the_reason(
    env: WorkflowEnvironment, in_java: Side, in_python: Side
) -> None:
    theirs = await in_java.start(_invoice(terms=3600))
    ours = await in_python.start(_invoice(terms=3600))
    await _waits_for_payment(theirs)
    await _waits_for_payment(ours)
    status, by_java, complained = await _said(env, "java", "check", theirs.id)
    assert (status, complained) == (0, "")
    status, by_python, complained = await _said(env, "python", "check", ours.id)
    assert (status, complained) == (0, "")
    # Version 2 asks for a step where both invoices have begun their wait. Each SDK says so in its own sentence.
    assert by_java.splitlines() == _verdicts(
        "Event 11 of type EVENT_TYPE_TIMER_STARTED does not match command type COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK"
    )
    # Python's SDK also logs the failed replay on the console, in a line of its own before the verdict.
    assert [line for line in by_python.splitlines() if line.startswith("Version ")] == _verdicts(
        "Nondeterminism error: Activity machine does not handle this event: HistoryEvent(id: 11, TimerStarted)"
    )
    # The checks changed nothing: both invoices go on to their end, and the server skips the hour.
    assert await theirs.result() == await ours.result() == "paid (version 1)"


@pytest.mark.parametrize("java", ["patched"], indirect=True)
async def test_each_language_notes_a_patch_in_its_own_way(in_java: Side, in_python: Side) -> None:
    ours = await in_python.start(_invoice())
    theirs = await in_java.start(_invoice())
    assert await ours.result() == await theirs.result() == "paid (patched)"
    assert _notes(await ours.fetch_history()) == [
        ("marker", "core_patch", {"patch-data": {"id": "early-discount", "deprecated": False}}),
        ("search attribute", "TemporalChangeVersion", ["early-discount"]),
    ]
    assert _notes(await theirs.fetch_history()) == [
        ("marker", "Version", {"changeId": "early-discount", "version": 1, "versionSearchAttributeUpdated": True}),
        ("search attribute", "TemporalChangeVersion", ["early-discount-1"]),
    ]


@pytest.mark.parametrize("java", ["v1"], indirect=True)
async def test_neither_language_can_continue_an_invoice_that_the_other_began(
    env: WorkflowEnvironment, in_java: Side, in_python: Side
) -> None:
    ours = await in_python.start(_invoice())
    theirs = await in_java.start(_invoice())
    assert await ours.result() == await theirs.result() == "paid (version 1)"
    # The same code and the same steps, and still not the same history: Python numbers an invoice's steps and waits
    # 1, 2, 3, Java gives each a name of its own, and each checks on a replay that the name is the one it would give.
    by_java = await _java_check(env, ours.id)
    assert all(verdict.startswith("BREAKS IT: [TMPRL1100] ") for verdict in by_java.values()), by_java
    assert "on check activityId with an expected value" in by_java[UNCHANGED]
    assert by_java[UNCHANGED].endswith("and an actual value '1'")
    by_python = await _python_check(await theirs.fetch_history())
    assert all(reason is not None for reason in by_python.values()), by_python
    assert "did not have expected timer id 1" in (by_python[UNCHANGED] or "")


# ------------------------------------------------------------------------------------------------ the programs


@needs_java
async def test_a_worker_says_its_name_and_takes_work_from_python_s_queue_with_the_language_at_its_end(
    env: WorkflowEnvironment,
) -> None:
    worker = await _start(env, "java", "worker", "--build", "v1")
    assert worker.stdout is not None
    try:
        said = (await asyncio.wait_for(worker.stdout.readline(), 60)).decode()
    finally:
        worker.kill()
        await worker.wait()
    assert said.startswith("worker i1 polling task queue 'invoices-java' on "), said


REFUSED = [
    ("worker", [], "the following arguments are required: --build"),
    ("worker", ["--build", "v3"], "argument --build: invalid choice: 'v3' (choose from 'v1', 'v2')"),
    ("check", [], "the following arguments are required: workflow_id"),
    ("deploy", [], "the following arguments are required: step"),
    ("deploy", ["undo"], "argument step: invalid choice: 'undo' (choose from 'current', 'status')"),
    ("deploy", ["current", "v3"], "argument build: invalid choice: 'v3' (choose from 'v1', 'v2')"),
    ("deploy", ["current"], "name the version: v1 or v2"),
]
"""Command lines that a program cannot use, and why it says it cannot."""


@needs_java
@pytest.mark.parametrize(
    ("program", "line", "refusal"), REFUSED, ids=[" ".join([program, *line]) for program, line, _ in REFUSED]
)
async def test_a_program_refuses_a_command_line_it_cannot_use_in_python_s_words(
    env: WorkflowEnvironment, program: str, line: list[str], refusal: str
) -> None:
    assert await _said(env, "java", program, *line) == (2, "", f"error: {refusal}")
    # Python says the same at the end, after a line on how the program is called and the program's name.
    status, printed, complained = await _said(env, "python", program, *line)
    assert (status, printed) == (2, "")
    assert complained.startswith("usage: ")
    assert complained.endswith(f": error: {refusal}")
