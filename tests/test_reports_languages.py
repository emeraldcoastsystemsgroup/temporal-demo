"""The report in Java, against the one in Python: the same sums, the same line, and the same schedule.

Each test of a report runs three times: the workflow and the steps in Java; the workflow in Java with the steps in
Python; and the workflow in Python with the steps in Java. The fourth pairing, all in Python, is
``tests/test_platform.py``. A report totals the ledger of the order workers, so the Java worker and the Python steps
of this file read one ledger, which each test writes.

The SDK's test server has no schedules: it answers that making one is not implemented. ``tests/test_platform.py``
therefore looks only at what Python's ``define`` describes, and this file does the same for Java: the Java program
prints the schedule it would make (``--show``), and that is compared with Python's, value for value.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import random
import subprocess
import sys
import uuid
from collections.abc import AsyncIterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from temporalio.client import Client, Schedule, ScheduleActionStartWorkflow, WorkflowFailureError, WorkflowHandle
from temporalio.exceptions import CancelledError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

import reports.activities
from reports import schedule
from reports.shared import SCHEDULE_ID, TASK_QUEUE, WORKFLOW_ID, ReportRequest
from reports.workflows import ReportWorkflow
from tour import shared as orders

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
SLOW = 3.0  # seconds per step: long enough to cancel a report while it totals the orders

JAVA = "-java"
"""What the Java has at the end of a name that the two languages would otherwise both use."""

ORDERS = {"order-1": {"charged": 50, "refunded": 0}, "order-2": {"charged": 20}}
"""The ledger of ``tests/test_platform.py``: two orders that come to 70 dollars."""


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
def bank(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The folder with the ledger that the Java worker and the Python steps of this file read."""
    return tmp_path_factory.mktemp("tour")


@pytest.fixture(scope="module")
async def java(env: WorkflowEnvironment, bank: Path) -> AsyncIterator[str]:
    """Run the report worker in Java for the tests of this file; yields its task queue."""
    if missing := java_missing():
        pytest.skip(missing)
    async with java_worker(env, "reports.Worker", TOUR_STATE=str(bank)) as queue:
        yield queue


@pytest.fixture(autouse=True)
def one_ledger(state_dir: Path, bank: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Point the Python steps at the ledger that the Java worker reads."""
    monkeypatch.setattr(orders, "LEDGER", bank / "ledger.json")


@pytest.fixture
async def reports_worker(env: WorkflowEnvironment) -> AsyncIterator[str]:
    """Run a report worker in Python on a private task queue for one test; yields the queue's name."""
    queue = f"reports-test-{uuid.uuid4().hex[:8]}"
    with ThreadPoolExecutor(max_workers=4) as pool:
        async with Worker(
            env.client,
            task_queue=queue,
            workflows=[ReportWorkflow],
            activities=reports.activities.ALL,
            activity_executor=pool,
        ):
            yield queue


@dataclass(frozen=True)
class Reports:
    """Where reports are started in one pairing of languages.

    Attributes:
        client: The connection to the test's Temporal Service.
        queue: The task queue of the worker whose language runs the workflow.
        steps: The task queue of the worker whose language runs the steps, where it is another.
    """

    client: Client
    queue: str
    steps: str | None

    async def start(self, request: ReportRequest) -> WorkflowHandle[Any, str]:
        """Start a report.

        Args:
            request: The report to make.

        Returns:
            The report's handle.
        """
        return await self.client.start_workflow(
            "ReportWorkflow",
            request,
            id=f"report-{uuid.uuid4().hex[:8]}",
            task_queue=self.queue,
            memo=steps_on(self.steps),
            result_type=str,
        )


PAIRINGS = [("java", "java"), ("java", "python"), ("python", "java")]
"""Which language runs the workflow, and which runs the steps."""


@pytest.fixture(params=PAIRINGS, ids=lambda pairing: f"{pairing[0]} workflow, {pairing[1]} steps")
def both(request: pytest.FixtureRequest, env: WorkflowEnvironment, java: str, reports_worker: str) -> Reports:
    """One pairing of languages for a test."""
    queues = {"java": java, "python": reports_worker}
    workflow, steps = (queues[language] for language in request.param)
    return Reports(env.client, workflow, None if steps == workflow else steps)


@pytest.fixture
def python(env: WorkflowEnvironment, reports_worker: str) -> Reports:
    """The workflow and the steps in Python, to compare a pairing with."""
    return Reports(env.client, reports_worker, None)


def keep(bank: Path, entries: dict[str, Any] | None) -> None:
    """Write the ledger that both languages read.

    Args:
        bank: The folder of the ledger.
        entries: What the pretend bank has on its books. None is a bank that has not opened yet: no file.
    """
    if entries is None:
        (bank / "ledger.json").unlink(missing_ok=True)
    else:
        (bank / "ledger.json").write_text(json.dumps(entries))


async def stored(handle: WorkflowHandle[Any, Any]) -> list[bytes]:
    """Read what a run's steps returned, as the bytes in its history.

    Two values that read the same may be written differently: ``0`` and ``0.0``, or a dictionary's names in another
    order. This shows the writing.

    Args:
        handle: The run.

    Returns:
        The result of each step that finished, in order.
    """
    return [
        payload.data
        async for event in handle.fetch_history_events()
        for payload in event.activity_task_completed_event_attributes.result.payloads
    ]


def awkward() -> dict[str, Any]:
    """Make a ledger whose sums are not round: hundreds of amounts in cents, and what an entry need not have.

    Returns:
        The entries: orders with a charge and sometimes a refund, an amount that is half a cent, an amount written as
        text, an order with nothing charged, and two values that are not entries.
    """
    chance = random.Random(7)
    entries: dict[str, Any] = {}
    for number in range(300):
        charged = round(chance.uniform(0, 3000), 2)
        entries[f"order-{number}"] = {"charged": charged, "refunded": chance.choice([0, 0, round(charged / 3, 2)])}
    entries["order-half-a-cent"] = {"charged": 0.125, "refunded": 0.005}
    entries["order-in-text"] = {"charged": "12.50"}
    entries["order-not-charged"] = {"shipped": True}
    entries["a-note"] = "not an entry"
    entries["a-count"] = 3
    return entries


async def test_a_report_totals_the_ledger_and_sends_the_same_line_as_in_python(
    both: Reports, python: Reports, bank: Path
) -> None:
    keep(bank, ORDERS)
    ours = await python.start(ReportRequest("Orders", FAST))
    theirs = await both.start(ReportRequest("Orders", FAST))
    assert await theirs.result() == await ours.result() == "Orders: 2 orders, $70.00 net"
    said = asked(await theirs.fetch_history())
    assert said == asked(await ours.fetch_history())
    assert [entry[1:3] for entry in said if entry[0] == "step"] == [
        ("total_orders", "Total the orders"),
        ("send_report", "Send the report"),
    ]
    assert await stored(theirs) == await stored(ours)
    assert await stored(ours) == [b'{"charged":70.0,"orders":2,"refunded":0.0}', b'"Orders: 2 orders, $70.00 net"']


async def test_sums_that_are_not_round_come_to_the_same_cents(both: Reports, python: Reports, bank: Path) -> None:
    keep(bank, awkward())
    ours = await python.start(ReportRequest("Orders to date", FAST))
    theirs = await both.start(ReportRequest("Orders to date", FAST))
    line = await ours.result()
    assert await theirs.result() == line
    assert line.startswith("Orders to date: 303 orders, $") and "," in line  # thousands are set apart
    assert asked(await theirs.fetch_history()) == asked(await ours.fetch_history())
    assert await stored(theirs) == await stored(ours)


async def test_a_bank_with_no_orders_reports_nothing_and_writes_its_sums_as_python_does(
    both: Reports, python: Reports, bank: Path
) -> None:
    keep(bank, None)
    ours = await python.start(ReportRequest("Orders", FAST))
    theirs = await both.start(ReportRequest("Orders", FAST))
    assert await theirs.result() == await ours.result() == "Orders: 0 orders, $0.00 net"
    assert asked(await theirs.fetch_history()) == asked(await ours.fetch_history())
    # Python's sum of nothing is the whole number 0, so that is what travels: not 0.0.
    assert await stored(theirs) == await stored(ours)
    assert (await stored(ours))[0] == b'{"charged":0,"orders":0,"refunded":0}'


async def test_a_cancelled_report_ends_as_cancelled_as_in_python(both: Reports, python: Reports, bank: Path) -> None:
    keep(bank, ORDERS)
    said = []
    for side in (python, both):
        handle = await side.start(ReportRequest("Orders", SLOW))
        while not (await handle.describe()).raw_description.pending_activities:
            await asyncio.sleep(0.01)  # until the orders are being totalled
        await handle.cancel()
        with pytest.raises(WorkflowFailureError) as ended:
            await handle.result()
        assert isinstance(ended.value.cause, CancelledError)
        status = (await handle.describe()).status
        assert status is not None and status.name == "CANCELED"
        said.append([entry[:3] for entry in asked(await handle.fetch_history()) if entry[0] != "tries"])
    assert said[1] == said[0] == [("step", "total_orders", "Total the orders"), ("cancelled",)]


# ------------------------------------------------------------------------------------------------ the schedule


needs_java = pytest.mark.skipif(bool(java_missing()), reason=java_missing())

TIMES = ("second", "minute", "hour", "day_of_month", "month", "year", "day_of_week")
"""The parts of a calendar's time, each a list of ranges."""


def in_plain_values(defined: Schedule) -> dict[str, Any]:
    """Say what a schedule of Python's is, in the values that the Java program prints for its own.

    Args:
        defined: The schedule, from ``reports.schedule.define``.

    Returns:
        When it runs, what happens to a run that is late or would overlap, and what it starts, where and with what.
    """
    start, late = defined.action, defined.policy.catchup_window
    assert isinstance(start, ScheduleActionStartWorkflow) and late is not None
    sent = [value for value in start.args if dataclasses.is_dataclass(value) and not isinstance(value, type)]
    return {
        "calendars": [
            {part: [[span.start, span.end, span.step] for span in getattr(calendar, part)] for part in TIMES}
            for calendar in defined.spec.calendars
        ],
        "intervals": [
            {"every": interval.every.total_seconds(), "offset": (interval.offset or timedelta()).total_seconds()}
            for interval in defined.spec.intervals
        ],
        "time_zone": defined.spec.time_zone_name,
        "overlap": defined.policy.overlap.name,
        "catchup_window": late.total_seconds(),
        "pause_on_failure": defined.policy.pause_on_failure,
        "workflow": start.workflow,
        "id": start.id,
        "task_queue": start.task_queue,
        "input": [dataclasses.asdict(value) for value in sent],
    }


def as_the_service_reads(said: dict[str, Any]) -> dict[str, Any]:
    """Read each range of a calendar as the Temporal Service does, whatever an SDK leaves for it to fill in.

    Args:
        said: A schedule in plain values.

    Returns:
        The same, where a range without an end ends at its start, and a range without a step takes every value.
    """
    for calendar in said["calendars"]:
        for part, spans in calendar.items():
            calendar[part] = [[start, max(start, end), step or 1] for start, end, step in spans]
    return said


async def java_would_make(env: WorkflowEnvironment, *options: str) -> dict[str, Any]:
    """Ask the Java program which schedule it would make. It makes none, and asks no service.

    Args:
        env: The test's Temporal Service, which the program is pointed at and does not use.
        options: The options of ``create``.

    Returns:
        The schedule in plain values, with its name under ``schedule``.
    """
    async with java_program(env, "reports.Schedule", "create", "--show", *options) as program:
        lines = await said_to_the_end(program)
        assert program.returncode == 0, lines
    shown: dict[str, Any] = json.loads(lines[-1])
    return as_the_service_reads(shown)


@needs_java
async def test_the_schedule_java_would_make_is_pythons_under_names_of_its_own(env: WorkflowEnvironment) -> None:
    for seconds, options in ((None, ()), (10.0, ("--every", "10")), (0.5, ("--every", "0.5"))):
        theirs = await java_would_make(env, *options)
        ours = as_the_service_reads(in_plain_values(schedule.define(seconds)))
        # Its own schedule, runs with ids of their own and a task queue of its own, so both schedules can exist at once.
        assert [theirs.pop(name) for name in ("schedule", "id", "task_queue")] == [
            SCHEDULE_ID + JAVA,
            WORKFLOW_ID + JAVA,
            TASK_QUEUE + JAVA,
        ]
        assert [ours.pop(name) for name in ("id", "task_queue")] == [WORKFLOW_ID, TASK_QUEUE]
        assert theirs == ours
        if seconds:
            assert (ours["intervals"], ours["calendars"]) == ([{"every": seconds, "offset": 0.0}], [])
        else:  # every night at two, Chicago time
            assert (ours["calendars"][0]["hour"], ours["time_zone"]) == ([[2, 2, 1]], "America/Chicago")
            assert ours["intervals"] == []
    # A late run is made up within the hour, and a run is skipped while the one before it is still going.
    assert (ours["overlap"], ours["catchup_window"], ours["pause_on_failure"]) == ("SKIP", 3600.0, False)
    assert (ours["workflow"], ours["input"]) == ("ReportWorkflow", [{"title": "Orders to date", "step_seconds": 1.0}])


@needs_java
@pytest.mark.parametrize(
    "line",
    [["neither"], [], ["create", "--every"], ["create", "more"], ["create", "--every", "soon"], ["create", "--often"]],
    ids=lambda line: " ".join(line) or "nothing",
)
async def test_the_schedule_program_refuses_a_wrong_command_line_in_pythons_words(
    env: WorkflowEnvironment, line: list[str]
) -> None:
    command = [sys.executable, "-m", "reports.schedule", *line]
    ours = await asyncio.to_thread(subprocess.run, command, cwd=ROOT, capture_output=True, text=True, timeout=120)
    async with java_program(env, "reports.Schedule", *line) as program:
        theirs = await said_to_the_end(program)
        assert program.returncode == ours.returncode == 2
    assert ours.stdout == ""
    # Python says its usage and the program's name first: "schedule.py: error: ...".
    assert theirs == [ours.stderr.splitlines()[-1].split(": ", 1)[1]]
