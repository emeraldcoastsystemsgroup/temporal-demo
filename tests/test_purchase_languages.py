"""The purchase request and its steps in Java, against those in Python: the same request must go the same way.

Each test runs three times: the workflow and the steps in Java; the workflow in Java with the steps in Python; and the
workflow in Python with the steps in Java. The fourth pairing, all in Python, is ``tests/test_purchase.py``. Both
languages ask the one pretend supplier, a file in a folder of this file's own.

The test server's clock moves only as far as a test asks (see ``env``). The tests that cancel a request in the middle
of a step are the last ones: on the SDK's test server, a step that was cut off stops time skipping for good.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import re
import uuid
import zlib
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from temporalio.api.enums.v1 import PendingActivityState
from temporalio.client import WorkflowFailureError, WorkflowHandle, WorkflowUpdateFailedError
from temporalio.exceptions import ApplicationError, CancelledError
from temporalio.testing import WorkflowEnvironment

from blocks import store
from purchase import shared as purchase_shared
from purchase.shared import LineItem, PurchaseRequest
from purchase.start import make_request
from tour.shared import workflow_url

from .languages import (
    asked,
    java_missing,
    java_program,
    java_worker,
    own_server,
    said_to_the_end,
    said_until,
    steps_on,
)
from .test_cancel import how_it_ended

FAST = 0.01  # seconds per step
SUPPLIER_WAITS = 5.0  # the two waits of 2 s between three supplier checks, and a little more
STARTED = PendingActivityState.PENDING_ACTIVITY_STATE_STARTED
JAVA_QUEUE = "purchases-java"
"""The task queue a Java purchase worker polls when it is told no other: Python's, with the language at its end."""


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone, in place of the session's (see ``own_server``), that skips time when told.

    Left to skip by itself while a result is awaited, the server's clock often ends ten years further on than the run
    needed: here, after one request in eight. A Java worker takes no more steps once the server's clock is 292 years
    ahead of its own, so the thirtieth such result would end its work for the rest of the file. Here a test says how
    long its run waits (``Requests.result``), and the clock moves that far and no further.
    """
    async with own_server() as environment:
        with environment.auto_time_skipping_disabled():
            yield environment


@pytest.fixture(scope="module")
def supplier(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The folder of the pretend supplier that the Java worker and the Python steps of this file share."""
    return tmp_path_factory.mktemp("purchase")


@pytest.fixture(scope="module")
async def java(env: WorkflowEnvironment, supplier: Path) -> AsyncIterator[str]:
    """Run the purchase worker in Java for the tests of this file; yields its task queue."""
    if missing := java_missing():
        pytest.skip(missing)
    async with java_worker(env, "purchase.Worker", "--slots", "8", PURCHASE_STATE=str(supplier)) as queue:
        yield queue


@pytest.fixture(autouse=True)
def one_supplier(state_dir: Path, supplier: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Point the Python steps at the supplier that the Java worker asks."""
    monkeypatch.setattr(purchase_shared, "SUPPLIER", supplier / "supplier.json")


@dataclass(frozen=True)
class Requests:
    """Where purchase requests are started in one pairing of languages.

    Attributes:
        env: The test's Temporal Service.
        queue: The task queue of the worker whose language runs the workflow.
        steps: The task queue of the worker whose language runs the steps, where it is another.
    """

    env: WorkflowEnvironment
    queue: str
    steps: str | None

    async def start(self, request: PurchaseRequest) -> WorkflowHandle[Any, Any]:
        """Start a request.

        Args:
            request: The request.

        Returns:
            The request's handle.
        """
        return await self.env.client.start_workflow(
            "PurchaseWorkflow", request, id=request.request_id, task_queue=self.queue, memo=steps_on(self.steps)
        )

    async def result(self, handle: WorkflowHandle[Any, Any], waits: float = 0.0) -> Any:
        """Wait for a request's result, while the test server skips the time the request spends waiting.

        Args:
            handle: The request.
            waits: How many seconds the request waits on its way: for the supplier, or for a manager who never answers.

        Returns:
            What the request returned.
        """
        ended = asyncio.ensure_future(handle.result())
        if waits:
            await self.env.sleep(waits)
        return await ended


PAIRINGS = [("java", "java"), ("java", "python"), ("python", "java")]
"""Which language runs the workflow, and which runs the steps."""


@pytest.fixture(params=PAIRINGS, ids=lambda pairing: f"{pairing[0]} workflow, {pairing[1]} steps")
def requests(request: pytest.FixtureRequest, env: WorkflowEnvironment, java: str, purchase_worker: str) -> Requests:
    """One pairing of languages for a test."""
    queues = {"java": java, "python": purchase_worker}
    workflow, steps = (queues[language] for language in request.param)
    return Requests(env, workflow, None if steps == workflow else steps)


@pytest.fixture
def python(env: WorkflowEnvironment, purchase_worker: str) -> Requests:
    """The workflow and the steps in Python, to compare a pairing with."""
    return Requests(env, purchase_worker, None)


def _request(unit_price: float, items: int = 3, timeout: int = 300, step_seconds: float = FAST) -> PurchaseRequest:
    """Make a purchase request with equal lines."""
    return _request_for([LineItem(f"SKU-{number}", 1, unit_price) for number in range(items)], timeout, step_seconds)


def _request_for(lines: list[LineItem], timeout: int = 300, step_seconds: float = FAST) -> PurchaseRequest:
    """Make a purchase request with these lines."""
    return PurchaseRequest(
        request_id=f"purchase-test-{uuid.uuid4().hex[:8]}",
        requester="pat@example.com",
        items=lines,
        step_seconds=step_seconds,
        approval_timeout_seconds=timeout,
        supplier_checks_needed=3,
    )


def _order_number(request: PurchaseRequest) -> str:
    """Work out the number the supplier gives a request's order."""
    return f"PO-{zlib.crc32(request.request_id.encode()) % 100_000:05d}"


def _supplier_asked(request: PurchaseRequest) -> int:
    """Read how often the supplier was asked about a request's order, and let it forget.

    A test runs the same request once for each side, and both runs have the same order number. The second run must
    find a supplier that was not asked yet, or it would be confirmed at the first question.
    """
    return int(store.update(purchase_shared.SUPPLIER, lambda data: data.pop(_order_number(request), 0)))


def _same(histories: list[list[tuple[Any, ...]]]) -> list[tuple[Any, ...]]:
    """Hold what a pairing's run asked for against what the Python run asked for, and return it.

    The second comparison is of the two as text, in which 450.0 is not 450. The order of a record's fields is left
    out of it: Python's converter writes them by their names, and Java's writes a class's fields as the class has them.
    """
    ours, theirs = histories
    assert theirs == ours
    assert json.dumps(theirs, sort_keys=True) == json.dumps(ours, sort_keys=True)
    return theirs


def _labels(said: list[tuple[Any, ...]]) -> list[str]:
    """Pick the labels of the steps out of what a run asked for."""
    return [entry[2] for entry in said if entry[0] == "step"]


def _timers(said: list[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
    """Pick the timers out of what a run asked for."""
    return [entry for entry in said if entry[0] == "timer"]


async def _wait_for_question(handle: WorkflowHandle[Any, Any]) -> dict[str, Any]:
    """Wait until a request asks a person, and return the question."""
    for _ in range(400):
        question: dict[str, Any] | None = await handle.query("awaiting")
        if question:
            return question
        await asyncio.sleep(0.05)
    raise AssertionError("never asked a person")


async def _wait_for_step(handle: WorkflowHandle[Any, Any], name: str) -> None:
    """Wait until a worker has begun a step of a request."""
    for _ in range(400):
        pending = (await handle.describe()).raw_description.pending_activities
        if pending and pending[0].activity_type.name == name and pending[0].state == STARTED:
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"no worker began {name}")


async def _refused(handle: WorkflowHandle[Any, Any], choice: str) -> tuple[str, str | None]:
    """Send a decision that the request must refuse, and return the message and the type of the refusal."""
    with pytest.raises(WorkflowUpdateFailedError) as refused:
        await handle.execute_update("decide", choice)
    cause = refused.value.cause
    assert isinstance(cause, ApplicationError)
    return cause.message, cause.type


async def _cancelled(handle: WorkflowHandle[Any, Any]) -> str:
    """Wait for a request that was cancelled to end, and return how it ended."""
    with pytest.raises(WorkflowFailureError) as ended:
        await handle.result()
    assert isinstance(ended.value.cause, CancelledError)
    return await how_it_ended(handle)


async def test_a_small_request_is_approved_by_policy_the_same_way(requests: Requests, python: Requests) -> None:
    request = _request(150)
    ended = {"total": 450.0, "decision": "approve", "po": _order_number(request), "supplier_checks": 3}
    histories = []
    for side in (python, requests):
        handle = await side.start(request)  # the same request again, once the first has ended
        assert await side.result(handle, SUPPLIER_WAITS) == {"request": request.request_id, **ended}
        assert await handle.query("stage") == "completed"
        assert _supplier_asked(request) == 3  # loop 2 asked until the supplier confirmed
        histories.append(asked(await handle.fetch_history()))
    said = _same(histories)
    assert _labels(said) == [
        "Loop: check item 1 of 3 (SKU-0)",
        "Loop: check item 2 of 3 (SKU-1)",
        "Loop: check item 3 of 3 (SKU-2)",
        "Branch: $450.00 under $1,000, approve by policy",
        "Order $450.00 from the supplier",
        "Loop: supplier check 1",
        "Loop: supplier check 2",
        "Loop: supplier check 3",
        "Tell the requester: ordered",
    ]
    waits = [("timer", "Wait before supplier check 2", 2.0), ("timer", "Wait before supplier check 3", 2.0)]
    assert _timers(said) == waits


async def test_a_large_request_asks_a_manager_the_same_question(requests: Requests, python: Requests) -> None:
    request = _request(600)
    histories = []
    for side in (python, requests):
        handle = await side.start(request)
        assert await _wait_for_question(handle) == {
            "question": "Branch: $1,800.00 is at or over the $1,000 limit. "
            f"Approve {request.request_id} for pat@example.com?",
            "options": ["approve", "reject"],
            "timeout_seconds": 300.0,
        }
        assert await handle.query("stage") == "waiting for a manager"
        assert await handle.execute_update("decide", "approve", result_type=str) == "recorded: approve"
        result = await side.result(handle, SUPPLIER_WAITS)
        assert (result["decision"], result["total"], result["po"]) == ("approve", 1800.0, _order_number(request))
        assert await handle.query("awaiting") is None
        assert _supplier_asked(request) == 3
        histories.append(asked(await handle.fetch_history()))
    said = _same(histories)
    assert "Order $1,800.00 from the supplier" in _labels(said)


async def test_a_decision_is_refused_in_the_same_words_and_a_no_ends_the_request(
    requests: Requests, python: Requests
) -> None:
    request = _request(2000, items=1, step_seconds=0.5)
    refusals, histories = [], []
    for side in (python, requests):
        handle = await side.start(request)
        early = await _refused(handle, "approve")  # while the one line is being checked
        await _wait_for_question(handle)
        wrong = await _refused(handle, "maybe")
        assert await handle.execute_update("decide", "reject", result_type=str) == "recorded: reject"
        assert await side.result(handle) == {"request": request.request_id, "total": 2000.0, "decision": "reject"}
        assert await handle.query("stage") == "rejected"
        refusals.append((early, wrong))
        histories.append(asked(await handle.fetch_history()))
    assert refusals[1] == refusals[0]
    assert refusals[1][0] == ("nothing is waiting for a decision", "ValueError")
    assert refusals[1][1] == ("'maybe' is not one of ['approve', 'reject']", "ValueError")
    said = _same(histories)
    assert _labels(said) == ["Loop: check item 1 of 1 (SKU-0)", "Tell the requester: rejected"]
    told = [entry for entry in said if entry[:2] == ("step", "notify")]
    assert told[0][3][1] == "request for $2,000.00 rejected"
    assert _supplier_asked(request) == 0  # nothing was ordered


async def test_nobody_deciding_rejects_at_the_deadline_the_same_way(requests: Requests, python: Requests) -> None:
    request = _request(600, timeout=86_400)  # a day, which the test server skips
    histories = []
    for side in (python, requests):
        handle = await side.start(request)
        ended = await side.result(handle, 86_401)
        assert ended == {"request": request.request_id, "total": 1800.0, "decision": "reject"}
        histories.append(asked(await handle.fetch_history()))
    said = _same(histories)
    question = f"Branch: $1,800.00 is at or over the $1,000 limit. Approve {request.request_id} for pat@example.com?"
    assert _timers(said) == [("timer", f"deadline for: {question}", 86_400.0)]


async def test_the_loop_checks_every_item_and_adds_the_same_total(requests: Requests, python: Requests) -> None:
    request = _request(100, items=5)
    histories = []
    for side in (python, requests):
        handle = await side.start(request)
        assert (await side.result(handle, SUPPLIER_WAITS))["total"] == 500.0
        assert _supplier_asked(request) == 3
        histories.append(asked(await handle.fetch_history()))
    said = _same(histories)
    checked = [entry for entry in said if entry[:2] == ("step", "check_item")]
    assert [entry[3][0]["sku"] for entry in checked] == [f"SKU-{number}" for number in range(5)]


async def test_prices_that_end_between_two_cents_round_to_the_same_cent(requests: Requests, python: Requests) -> None:
    lines = [(1, 0.125), (3, 0.125), (1, 2.675), (1, 1.005), (7, 19.99), (3, 33.335), (2, 0.0049), (1, 123.455)]
    request = _request_for([LineItem(f"SKU-{number}", *line) for number, line in enumerate(lines)])
    totals = [round(quantity * price, 2) for quantity, price in lines]
    assert totals[:4] == [0.12, 0.38, 2.67, 1.0]  # to the even cent, and by what the number is, not what it reads
    total = 0.0
    for line_total in totals:
        total += line_total  # one after the other, as the workflow adds them
    histories = []
    for side in (python, requests):
        handle = await side.start(request)
        assert (await side.result(handle, SUPPLIER_WAITS))["total"] == round(total, 2)
        assert _supplier_asked(request) == 3
        histories.append(asked(await handle.fetch_history()))
    said = _same(histories)
    results = [entry[1][0] for entry in said if entry[0] == "result"]
    assert [result["line_total"] for result in results[: len(lines)]] == totals


async def test_both_languages_ask_one_supplier_and_neither_loses_a_question(
    requests: Requests, python: Requests
) -> None:
    ours = [_request(20 + number, items=1) for number in range(6)]
    theirs = [dataclasses.replace(request, request_id=f"{request.request_id}-b") for request in ours]
    handles = [await python.start(request) for request in ours]
    handles += [await requests.start(request) for request in theirs]
    results = await asyncio.gather(python.result(handles[0], SUPPLIER_WAITS), *map(python.result, handles[1:]))
    assert [result["supplier_checks"] for result in results] == [3] * 12
    for request in ours + theirs:
        assert _supplier_asked(request) == 3, f"the supplier counted every question about {request.request_id}"


async def test_a_request_cancelled_while_it_waits_for_a_manager_ends_as_cancelled(
    requests: Requests, python: Requests
) -> None:
    request = _request(600, timeout=3600)
    histories = []
    for side in (python, requests):
        handle = await side.start(request)
        await _wait_for_question(handle)
        await handle.cancel()
        assert await _cancelled(handle) == "CANCELED"
        assert await handle.query("awaiting") is None
        histories.append(asked(await handle.fetch_history()))
    said = _same(histories)
    assert said[-1] == ("cancelled",)
    assert _supplier_asked(request) == 0


async def test_the_start_program_makes_the_request_that_pythons_makes(env: WorkflowEnvironment, java: str) -> None:
    nobody = f"purchases-nobody-{uuid.uuid4().hex[:8]}"  # no worker: the request only has to be started
    async with java_program(env, "purchase.Start", "--items", "7", "--unit-price", "600", "--queue", nobody) as start:
        printed = await said_to_the_end(start)
    started = re.fullmatch(r"started (purchase-\d{6}): 7 items at \$600\.00", printed[0])
    assert started, printed
    handle = env.client.get_workflow_handle(started[1])
    try:
        assert printed[1:] == [f"  see it: {workflow_url(env.client.namespace, started[1])}"]
        first = (await handle.fetch_history()).events[0].workflow_execution_started_event_attributes
        assert (first.workflow_type.name, first.task_queue.name) == ("PurchaseWorkflow", nobody)
        ours = dataclasses.replace(make_request(7, 600.0), request_id=started[1])
        assert json.loads(first.input.payloads[0].data) == dataclasses.asdict(ours)
    finally:
        await handle.terminate()


async def test_the_java_worker_has_pythons_name_and_its_steps_print_pythons_lines(
    env: WorkflowEnvironment, java: str, python: Requests, supplier: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    request = _request(150, items=2)
    async with java_program(env, "purchase.Worker", PURCHASE_STATE=str(supplier)) as worker:
        address = env.client.service_client.config.target_host
        assert await said_until(worker, "polling task queue") == (
            f"worker b1 polling task queue '{JAVA_QUEUE}' on {address} (namespace {env.client.namespace}), "
            "5 activities at a time. Ctrl-C kills it; SIGTERM drains it."
        )
        there = Requests(env, JAVA_QUEUE, None)
        await there.result(await there.start(request), SUPPLIER_WAITS)
        assert _supplier_asked(request) == 3
        worker.terminate()
        printed = await said_to_the_end(worker)
    assert printed[-2:] == ["worker b1: SIGTERM, finishing running steps (up to 30 s)", "worker b1 stopped cleanly"]
    capsys.readouterr()
    await python.result(await python.start(request), SUPPLIER_WAITS)
    assert _supplier_asked(request) == 3
    lines = [line for line in capsys.readouterr().out.splitlines() if line.startswith(request.request_id)]
    number = _order_number(request)
    assert lines == [
        f"{request.request_id}  check_item           SKU-0: 1 x $150.00 = $150.00, in stock",
        f"{request.request_id}  check_item           SKU-1: 1 x $150.00 = $150.00, in stock",
        f"{request.request_id}  record_auto_approval $300.00 is under $1,000: approved by policy",
        f"{request.request_id}  place_order          sent {number} for $300.00",
        f"{request.request_id}  supplier_status      {number}: pending (check 1)",
        f"{request.request_id}  supplier_status      {number}: pending (check 2)",
        f"{request.request_id}  supplier_status      {number}: confirmed (check 3)",
        f"{request.request_id}  notify               emailed pat@example.com: {number} confirmed by the supplier",
    ]
    assert [line for line in printed if line.startswith(request.request_id)] == lines


async def test_a_request_cancelled_in_the_middle_of_a_step_ends_as_cancelled(
    requests: Requests, python: Requests
) -> None:
    request = _request(150, items=1, step_seconds=2.0)
    histories = []
    for side in (python, requests):
        handle = await side.start(request)
        await _wait_for_step(handle, "check_item")
        await handle.cancel()
        assert await _cancelled(handle) == "CANCELED"
        histories.append(asked(await handle.fetch_history()))
    said = _same(histories)
    assert [entry[0] for entry in said] == ["step", "tries", "cancelled"]
