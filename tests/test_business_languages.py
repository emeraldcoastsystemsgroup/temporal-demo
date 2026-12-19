"""The business processes in Java, against those in Python: across the same real services, each must go the same way.

Each test runs three times: the workflows and the steps in Java; the workflows in Java with the steps in Python; and
the workflows in Python with the steps in Java. The fourth pairing, all in Python, is ``tests/test_business.py``, and
here it is what the others are compared with: a process that both languages carry out must ask for the same steps with
the same labels, input, timeouts and retry rule, wait for the same timers, and end with the same result.

Nothing is replaced. The services answer over HTTP and keep their own databases, their messages reach the workflows
through the webhooks service, and the finance system listens on a socket file, as the real one does. Three Java workers
run, one for each role, on the task queues of the Python workers with ``-java`` at their end.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import re
import threading
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
import uvicorn
from temporalio.client import (
    Client,
    WorkflowFailureError,
    WorkflowHandle,
    WorkflowUpdateFailedError,
    WorkflowUpdateStage,
)
from temporalio.exceptions import ActivityError, ApplicationError, CancelledError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from business.activities import BY_QUEUE
from business.onboarding import OnboardingResult
from business.order_to_cash import OrderResult
from business.shared import FINANCE, GENERAL, PAYMENTS, Application, Line, SalesOrder, Subscription
from business.start import laptops
from business.subscription import SubscriptionResult
from business.worker import WORKFLOWS
from tour.shared import workflow_url

from .company import KEY, Company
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

ENDING = {"python": "", "java": "-java"}
"""What a language's task queues have at their end."""

ROLES = {"general": GENERAL, "payments": PAYMENTS, "finance": FINANCE}
"""The roles of the business worker, and the task queue of each in Python."""

PAIRINGS = [("java", "java"), ("java", "python"), ("python", "java")]
"""Which language runs the workflows, and which runs the steps."""

KINDS: dict[type, tuple[str, type, str]] = {
    SalesOrder: ("OrderToCashWorkflow", OrderResult, "order_id"),
    Application: ("OnboardingWorkflow", OnboardingResult, "customer_id"),
    Subscription: ("SubscriptionWorkflow", SubscriptionResult, "subscription_id"),
}
"""For each input: the workflow's name, its result, and the field that holds the business key."""

NUMBERS = [(r"TRK-\d{6}", "TRACKING"), (r"ch-\d+", "CHARGE"), (r"\b19\d{8}\b", "DOCUMENT")]
"""What the systems hand out, one after another: a tracking number, a charge's id, a document number."""

Process = SalesOrder | Application | Subscription
Run = WorkflowHandle[Any, Any]
Told = tuple[list[Any], list[Any]]


class CompanyOnASocket(Company):
    """Every system, with the finance system on a socket file as well: that is where its worker finds the real one."""

    def __init__(self, folder: Path) -> None:
        """Prepare every service.

        Args:
            folder: Where each of them keeps its database.
        """
        super().__init__(folder)
        self._listening: list[threading.Thread] = []

    def listen(self, system: str, file: Path) -> str:
        """Serve one system on a socket file too. It stays the same system, with the same database and faults.

        Args:
            system: The service.
            file: The socket file to make.

        Returns:
            The address a worker is given for it.
        """
        server = uvicorn.Server(uvicorn.Config(self._services[system].api, uds=str(file), log_level="warning"))
        self._listening.append(threading.Thread(target=server.run, daemon=True))
        self._listening[-1].start()
        while not server.started:
            time.sleep(0.01)
        self._servers.append(server)
        return f"unix:{file}"

    def stop(self) -> None:
        """Stop them all, and wait until nobody listens on a socket file any more.

        The wait is so that no server thread of this file is still running when Python itself ends.
        """
        super().stop()
        for thread in self._listening:
            thread.join(10)

    def settings(self, ledger: str) -> dict[str, str]:
        """Say what a worker needs in its environment to reach the systems.

        Args:
            ledger: The address of the finance system.

        Returns:
            The variables, by name.
        """
        found = {f"{name.upper()}_URL": url for name, url in self.urls.items()}
        return {**found, "LEDGER_URL": ledger, "PAYMENTS_KEY": KEY}


class JavaWorkers:
    """The Java workers of this file, one for each role."""

    def __init__(self, env: WorkflowEnvironment, settings: dict[str, str]) -> None:
        """Prepare them.

        Args:
            env: The test's Temporal Service.
            settings: Where the systems are, and the payment provider's key.
        """
        self._env, self._settings = env, settings
        self._running: dict[str, AsyncExitStack] = {}

    async def start(self, role: str, **changes: str) -> None:
        """Start the worker of one role on its task queue.

        Args:
            role: ``general``, ``payments`` or ``finance``.
            **changes: Settings that differ from the usual ones for this worker.
        """
        queue = ROLES[role] + ENDING["java"]
        stack = AsyncExitStack()
        settings = {**self._settings, **changes}
        worker = java_worker(self._env, "business.Worker", "--role", role, "--queue", queue, **settings)
        await stack.enter_async_context(worker)
        self._running[role] = stack

    async def stop(self, role: str) -> None:
        """Kill the worker of one role.

        Args:
            role: ``general``, ``payments`` or ``finance``.
        """
        await self._running.pop(role).aclose()

    async def stop_all(self) -> None:
        """Kill every worker that runs."""
        for role in list(self._running):
            await self.stop(role)


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone (see ``own_server``), whose clock moves on only when a test says so.

    Left to skip time by itself whenever a result is awaited, the server's clock now and then ends years further on
    than the run needed, and a Java worker takes no more steps once that clock is centuries ahead of its own. Here a
    test whose process waits for days says so (``days_pass``), and the clock moves that far and no further.
    """
    async with own_server() as environment:
        with environment.auto_time_skipping_disabled():
            yield environment


@pytest.fixture(scope="module")
def systems(
    env: WorkflowEnvironment, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[tuple[CompanyOnASocket, dict[str, str]]]:
    """Run every system for the length of this file's tests; yields them and the settings of a worker."""
    company = CompanyOnASocket(tmp_path_factory.mktemp("company"))
    company.start(env.client)
    ledger = company.listen("ledger", company.folder / "ledger.sock")
    yield company, company.settings(ledger)
    company.stop()


@pytest.fixture(autouse=True)
def company(
    systems: tuple[CompanyOnASocket, dict[str, str]], monkeypatch: pytest.MonkeyPatch
) -> Iterator[CompanyOnASocket]:
    """Every system, well, and known to the Python steps as it is to the Java workers."""
    running, settings = systems
    for name, value in settings.items():
        monkeypatch.setenv(name, value)
    yield running
    running.well()


@pytest.fixture(scope="module")
async def java(
    env: WorkflowEnvironment, systems: tuple[CompanyOnASocket, dict[str, str]]
) -> AsyncIterator[JavaWorkers]:
    """Run the three business workers in Java for the tests of this file."""
    if missing := java_missing():
        pytest.skip(missing)
    workers = JavaWorkers(env, systems[1])
    try:
        for role in ROLES:
            await workers.start(role)
        yield workers
    finally:
        await workers.stop_all()


@asynccontextmanager
async def python_worker(client: Client, queue: str) -> AsyncIterator[None]:
    """Run a Python worker on one of the business's queues.

    Args:
        client: The connection to the test's Temporal Service.
        queue: The queue it takes work from.
    """
    workflows: list[type] = WORKFLOWS if queue == GENERAL else []
    async with Worker(client, task_queue=queue, workflows=workflows, activities=BY_QUEUE[queue]):
        yield


@dataclass(frozen=True)
class Side:
    """Where processes are started in one pairing of languages.

    Attributes:
        client: The connection to the test's Temporal Service.
        workflow: The language that runs the workflows.
        steps: The language that runs the steps.
        started: The processes started so far, here or on another side of the same test.
    """

    client: Client
    workflow: str
    steps: str
    started: list[Run]

    async def start(self, process: Process) -> Run:
        """Start a process: on the general queue of the workflows' language, with its steps sent to the other's.

        Args:
            process: The input of one of the three processes.

        Returns:
            The started process.
        """
        elsewhere = None if self.steps == self.workflow else GENERAL + ENDING[self.steps]
        return await self.start_on(process, elsewhere)

    async def start_on(self, process: Process, steps_queue: str | None) -> Run:
        """Start a process on the general queue of the workflows' language, with a memo that names a queue for steps.

        Args:
            process: The input of one of the three processes.
            steps_queue: The queue the memo names, or None for no memo.

        Returns:
            The started process.
        """
        name, result, key = KINDS[type(process)]
        handle = await self.client.start_workflow(
            name,
            process,
            id=getattr(process, key),
            task_queue=GENERAL + ENDING[self.workflow],
            memo=steps_on(steps_queue),
            result_type=result,
        )
        self.started.append(handle)
        return handle


async def until(check: Callable[[], Awaitable[Any]], seconds: float = 20) -> Any:
    """Ask again and again until the answer is true.

    Args:
        check: What to ask.
        seconds: How long to go on.

    Returns:
        The first answer that is true.

    Raises:
        AssertionError: It did not happen in time.
    """
    for _ in range(int(seconds / 0.05)):
        if found := await check():
            return found
        await asyncio.sleep(0.05)
    raise AssertionError("it never happened")


def new(kind: str) -> str:
    """Make an id that is not used yet.

    Args:
        kind: What it starts with.

    Returns:
        The id.
    """
    return f"{kind}-{uuid.uuid4().hex[:8]}"


async def closed(handle: Run, seconds: float = 60) -> str:
    """Wait for a process to end, in real time: the services' messages do not come faster when a test skips time.

    Args:
        handle: The process.
        seconds: How long to wait.

    Returns:
        How it ended: ``COMPLETED``, ``CANCELED``, ...
    """

    async def over() -> bool:
        """Check whether the process has closed."""
        return await how_it_ended(handle) != "RUNNING"

    await until(over, seconds)
    return await how_it_ended(handle)


async def days_pass(env: WorkflowEnvironment, handle: Run, seconds: float) -> None:
    """Move the test server's clock on, one wait of a process at a time, until the process has ended.

    Args:
        env: The test's Temporal Service.
        handle: The process.
        seconds: How long each of its waits is.

    Raises:
        AssertionError: It was still running after a dozen waits.
    """
    for _ in range(12):
        if await how_it_ended(handle) != "RUNNING":
            return
        await env.sleep(seconds)
        await asyncio.sleep(0.3)  # the steps between two waits take real time
    raise AssertionError("it never ended")


async def end(handle: Run) -> None:
    """End a process that a test left running: a subscription by its own update, anything else at once.

    Args:
        handle: The process.
    """
    description = await handle.describe()
    if description.status is None or description.status.name != "RUNNING":
        return
    if description.workflow_type == "SubscriptionWorkflow":
        with contextlib.suppress(Exception):  # a step cut off in the middle would stop the server from skipping time
            await asyncio.wait_for(handle.execute_update("cancel"), 10)
            await closed(handle, 20)
    if await how_it_ended(handle) == "RUNNING":
        await handle.terminate()


@pytest.fixture
async def started(env: WorkflowEnvironment) -> AsyncIterator[list[Run]]:
    """The processes of one test, with all three Python workers running; what is left of them is ended afterwards."""
    async with AsyncExitStack() as stack:
        for queue in ROLES.values():
            await stack.enter_async_context(python_worker(env.client, queue))
        handles: list[Run] = []
        yield handles
        for handle in handles:
            await end(handle)


def named(languages: tuple[str, str]) -> str:
    """Name a pairing in a test's id.

    Args:
        languages: The language of the workflows, and that of the steps.

    Returns:
        The name.
    """
    return f"{languages[0]} workflow, {languages[1]} steps"


@pytest.fixture(params=PAIRINGS, ids=named)
def pairing(request: pytest.FixtureRequest, env: WorkflowEnvironment, java: JavaWorkers, started: list[Run]) -> Side:
    """One pairing of languages for a test."""
    workflow, steps = request.param
    return Side(env.client, workflow, steps, started)


@pytest.fixture
def python(env: WorkflowEnvironment, started: list[Run]) -> Side:
    """The workflows and the steps in Python, to compare a pairing with."""
    return Side(env.client, "python", "python", started)


@pytest.fixture(scope="module")
def remembered() -> dict[str, Told]:
    """What each case asked for when Python ran all of it, so that the three pairings compare with one run."""
    return {}


async def told(handle: Run) -> Told:
    """List what a run asked for, without what differs from one run to the next.

    The run's id and the numbers that the systems hand out are replaced by a word. Two steps that a process asks for
    side by side end in either order, and a message arrives when it arrives, so results and messages are listed
    apart, in an order of their own.

    Args:
        handle: A process that has ended.

    Returns:
        The steps, the timers and the end, in the order of the history; and the results and the messages.
    """
    text = json.dumps(asked(await handle.fetch_history())).replace(handle.id, "ID")
    for pattern, word in NUMBERS:
        text = re.sub(pattern, word, text)
    said = json.loads(text)
    apart = ("result", "signal")
    in_order = [entry for entry in said if entry[0] not in apart]
    return in_order, sorted((entry for entry in said if entry[0] in apart), key=json.dumps)


async def in_python(case: str, carry_out: Callable[[], Awaitable[Run]], remembered: dict[str, Told]) -> Told:
    """Say what a case asked for when Python ran all of it. It is run the first time it is asked for.

    Args:
        case: The case's name.
        carry_out: Runs the case with the workflows and the steps in Python.
        remembered: What the earlier tests of this file found.

    Returns:
        What the run asked for.
    """
    if case not in remembered:
        remembered[case] = await told(await carry_out())
    return remembered[case]


async def queues(handle: Run) -> dict[str, str]:
    """Read which task queue a run asked for each of its steps on.

    Args:
        handle: The process.

    Returns:
        The task queue, by the step's name.
    """
    events = (await handle.fetch_history()).events
    steps = [event.activity_task_scheduled_event_attributes for event in events]
    return {step.activity_type.name: step.task_queue.name for step in steps if step.activity_type.name}


def labels(said: Told) -> list[str]:
    """List the labels of the steps a run asked for, in the order it asked.

    Args:
        said: What the run asked for.

    Returns:
        The labels.
    """
    return [entry[2] for entry in said[0] if entry[0] == "step"]


async def refused(handle: Run, update: str, value: str) -> tuple[str, str | None]:
    """Send an update that the process must refuse.

    Args:
        handle: The process.
        update: The update's name.
        value: What is sent with it.

    Returns:
        The message and the type of the refusal.
    """
    with pytest.raises(WorkflowUpdateFailedError) as refusal:
        await handle.execute_update(update, value)
    cause = refusal.value.cause
    assert isinstance(cause, ApplicationError)
    return cause.message, cause.type


def order(**changes: Any) -> SalesOrder:
    """Make an order for two laptops whose parcel arrives soon, and not before the order waits for it.

    Args:
        **changes: The fields that differ.

    Returns:
        The order.
    """
    return laptops(new("sale"), **{"delivery_seconds": 0.6, **changes})


def plan(**changes: Any) -> Subscription:
    """Make a subscription with very short months.

    Args:
        **changes: The fields that differ.

    Returns:
        The subscription.
    """
    return Subscription(new("subscription"), "Pat Lee", **{"month_seconds": 1, "grace_seconds": 20, **changes})


async def in_the_middle_of(stage: str, handle: Run) -> None:
    """Wait until an order is in the middle of one step: the step runs, and its first heartbeat has arrived.

    A step hears of a cancel with a heartbeat. Its first one goes out as it begins, and both SDKs send the next 2.4
    seconds later (four fifths of the heartbeat timeout). So a cancel that is sent after the first one reaches the step
    2.4 seconds into it in either language, and one that is sent before it would reach the step at once.

    Args:
        stage: Where the order is.
        handle: The order.
    """

    async def there() -> bool:
        """Check whether the order has come to the step, and the step has begun and has heartbeated."""
        pending = (await handle.describe()).raw_description.pending_activities
        begun = any(step.attempt and step.state == 2 and step.HasField("last_heartbeat_time") for step in pending)
        return begun and await handle.query("stage") == stage

    await until(there)


async def warm(side: Side) -> None:
    """Carry one order through on a side, so that every program on it has done each of its steps once.

    A Java program loads its classes when they are first used, so the first charge by a worker that has just started
    takes up to a second longer than every later one. A test that counts on a step of 1.5 seconds being over before
    its second heartbeat (``in_the_middle_of``) must not meet that.

    Args:
        side: Where the order is started.
    """
    handle = await side.start(order())
    assert await closed(handle) == "COMPLETED"


async def cancel_while(stage: str, handle: Run) -> None:
    """Cancel an order in the middle of one step, and wait for it to close.

    Args:
        stage: Where the order is when it is cancelled.
        handle: The order.
    """
    await in_the_middle_of(stage, handle)
    await handle.cancel()
    await closed(handle, 20)


# ------------------------------------------------------------------------------------------------ order to cash


async def an_order(side: Side, company: Company) -> Run:
    """Carry an order through, and check that every system has it once.

    Args:
        side: Where it is started.
        company: The systems.

    Returns:
        The order, which has ended.
    """
    sale = order()
    handle = await side.start(sale)
    assert await closed(handle) == "COMPLETED"
    result = await handle.result()
    assert (result.order_id, result.state, result.total, result.reason) == (sale.order_id, "completed", 2400.0, "")
    assert company.holds("inventory", sale.order_id) == [("2 x laptop", "reserved")]
    assert company.holds("payments", sale.order_id) == [("$2,400.00", "charged")]
    assert company.holds("shipping", sale.order_id) == [(result.tracking, "delivered")]
    assert company.holds("ledger", sale.order_id) == [(f"invoice {result.invoice}", "$2,400.00")]
    assert company.holds("notices", sale.order_id) == [(f"Delivered. Invoice {result.invoice}", "sent")]
    assert await handle.query("stage") == "completed"  # a worker replays the whole history to answer this
    ending = ENDING[side.steps]
    assert await queues(handle) == {
        "reserve_stock": GENERAL + ending,
        "charge_card": PAYMENTS + ending,
        "book_parcel": GENERAL + ending,
        "post_document": FINANCE + ending,
        "tell_customer": GENERAL + ending,
    }
    return handle


async def test_an_order_reaches_the_books_and_asks_for_the_same_steps_as_in_python(
    pairing: Side, python: Side, company: Company, remembered: dict[str, Told]
) -> None:
    theirs = await told(await an_order(pairing, company))
    assert theirs == await in_python("an order", lambda: an_order(python, company), remembered)
    assert labels(theirs) == [
        "Reserve the stock",
        "Charge the card, $2,400.00",
        "Book the parcel",
        "Post the invoice, $2,400.00",
        "Tell the customer it is done",
    ]


REFUSALS: dict[str, tuple[dict[str, Any], list[Line], str, list[tuple[str, str]], list[tuple[str, str]]]] = {
    "the carrier refuses at the end": (
        {"address": "Base 4, Antarctica"},
        [],
        "no delivery to Base 4, Antarctica",
        [("2 x laptop", "put back")],
        [("$2,400.00", "refunded")],
    ),
    "the card is declined": (
        {"card": "card-empty"},
        [],
        "there is not enough money on the card",
        [("2 x laptop", "put back")],
        [],
    ),
    "an item is out of stock": ({}, [Line("headset", 1, 80.0)], "not enough headset in stock", [], []),
}
"""Orders that a system refuses: what differs, more lines, the reason, and what the warehouse and the bank then hold."""


@pytest.mark.parametrize("refusal", REFUSALS)
async def test_a_refusal_is_taken_back_everywhere_in_the_same_order(
    refusal: str, pairing: Side, python: Side, company: Company, remembered: dict[str, Told]
) -> None:
    changes, more, reason, in_stock, at_the_bank = REFUSALS[refusal]

    async def carried_out(side: Side) -> Run:
        """Start the order, and check how it ended and what every system holds."""
        sale = order(**changes)
        sale.lines.extend(more)
        handle = await side.start(sale)
        assert await closed(handle) == "COMPLETED"
        result = await handle.result()
        assert (result.state, result.reason, result.tracking, result.invoice) == ("cancelled", reason, "", "")
        assert company.holds("inventory", sale.order_id) == in_stock
        assert company.holds("payments", sale.order_id) == at_the_bank
        assert company.holds("shipping", sale.order_id) == company.holds("ledger", sale.order_id) == []
        assert company.holds("notices", sale.order_id) == [(f"Cancelled: {reason}", "sent")]
        assert await handle.query("stage") == "cancelled"
        return handle

    theirs = await told(await carried_out(pairing))
    assert theirs == await in_python(refusal, lambda: carried_out(python), remembered)
    assert labels(theirs)[-1] == "Tell the customer it is cancelled"


async def test_a_cancel_while_the_card_is_charged_ends_refunded(
    pairing: Side, python: Side, company: Company, remembered: dict[str, Told]
) -> None:
    async def carried_out(side: Side) -> Run:
        """Cancel an order while the bank takes its time, and check that everything was taken back.

        The step hears of the cancel with its second heartbeat (``in_the_middle_of``), and the charge is made and
        answered before that. The order stops after it.
        """
        await warm(side)
        sale = order()
        company.slow("payments", 1.5)
        handle = await side.start(sale)
        await cancel_while("charging the card", handle)
        company.well()
        assert await how_it_ended(handle) == "CANCELED"
        with pytest.raises(WorkflowFailureError) as ended:
            await handle.result()
        assert isinstance(ended.value.cause, CancelledError)
        assert company.holds("inventory", sale.order_id) == [("2 x laptop", "put back")]
        assert company.holds("payments", sale.order_id) == [("$2,400.00", "refunded")]
        assert company.holds("shipping", sale.order_id) == []
        assert company.holds("notices", sale.order_id) == [("Cancelled: somebody cancelled it", "sent")]
        assert await handle.query("stage") == "cancelled"
        return handle

    theirs = await told(await carried_out(pairing))
    assert theirs == await in_python("a cancel while the card is charged", lambda: carried_out(python), remembered)
    assert labels(theirs) == [
        "Reserve the stock",
        "Charge the card, $2,400.00",
        "Undo: refund the card",
        "Undo: put the stock back",
        "Tell the customer it is cancelled",
    ]
    assert ["step cancelled"] not in theirs[0]  # the charge was answered before the step heard of the cancel


async def test_a_cancel_stops_a_step_that_takes_long_in_the_middle(
    pairing: Side, python: Side, company: Company, remembered: dict[str, Told]
) -> None:
    """A step that waits for a slow system heartbeats, hears of the cancel that way, and gives the call up."""

    async def carried_out(side: Side) -> Run:
        """Cancel an order while the bank takes longer than a heartbeat, and check that it was taken back."""
        sale = order()
        company.slow("payments", 4)
        handle = await side.start(sale)
        await in_the_middle_of("charging the card", handle)
        await handle.cancel()
        company.well()  # the charge under way keeps its time, and what the order does next is answered at once
        assert await closed(handle, 20) == "CANCELED"
        assert company.holds("inventory", sale.order_id) == [("2 x laptop", "put back")]
        assert company.holds("notices", sale.order_id) == [("Cancelled: somebody cancelled it", "sent")]
        assert await handle.query("stage") == "cancelled"
        return handle

    theirs = await told(await carried_out(pairing))
    assert theirs == await in_python("a cancel in the middle of a step", lambda: carried_out(python), remembered)
    charge = next(place for place, entry in enumerate(theirs[0]) if entry[:2] == ["step", "charge_card"])
    assert theirs[0][charge + 2] == ["step cancelled"]  # after the step and its retry rule


async def test_a_cancel_that_comes_while_the_carrier_books_is_too_late(pairing: Side, company: Company) -> None:
    await warm(pairing)
    sale = order()
    company.slow("shipping", 1.5)
    handle = await pairing.start(sale)
    await cancel_while("booking the parcel", handle)
    assert await handle.query("stage") == "completed"
    assert company.holds("inventory", sale.order_id) == [("2 x laptop", "reserved")]
    assert company.holds("payments", sale.order_id) == [("$2,400.00", "charged")]
    assert len(company.holds("ledger", sale.order_id)) == 1
    assert [what.split()[0] for what, _ in company.holds("notices", sale.order_id)] == ["Delivered."]
    if pairing.workflow == "python":
        assert (await handle.result()).state == "completed"
    else:
        # The one place where the two cannot be the same: the order went on to its invoice in both, and Java's SDK
        # ends every workflow that was asked to cancel as cancelled, whatever its code returns.
        assert await how_it_ended(handle) == "CANCELED"


async def test_a_worker_with_a_wrong_key_fails_the_order_with_the_provider_s_words(
    pairing: Side,
    python: Side,
    company: Company,
    java: JavaWorkers,
    monkeypatch: pytest.MonkeyPatch,
    remembered: dict[str, Told],
) -> None:
    """The provider answers 401 to the charge and to the refund that would take it back, so the order fails."""

    async def carried_out(side: Side) -> Run:
        """Start an order whose payments worker has a wrong key, and check what it failed with."""
        sale = order()
        handle = await side.start(sale)
        assert await closed(handle) == "FAILED"
        with pytest.raises(WorkflowFailureError) as ended:
            await handle.result()
        step = ended.value.cause
        assert isinstance(step, ActivityError)
        refusal = step.cause
        assert isinstance(refusal, ApplicationError)
        assert (refusal.message, refusal.type) == ("the API key is missing or wrong", "NotAllowed")
        assert refusal.non_retryable
        assert company.holds("payments", sale.order_id) == []
        return handle

    monkeypatch.setenv("PAYMENTS_KEY", "wrong")
    if pairing.steps == "java":
        await java.stop("payments")
        await java.start("payments", PAYMENTS_KEY="wrong")
    try:
        theirs = await told(await carried_out(pairing))
        ours = await in_python("a wrong key", lambda: carried_out(python), remembered)
    finally:
        if pairing.steps == "java":
            await java.stop("payments")
            await java.start("payments")
    assert theirs == ours
    assert labels(theirs)[:2] == ["Reserve the stock", "Charge the card, $2,400.00"]


class Silent:
    """A system that takes every request and hangs up without an answer, and counts how often it was asked."""

    def __init__(self) -> None:
        """Start with nothing asked."""
        self.asked = 0

    async def hang_up(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Read one whole request, count it, and close the connection.

        Args:
            reader: What the caller sends.
            writer: Where an answer would go.
        """
        with contextlib.suppress(asyncio.IncompleteReadError, ConnectionError):
            head = await reader.readuntil(b"\r\n\r\n")
            length = re.search(rb"(?i)content-length: *(\d+)", head)
            await reader.readexactly(int(length[1]) if length else 0)
            self.asked += 1
        writer.close()


async def test_a_request_that_gets_no_answer_is_sent_once_for_each_try(
    pairing: Side, python: Side, java: JavaWorkers, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Java's own HTTP client sends a request a second time by itself when no answer comes. A step must not."""
    silent = Silent()
    server = await asyncio.start_server(silent.hang_up, "127.0.0.1", 0)
    address = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"

    async def carried_out(side: Side) -> tuple[int, int, str, str]:
        """Start an order whose warehouse never answers; say how often it was tried and asked, and the failure."""
        before = silent.asked
        handle = await side.start(order())

        async def tried_three_times() -> Any:
            """Find the step once its third try has begun."""
            pending = (await handle.describe()).raw_description.pending_activities
            return next((step for step in pending if step.attempt >= 3), None)

        step = await until(tried_three_times)
        await handle.terminate()
        failure = step.last_failure
        return step.attempt, silent.asked - before, failure.message, failure.application_failure_info.type

    monkeypatch.setenv("INVENTORY_URL", address)
    if pairing.steps == "java":
        await java.stop("general")
        await java.start("general", INVENTORY_URL=address)
    try:
        tries, asked_for, message, kind = await carried_out(pairing)
        in_python_s = await carried_out(python)
    finally:
        if pairing.steps == "java":
            await java.stop("general")
            await java.start("general")
        server.close()
        await server.wait_closed()
    assert tries - 1 <= asked_for <= tries  # the third try may not have asked yet
    assert in_python_s[0] - 1 <= in_python_s[1] <= in_python_s[0]
    assert (message, kind) == in_python_s[2:]
    assert kind == "Unreachable" and message.startswith("inventory cannot be reached: ")


@pytest.mark.parametrize("workflow", ["java", "python"])
async def test_a_queue_of_another_name_takes_every_step(
    workflow: str, env: WorkflowEnvironment, java: JavaWorkers, started: list[Run], company: Company
) -> None:
    """A memo that names a queue of the business sends each step to that role's queue; any other name is one queue."""
    queue = new("every-step")
    every_step = [step for steps in BY_QUEUE.values() for step in steps]
    sale = order()
    async with Worker(env.client, task_queue=queue, activities=every_step):
        handle = await Side(env.client, workflow, workflow, started).start_on(sale, queue)
        assert await closed(handle) == "COMPLETED"
    assert (await handle.result()).state == "completed"
    assert set((await queues(handle)).values()) == {queue}
    assert len(company.holds("ledger", sale.order_id)) == 1


@pytest.mark.parametrize("system", ["inventory", "payments", "shipping", "notices", "ledger"])
async def test_a_lost_reply_never_does_the_work_twice(
    system: str, pairing: Side, python: Side, company: Company, remembered: dict[str, Told]
) -> None:
    async def carried_out(side: Side) -> Run:
        """Carry an order through while one system loses two replies, and count what every system holds."""
        sale = order()
        company.fault(system, "lose_replies", times=2)
        handle = await side.start(sale)
        assert await closed(handle) == "COMPLETED"
        for name in ("inventory", "payments", "shipping", "notices", "ledger"):
            assert len(company.holds(name, sale.order_id)) == 1, name
        return handle

    # The carrier's message is on its way from the first request, so it is there before the third one is answered,
    # and the order then waits for nothing: the case is compared with itself in Python, not with an order gone well.
    theirs = await told(await carried_out(pairing))
    assert theirs == await in_python(f"a lost reply: {system}", lambda: carried_out(python), remembered)


async def test_a_system_that_is_down_is_waited_for(
    pairing: Side, python: Side, company: Company, remembered: dict[str, Told]
) -> None:
    sale = order()
    company.fault("shipping", "down", times=2)
    handle = await pairing.start(sale)
    assert await closed(handle) == "COMPLETED"
    assert (await handle.result()).state == "completed"
    assert await told(handle) == await in_python("an order", lambda: an_order(python, company), remembered)


async def test_a_message_that_comes_twice_counts_once(
    pairing: Side, python: Side, company: Company, remembered: dict[str, Told]
) -> None:
    sale = order()
    company.fault("shipping", "repeat_messages")
    handle = await pairing.start(sale)
    assert await closed(handle) == "COMPLETED"
    assert len(company.holds("ledger", sale.order_id)) == 1
    theirs, ours = await told(handle), await in_python("an order", lambda: an_order(python, company), remembered)
    assert theirs[0] == ours[0]
    messages = [entry for entry in theirs[1] if entry[0] == "signal"]
    assert len(messages) == 2 and messages[0] == messages[1]


async def test_a_message_that_never_comes_is_asked_for(
    pairing: Side, python: Side, company: Company, remembered: dict[str, Told]
) -> None:
    async def carried_out(side: Side) -> Run:
        """Carry an order through whose carrier never says that the parcel has arrived."""
        sale = order(message_seconds=1)
        company.fault("shipping", "lose_messages")
        handle = await side.start(sale)
        assert await closed(handle) == "COMPLETED"
        assert (await handle.result()).state == "completed"
        return handle

    theirs = await told(await carried_out(pairing))
    assert theirs == await in_python("no message", lambda: carried_out(python), remembered)
    assert "No message: ask the carrier" in labels(theirs)
    assert not [entry for entry in theirs[1] if entry[0] == "signal"]


@pytest.mark.parametrize("languages", PAIRINGS, ids=named)
async def test_work_for_a_finance_worker_that_is_away_waits(
    languages: tuple[str, str], env: WorkflowEnvironment, java: JavaWorkers, company: Company
) -> None:
    """The finance worker is offline: the order ships, and its invoice is posted when the worker is back."""
    workflow, steps = languages
    sale = order()
    side = Side(env.client, workflow, steps, [])
    async with python_worker(env.client, GENERAL), python_worker(env.client, PAYMENTS):
        if steps == "java":
            await java.stop("finance")
        try:
            handle = await side.start(sale)

            async def posting() -> bool:
                """Check whether the order waits for the finance worker."""
                return bool(await handle.query("stage") == "posting the invoice")

            await until(posting)
            await asyncio.sleep(0.5)
            assert company.holds("ledger", sale.order_id) == []
            assert await how_it_ended(handle) == "RUNNING"
            if steps == "python":
                async with python_worker(env.client, FINANCE):
                    assert await closed(handle) == "COMPLETED"
        finally:
            if steps == "java":
                await java.start("finance")
        try:
            assert await closed(handle) == "COMPLETED"
        finally:
            await end(handle)
    assert (await handle.result()).state == "completed"
    assert len(company.holds("ledger", sale.order_id)) == 1


# ------------------------------------------------------------------------------------------------ onboarding


async def test_a_clear_applicant_becomes_a_customer(
    pairing: Side, python: Side, company: Company, remembered: dict[str, Told]
) -> None:
    async def carried_out(side: Side) -> Run:
        """Take an applicant through, and check the result and what the systems hold."""
        who = Application(new("customer"), "Pat Lee")
        handle = await side.start(who)
        assert await closed(handle) == "COMPLETED"
        result = await handle.result()
        assert (result.customer_id, result.state, result.reason) == (who.customer_id, "customer", "")
        assert company.holds("customers", who.customer_id) == [("Pat Lee", "active")]
        assert company.holds("identity", who.customer_id) == [("Pat Lee", "97% match")]
        assert [state for _, state in company.holds("ledger", who.customer_id)] == ["posted"]
        assert company.holds("notices", who.customer_id) == [("Welcome, Pat Lee", "sent")]
        assert await handle.query("stage") == "customer"
        return handle

    theirs = await told(await carried_out(pairing))
    assert theirs == await in_python("a clear applicant", lambda: carried_out(python), remembered)
    assert labels(theirs) == [
        "Open the customer record",
        "Start the identity check",
        "Look up the sanctions list",
        "Activate the customer",
        "Create the finance record",
        "Say welcome",
    ]


@pytest.mark.parametrize(("choice", "state"), [("accept", "customer"), ("decline", "declined")])
async def test_a_person_decides_about_an_unclear_one(
    choice: str, state: str, pairing: Side, python: Side, company: Company, remembered: dict[str, Told]
) -> None:
    async def carried_out(side: Side) -> Run:
        """Take an unclear applicant to the review, decide, and check how it ended."""
        who = Application(new("customer"), "Sam Rivera")
        handle = await side.start(who)
        question = await until(lambda: handle.query("awaiting"))
        assert question == {
            "question": "The identity check of Sam Rivera is a 61% match. Accept?",
            "options": ["accept", "decline"],
            "timeout_seconds": 300.0,
        }
        assert await handle.query("stage") == "waiting for a review"
        assert await handle.execute_update("decide", choice, result_type=str) == f"recorded: {choice}"
        assert await closed(handle) == "COMPLETED"
        result = await handle.result()
        assert (result.state, result.reason) == (state, "" if state == "customer" else "declined in the review")
        record = "active" if state == "customer" else "closed"
        assert company.holds("customers", who.customer_id) == [("Sam Rivera", record)]
        assert await handle.query("awaiting") is None
        return handle

    theirs = await told(await carried_out(pairing))
    assert theirs == await in_python(f"a review: {choice}", lambda: carried_out(python), remembered)
    timers = [entry[1:] for entry in theirs[0] if entry[0] == "timer"]
    assert timers[-1] == ["deadline for: The identity check of Sam Rivera is a 61% match. Accept?", 300.0]


async def test_nobody_on_the_sanctions_list_gets_in(
    pairing: Side, python: Side, company: Company, remembered: dict[str, Told]
) -> None:
    async def carried_out(side: Side) -> Run:
        """Take a listed applicant through, and check that the record is closed."""
        who = Application(new("customer"), "Victor Drago")
        handle = await side.start(who)
        assert await closed(handle) == "COMPLETED"
        result = await handle.result()
        assert (result.state, result.reason) == ("declined", "the name is on the sanctions list")
        assert company.holds("customers", who.customer_id) == [("Victor Drago", "closed")]
        assert company.holds("notices", who.customer_id) == [("We cannot open an account for you", "sent")]
        assert await handle.query("stage") == "declined"
        return handle

    theirs = await told(await carried_out(pairing))
    assert theirs == await in_python("on the sanctions list", lambda: carried_out(python), remembered)


async def test_missing_documents_are_asked_for_until_they_come(
    pairing: Side, python: Side, company: Company, remembered: dict[str, Told]
) -> None:
    async def carried_out(side: Side) -> Run:
        """Start an application without documents, send them after the first reminder, and wait for the customer."""
        who = Application(new("customer"), "Pat Lee", documents=False, reminder_seconds=4)
        handle = await side.start(who)

        async def reminded() -> bool:
            """Check whether the first reminder was sent."""
            return any("Reminder 1" in what for what, _ in company.holds("notices", who.customer_id))

        await until(reminded)
        company.post("identity", "/documents", {"reference": who.customer_id}, key=who.customer_id).raise_for_status()
        assert await closed(handle) == "COMPLETED"
        assert (await handle.result()).state == "customer"
        return handle

    theirs = await told(await carried_out(pairing))
    assert theirs == await in_python("documents that come late", lambda: carried_out(python), remembered)
    assert "Loop: reminder 1 of 3" in labels(theirs) and "Loop: reminder 2 of 3" not in labels(theirs)
    timers = [entry[1:] for entry in theirs[0] if entry[0] == "timer"]
    assert timers == [["Wait for the identity check (waiting for documents)", 4.0]] * 2


async def test_documents_that_never_come_end_it(
    pairing: Side, python: Side, company: Company, env: WorkflowEnvironment, remembered: dict[str, Told]
) -> None:
    async def carried_out(side: Side) -> Run:
        """Start an application whose documents never come, and let the days pass."""
        who = Application(new("customer"), "Pat Lee", documents=False, reminder_seconds=86400)
        handle = await side.start(who)
        await days_pass(env, handle, 86400)
        result = await handle.result()
        assert (result.state, result.reason) == ("declined", "the documents never came")
        reminders = [what for what, _ in company.holds("notices", who.customer_id) if "Reminder" in what]
        assert reminders == [f"Reminder {number}: please upload your documents" for number in (1, 2, 3)]
        return handle

    theirs = await told(await carried_out(pairing))
    assert theirs == await in_python("documents that never come", lambda: carried_out(python), remembered)
    assert len([entry for entry in theirs[0] if entry[0] == "timer"]) == 4


# ------------------------------------------------------------------------------------------------ subscription


async def at_stage(handle: Run, beginning: str) -> str:
    """Wait until a subscription says it is at a stage. By then it has asked for whatever that stage waits for.

    Args:
        handle: The subscription.
        beginning: What the stage begins with.

    Returns:
        The stage, with the plan and the money collected.
    """

    async def there() -> str:
        """Ask the subscription where it is."""
        stage = str(await handle.query("stage"))
        return stage if stage.startswith(beginning) else ""

    return str(await until(there))


async def test_every_month_is_billed_once(pairing: Side, company: Company) -> None:
    sub = plan(month_seconds=0.3)
    company.fault("payments", "lose_replies", times=1)
    handle = await pairing.start(sub)

    async def three_months() -> bool:
        """Check whether three invoices are posted."""
        return len(company.holds("ledger", sub.subscription_id)) >= 3

    await until(three_months)
    assert await handle.execute_update("cancel", result_type=str) == "cancelled"
    assert await closed(handle) == "COMPLETED"
    result = await handle.result()
    assert result.state == "cancelled" and result.months >= 3
    assert company.holds("payments", sub.subscription_id) == [("$20.00", "charged")] * result.months
    assert result.collected == 20.0 * result.months
    assert company.holds("customers", sub.subscription_id) == [("Pat Lee", "cancelled")]
    assert await handle.query("stage") == f"cancelled; basic plan, ${result.collected:,.2f} collected"


async def test_a_new_plan_costs_its_price_from_the_next_month(
    pairing: Side, python: Side, company: Company, remembered: dict[str, Told]
) -> None:
    async def carried_out(side: Side) -> Run:
        """Change the plan in the first month, look at the second month's charge, and cancel in the third's wait."""
        sub = plan(month_seconds=2)
        handle = await side.start(sub)
        assert await at_stage(handle, "month 1 is paid") == "month 1 is paid; basic plan, $20.00 collected"
        assert await handle.execute_update("change_plan", "pro", result_type=str) == "pro, $50.00 from next month"
        assert await at_stage(handle, "month 2 is paid") == "month 2 is paid; pro plan, $70.00 collected"
        charges = company.holds("payments", sub.subscription_id)
        assert charges == [("$20.00", "charged"), ("$50.00", "charged")]
        assert await refused(handle, "change_plan", "gold") == (
            "there is no plan 'gold'; choose one of basic, pro",
            "ValueError",
        )
        assert await handle.execute_update("cancel", result_type=str) == "cancelled"
        assert await closed(handle) == "COMPLETED"
        result = await handle.result()
        assert (result.state, result.months, result.collected) == ("cancelled", 2, 70.0)
        assert await handle.query("stage") == "cancelled; pro plan, $70.00 collected"
        return handle

    theirs = await told(await carried_out(pairing))
    assert theirs == await in_python("a new plan", lambda: carried_out(python), remembered)
    assert labels(theirs) == [
        "Open the customer record",
        "Switch the basic plan on",
        "Loop: month 1, charge $20.00",
        "Post the invoice",
        "Switch to the pro plan",
        "Loop: month 2, charge $50.00",
        "Post the invoice",
        "Switch the plan off",
        "Tell the customer",
    ]


async def test_a_plan_change_under_way_finishes_before_the_end_and_none_comes_after(
    pairing: Side, company: Company
) -> None:
    sub = plan(month_seconds=30)
    handle = await pairing.start(sub)
    await at_stage(handle, "month 1 is paid")
    changing = await handle.start_update(
        "change_plan", "pro", wait_for_stage=WorkflowUpdateStage.ACCEPTED, result_type=str
    )
    assert await handle.execute_update("cancel", result_type=str) == "cancelled"
    assert await refused(handle, "change_plan", "basic") == (
        "the subscription is ending: its plan can no longer change",
        "ValueError",
    )
    assert await changing.result() == "pro, $50.00 from next month"
    assert await closed(handle) == "COMPLETED"
    assert (await handle.result()).state == "cancelled"
    assert company.holds("customers", sub.subscription_id) == [("Pat Lee", "cancelled")]
    asked_for = labels(await told(handle))
    assert asked_for.index("Switch to the pro plan") < asked_for.index("Switch the plan off")


async def test_a_new_card_saves_a_declined_month(
    pairing: Side, python: Side, company: Company, remembered: dict[str, Told]
) -> None:
    refusal = "Your card was declined (the card has expired). Please give us another one."

    async def carried_out(side: Side) -> Run:
        """Start with an expired card, give another once the subscription waits for one, and cancel."""
        sub = plan(card="card-expired", month_seconds=3600)
        handle = await side.start(sub)

        async def waiting() -> bool:
            """Check whether the customer was asked for a card, and that step has ended."""
            asked_for_one = company.holds("notices", sub.subscription_id) == [(refusal, "sent")]
            return asked_for_one and not (await handle.describe()).raw_description.pending_activities

        await until(waiting)
        assert await handle.query("stage") == "month 1: the card was declined; basic plan, $0.00 collected"
        saved = await handle.execute_update("change_card", "card-good", result_type=str)
        assert saved == "the new card is used from now on"
        await at_stage(handle, "month 1 is paid")
        assert company.holds("payments", sub.subscription_id) == [("$20.00", "charged")]
        assert await handle.execute_update("cancel", result_type=str) == "cancelled"
        assert await closed(handle) == "COMPLETED"
        result = await handle.result()
        assert (result.state, result.months, result.collected) == ("cancelled", 1, 20.0)
        return handle

    theirs = await told(await carried_out(pairing))
    assert theirs == await in_python("a new card", lambda: carried_out(python), remembered)
    assert labels(theirs)[2:5] == [
        "Loop: month 1, charge $20.00",
        "Ask for another card",
        "Loop: month 1, charge $20.00, try 2",
    ]


async def test_a_card_that_stays_declined_ends_it(
    pairing: Side, python: Side, company: Company, env: WorkflowEnvironment, remembered: dict[str, Told]
) -> None:
    async def carried_out(side: Side) -> Run:
        """Start with an expired card and let the days of grace pass."""
        sub = plan(card="card-expired", grace_seconds=86400)
        handle = await side.start(sub)
        await days_pass(env, handle, 86400)
        result = await handle.result()
        assert (result.state, result.months, result.collected) == ("suspended", 1, 0)
        assert company.holds("payments", sub.subscription_id) == []
        assert company.holds("customers", sub.subscription_id) == [("Pat Lee", "suspended")]
        said = [what for what, _ in company.holds("notices", sub.subscription_id)]
        assert said[-1] == "Your plan is suspended: the card was declined" and len(said) == 4
        assert await handle.query("stage") == "suspended; basic plan, $0.00 collected"
        return handle

    theirs = await told(await carried_out(pairing))
    assert theirs == await in_python("a card that stays declined", lambda: carried_out(python), remembered)
    timers = [entry[1:] for entry in theirs[0] if entry[0] == "timer"]
    assert timers == [["Wait for another card", 86400.0]] * 2


# ------------------------------------------------------------------------------------------------ the programs


@pytest.mark.parametrize(("role", "slots"), [("general", 5), ("payments", 5), ("finance", 1)])
async def test_a_java_worker_takes_its_role_s_queue_and_the_finance_worker_one_step_at_a_time(
    role: str, slots: int, env: WorkflowEnvironment, java: JavaWorkers
) -> None:
    """Started as a person starts it, without a queue, a worker polls the Python queue's name with ``-java``."""
    address = env.client.service_client.config.target_host
    async with java_program(env, "business.Worker", "--role", role) as worker:
        said = await said_until(worker, "polling task queue")
    assert said.startswith(f"worker general polling task queue '{ROLES[role]}-java' on {address} ")
    assert f", {slots} activities at a time." in said


async def test_a_java_worker_refuses_a_role_it_does_not_know(env: WorkflowEnvironment, java: JavaWorkers) -> None:
    async with java_program(env, "business.Worker", "--role", "sales") as worker:
        said = await said_to_the_end(worker)
        assert worker.returncode == 2
    assert said[-1].endswith(
        "error: argument --role: invalid choice: 'sales' (choose from 'general', 'payments', 'finance')"
    )


STARTS: dict[str, tuple[tuple[str, ...], Callable[[str], Process]]] = {
    "order": (
        ("--address", "1 Main Street, Shelbyville", "--card", "card-empty"),
        lambda key: laptops(key, address="1 Main Street, Shelbyville", card="card-empty"),
    ),
    "customer": (("--name", "Kim Park"), lambda key: Application(key, "Kim Park")),
    "subscription": (
        ("--name", "Kim Park", "--card", "card-expired"),
        lambda key: Subscription(key, "Kim Park", card="card-expired"),
    ),
}
"""For each process that the start program knows: options for it, and what Python's program starts with them."""


@pytest.mark.parametrize("process", STARTS)
async def test_the_java_start_program_starts_what_python_s_starts(
    process: str, env: WorkflowEnvironment, java: JavaWorkers
) -> None:
    options, in_python_s = STARTS[process]
    nobody = new("business-nobody")  # no worker: the process only has to be started
    async with java_program(env, "business.Start", process, *options, "--queue", nobody) as program:
        printed = await said_to_the_end(program)
    kind = {"order": "sale"}.get(process, process)
    found = re.fullmatch(rf"started ({kind}-\d{{9}}): (\S+)", printed[-1])
    assert found, printed
    handle = env.client.get_workflow_handle(found[1])
    try:
        assert found[2] == workflow_url(env.client.namespace, found[1])
        ours = in_python_s(found[1])
        first = (await handle.fetch_history()).events[0].workflow_execution_started_event_attributes
        assert (first.workflow_type.name, first.task_queue.name) == (KINDS[type(ours)][0], nobody)
        assert json.loads(first.input.payloads[0].data) == dataclasses.asdict(ours)
    finally:
        await handle.terminate()


async def test_the_java_start_program_names_the_java_queue_when_told_no_other(
    env: WorkflowEnvironment, java: JavaWorkers, company: Company
) -> None:
    """Without ``--queue`` the order goes to the Java workers of this file, which carry it through."""
    async with java_program(env, "business.Start", "order") as program:
        printed = await said_to_the_end(program)
    found = re.fullmatch(r"started (sale-\d{9}): (\S+)", printed[-1])
    assert found, printed
    handle = env.client.get_workflow_handle(found[1], result_type=OrderResult)
    try:
        assert (await handle.describe()).task_queue == GENERAL + ENDING["java"]
        assert await closed(handle) == "COMPLETED"
        assert (await handle.result()).state == "completed"
        assert len(company.holds("ledger", found[1])) == 1
    finally:
        await end(handle)
