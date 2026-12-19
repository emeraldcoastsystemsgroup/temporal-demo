"""The five-step process and its five calls in Java, against those in Python: the same record must come out.

Each test of a whole contract runs three times: the workflow and the steps in Java; the workflow in Java with the steps
in Python; and the workflow in Python with the steps in Java. The fourth pairing, all in Python, is
``tests/test_pipeline.py``. One test asks each language for each of the five steps alone, with the same records.

The test server's clock moves only as far as a test asks (see ``env``). The test that cancels a contract in the middle
of a step is the last one: on the SDK's test server, a step that was cut off stops time skipping for good.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import pytest
from temporalio import activity, workflow
from temporalio.client import Client, WorkflowFailureError, WorkflowHandle
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError, CancelledError, RetryState
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from pipeline import activities as pipeline_activities
from pipeline.workflow import FiveStepProcess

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

JAVA_QUEUE = "five-steps-java"
"""The task queue a Java five-step worker polls when it is told no other: Python's, with the language at its end."""

CONTRACT = {
    "customer": "acme",
    "customer_id": "C-ACME",
    "credit_score": 720,
    "price": 1200.0,
    "contract_id": "K-ACME-001",
    "sent": True,
}
"""The record of the customer ``acme`` after the five steps."""

MISSING = {"python": "KeyError", "java": "java.lang.NullPointerException"}
"""The type of the failure of a step whose record lacks a field it needs, by the language that ran the step.

The five calls are existing code that knows nothing about Temporal, so each language fails in its own way and Temporal
records the name of its own error. The message is the same in both: the field's name in quotes.
"""


RETRIES = 16.0  # the waits of 1, 2, 4 and 8 s between the five tries of a step, and a little more


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone, in place of the session's (see ``own_server``), that skips time when told.

    Left to skip by itself while a result is awaited, the server's clock often ends ten years further on than the run
    needed: here, after every other contract. A Java worker takes no more steps once the server's clock is 292 years
    ahead of its own, so the thirtieth such result would end its work for the rest of the file. Here the one test whose
    run waits says for how long (``env.sleep``), and the clock moves that far and no further.
    """
    async with own_server() as environment:
        with environment.auto_time_skipping_disabled():
            yield environment


@pytest.fixture(scope="module")
async def java(env: WorkflowEnvironment) -> AsyncIterator[str]:
    """Run the five-step worker in Java for the tests of this file, its calls as short as Python's; yields its queue."""
    if missing := java_missing():
        pytest.skip(missing)
    async with java_worker(env, "pipeline.Worker", "--slots", "8", PIPELINE_CALL_SECONDS="0") as queue:
        yield queue


@dataclass(frozen=True)
class Contracts:
    """Where contracts are started in one pairing of languages.

    Attributes:
        client: The connection to the test's Temporal Service.
        queue: The task queue of the worker whose language runs the workflow.
        steps: The task queue of the worker whose language runs the steps, where it is another.
        steps_in: The language that runs the steps.
    """

    client: Client
    queue: str
    steps: str | None
    steps_in: str

    async def start(self, record: dict[str, Any], name: str) -> WorkflowHandle[Any, Any]:
        """Start a contract.

        Args:
            record: The record to start from.
            name: The workflow id.

        Returns:
            The contract's handle.
        """
        return await self.client.start_workflow(
            "FiveStepProcess", record, id=name, task_queue=self.queue, memo=steps_on(self.steps)
        )


PAIRINGS = [("java", "java"), ("java", "python"), ("python", "java")]
"""Which language runs the workflow, and which runs the steps."""


@pytest.fixture(params=PAIRINGS, ids=lambda pairing: f"{pairing[0]} workflow, {pairing[1]} steps")
def contracts(request: pytest.FixtureRequest, env: WorkflowEnvironment, java: str, pipeline_worker: str) -> Contracts:
    """One pairing of languages for a test."""
    queues = {"java": java, "python": pipeline_worker}
    runs, steps = (queues[language] for language in request.param)
    return Contracts(env.client, runs, None if steps == runs else steps, request.param[1])


@pytest.fixture
def python(env: WorkflowEnvironment, pipeline_worker: str) -> Contracts:
    """The workflow and the steps in Python, to compare a pairing with."""
    return Contracts(env.client, pipeline_worker, None, "python")


def _name() -> str:
    """Make a workflow id that no other test uses."""
    return f"contract-test-{uuid.uuid4().hex[:8]}"


@workflow.defn(sandboxed=False)
class OneStep:
    """Ask a worker for one of the five steps, once, and say what came back."""

    @workflow.run
    async def run(self, name: str, record: dict[str, Any], queue: str) -> dict[str, Any]:
        """Return the step's record, or the message and the type of its failure.

        Args:
            name: The step's name.
            record: The record to give it.
            queue: The task queue of the worker that has the step.

        Returns:
            ``record`` with what the step returned, or ``failed`` and ``type``.
        """
        once = RetryPolicy(maximum_attempts=1)
        try:
            done = await workflow.execute_activity(
                name, record, task_queue=queue, start_to_close_timeout=timedelta(seconds=30), retry_policy=once
            )
        except ActivityError as failed:
            assert isinstance(failed.cause, ApplicationError)
            return {"failed": failed.cause.message, "type": failed.cause.type}
        return {"record": done}


class Held:
    """The five steps as a test scripts them: each notes its name in the record, and one waits until it is let go."""

    def __init__(self, held: str) -> None:
        """Prepare the steps.

        Args:
            held: The step that stays in the middle of its work.
        """
        self.held = held
        self.begun, self.go_on = asyncio.Event(), asyncio.Event()

    def all(self) -> list[Callable[..., Any]]:
        """Make an activity for every step."""

        def make(name: str) -> Callable[..., Any]:
            """Make one step."""

            @activity.defn(name=name)
            async def step(record: dict[str, Any]) -> dict[str, Any]:
                """Add the step's name to the record, when it may."""
                if name == self.held:
                    self.begun.set()
                    await self.go_on.wait()
                return {**record, name: "done"}

            return step

        return [make(f"step{number}") for number in range(1, 6)]


async def test_five_steps_build_the_same_contract(contracts: Contracts, python: Contracts) -> None:
    name = _name()
    results, histories = [], []
    for side in (python, contracts):
        handle = await side.start({"customer": "acme"}, name)  # the same contract again, once the first has ended
        results.append(await handle.result())
        histories.append(asked(await handle.fetch_history()))
    assert results[0] == CONTRACT
    assert repr(results[1]) == repr(results[0])  # the fields in the same order, and 720 is not 720.0
    assert repr(histories[1]) == repr(histories[0])
    steps = [entry for entry in histories[1] if entry[0] == "step"]
    assert [entry[1] for entry in steps] == ["step1", "step2", "step3", "step4", "step5"]
    assert steps[0][2:] == (None, [{"customer": "acme"}], (30.0, 0.0), (1.0, 2.0, 100.0))
    assert [entry for entry in histories[1] if entry[0] == "tries"] == [("tries", 5, [])] * 5
    assert steps[4][3] == [{field: value for field, value in CONTRACT.items() if field != "sent"}]


async def test_a_record_keeps_everything_it_came_with(contracts: Contracts, python: Contracts) -> None:
    record = {
        "region": "Köln ÆØ 東京",
        "customer": "Straße 7",
        "discount": 0.1,
        "seats": 3,
        "budget": 2500.0,
        "notes": {"tags": ["new", None, True, 1.5, 2], "empty": {}},
    }
    name = _name()
    results, histories = [], []
    for side in (python, contracts):
        handle = await side.start(record, name)
        results.append(await handle.result())
        histories.append(asked(await handle.fetch_history()))
    added = {"customer_id": "C-STRASSE 7", "credit_score": 720, "price": 1200.0, "contract_id": "K-STRASSE 7-001"}
    assert results[0] == {**record, **added, "sent": True}
    assert list(results[0]) == sorted(results[0])  # Python's converter writes a record's fields by their names
    assert repr(results[1]) == repr(results[0])
    assert repr(histories[1]) == repr(histories[0])


async def test_a_record_without_a_customer_fails_the_first_step_five_times_and_then_the_run(
    env: WorkflowEnvironment, contracts: Contracts, python: Contracts
) -> None:
    name = _name()
    causes, histories = [], []
    for side in (python, contracts):
        handle = await side.start({"company": "acme"}, name)
        await env.sleep(RETRIES)
        with pytest.raises(WorkflowFailureError) as ended:
            await handle.result()
        step = ended.value.cause
        assert isinstance(step, ActivityError) and isinstance(step.cause, ApplicationError)
        assert step.retry_state == RetryState.MAXIMUM_ATTEMPTS_REACHED
        causes.append((step.cause.message, step.cause.type))
        assert await how_it_ended(handle) == "FAILED"
        history = await handle.fetch_history()
        started = [event for event in history.events if event.HasField("activity_task_started_event_attributes")]
        assert [event.activity_task_started_event_attributes.attempt for event in started] == [5]
        histories.append(asked(history))
    assert histories[1] == histories[0]
    assert [entry[:2] for entry in histories[1] if entry[0] == "step"] == [("step", "step1")]
    assert histories[1][-1] == ("failed", "Activity task failed", "")
    assert causes[0] == ("'customer'", MISSING["python"])
    assert causes[1] == ("'customer'", MISSING[contracts.steps_in])


async def test_each_of_the_five_calls_returns_in_java_what_it_returns_in_python(
    env: WorkflowEnvironment, java: str
) -> None:
    records: dict[str, list[dict[str, Any]]] = {
        "step1": [
            {"customer": "acme"},
            {"customer": "Straße 7", "notes": [1, 2.5, None, {"deep": True}]},
            {"customer": "new", "customer_id": "old", "after": 1},  # a field that is there keeps its place
            {"customer": ""},
            {"company": "acme"},
        ],
        "step2": [{}, {"credit_score": 100, "after": "it"}],
        "step3": [
            {"credit_score": 720},
            {"credit_score": 700},
            {"credit_score": 699},
            {"credit_score": 699.99},
            {"credit_score": 700.0, "price": 1.0},
            {"customer": "acme"},
        ],
        "step4": [{"customer_id": "C-ACME"}, {"customer_id": "C-"}, {"customer_id": "X"}, {"customer_id": ""}, {}],
        "step5": [{}, {"sent": False, "after": 0}],
    }
    needs = {"step1": "customer", "step3": "credit_score", "step4": "customer_id"}
    python = f"five-steps-alone-{uuid.uuid4().hex[:8]}"
    said: dict[str, list[Any]] = {name: [] for name in records}
    with ThreadPoolExecutor(max_workers=4) as pool:
        steps = pipeline_activities.ALL
        async with Worker(env.client, task_queue=python, workflows=[OneStep], activities=steps, activity_executor=pool):
            for name, given in records.items():
                for record in given:
                    ours, theirs = [
                        await env.client.execute_workflow(
                            OneStep.run, args=[name, record, queue], id=_name(), task_queue=python
                        )
                        for queue in (python, java)
                    ]
                    said[name].append(theirs)
                    if name in needs and needs[name] not in record:
                        assert ours == {"failed": f"'{needs[name]}'", "type": MISSING["python"]}, (name, record)
                        assert theirs == {"failed": f"'{needs[name]}'", "type": MISSING["java"]}, (name, record)
                    else:
                        assert "record" in ours and repr(theirs) == repr(ours), (name, record)
    assert said["step1"][2] == {"record": {"customer": "new", "customer_id": "C-NEW", "after": 1}}
    assert said["step3"][2] == {"record": {"credit_score": 699, "price": 1500.0}}
    assert said["step4"][2] == {"record": {"customer_id": "X", "contract_id": "K--001"}}


async def test_the_java_programs_have_pythons_names_and_print_what_pythons_print(
    env: WorkflowEnvironment, java: str, python: Contracts
) -> None:
    async with java_program(env, "pipeline.Worker", PIPELINE_CALL_SECONDS="0") as worker:
        address = env.client.service_client.config.target_host
        assert await said_until(worker, "polling task queue") == (
            f"worker p1 polling task queue '{JAVA_QUEUE}' on {address} (namespace {env.client.namespace}), "
            "5 activities at a time. Ctrl-C kills it; SIGTERM drains it."
        )
        for customer in ("acme", "O'Brien", 'Pat\'s "Tools" \\ 7'):
            given = [] if customer == "acme" else [customer]  # with no name the program takes acme
            async with java_program(env, "pipeline.Start", *given) as start:
                printed = await said_to_the_end(start)
            assert start.returncode == 0, printed
            ours = await (await python.start({"customer": customer}, _name())).result()
            assert printed == [f"result: {ours}"]  # what ``print("result:", ours)`` writes
            there = env.client.get_workflow_handle(f"contract-{customer}")
            first = (await there.fetch_history()).events[0].workflow_execution_started_event_attributes
            assert (first.workflow_type.name, first.task_queue.name) == ("FiveStepProcess", JAVA_QUEUE)


async def test_a_contract_cancelled_in_the_middle_of_a_step_ends_as_cancelled_in_both_languages(
    env: WorkflowEnvironment, java: str
) -> None:
    name, scripted = _name(), Held("step2")
    histories = []
    async with Worker(env.client, task_queue=name, workflows=[FiveStepProcess], activities=scripted.all()):
        for queue in (name, java):
            scripted.begun.clear()
            handle = await env.client.start_workflow(
                "FiveStepProcess", {"customer": "acme"}, id=name, task_queue=queue, memo=steps_on(name)
            )
            await asyncio.wait_for(scripted.begun.wait(), 20)
            await handle.cancel()
            with pytest.raises(WorkflowFailureError) as ended:
                await handle.result()
            assert isinstance(ended.value.cause, CancelledError)
            assert await how_it_ended(handle) == "CANCELED"
            histories.append(asked(await handle.fetch_history()))
        scripted.go_on.set()
    assert histories[1] == histories[0]
    assert [entry[:2] for entry in histories[1] if entry[0] in ("step", "result")] == [
        ("step", "step1"),
        ("result", [{"customer": "acme", "step1": "done"}]),
        ("step", "step2"),
    ]
    assert histories[1][-1] == ("cancelled",)
