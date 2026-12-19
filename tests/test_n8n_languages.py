"""The trial request that n8n starts, in Java against Python: the same record must come out.

Each test runs three times: the workflow and the steps in Java; the workflow in Java with the steps in Python; and the
workflow in Python with the steps in Java. Each is compared with the run all in Python. The steps call the same
services as in the cluster (``tests/company.py``); n8n's own part is the same file for both languages and is checked in
``tests/test_n8n.py``.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from typing import Any

import pytest
from temporalio.client import Client, WorkflowHandle
from temporalio.common import WorkflowIDConflictPolicy
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from n8n.activities import ALL
from n8n.shared import WORKFLOW, TrialRequest
from n8n.workflow import TrialRequestWorkflow

from .company import KEY, Company
from .languages import asked, java_missing, java_worker, own_server, steps_on


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone, whose clock moves in real time: the services answer in real time too."""
    async with own_server() as environment:
        with environment.auto_time_skipping_disabled():
            yield environment


@pytest.fixture(scope="module")
def company(env: WorkflowEnvironment, tmp_path_factory: pytest.TempPathFactory) -> Iterator[Company]:
    """Run every system for the length of this file's tests, and tell this process's steps where they are."""
    systems = Company(tmp_path_factory.mktemp("company"))
    systems.start(env.client)
    with pytest.MonkeyPatch.context() as patch:
        for name, url in systems.urls.items():
            patch.setenv(f"{name.upper()}_URL", url)
        patch.setenv("PAYMENTS_KEY", KEY)
        yield systems
    systems.stop()


@pytest.fixture(scope="module")
async def java(env: WorkflowEnvironment, company: Company) -> AsyncIterator[str]:
    """Run the trial-request worker in Java, told where the systems are; yields its queue."""
    if missing := java_missing():
        pytest.skip(missing)
    places = {f"{name.upper()}_URL": url for name, url in company.urls.items()}
    async with java_worker(env, "n8n.Worker", PAYMENTS_KEY=KEY, **places) as queue:
        yield queue


@pytest.fixture(scope="module")
async def python_worker(env: WorkflowEnvironment, company: Company) -> AsyncIterator[str]:
    """Run the trial-request worker in Python on a queue of its own; yields the queue."""
    queue = f"n8n-test-{uuid.uuid4().hex[:8]}"
    async with Worker(env.client, task_queue=queue, workflows=[TrialRequestWorkflow], activities=ALL):
        yield queue


@dataclass(frozen=True)
class Desk:
    """Where trial requests are started in one pairing of languages.

    Attributes:
        client: The connection to the test's Temporal Service.
        queue: The task queue of the worker whose language runs the workflow.
        steps: The task queue of the worker whose language runs the steps, where it is another.
    """

    client: Client
    queue: str
    steps: str | None

    async def start(self, trial: TrialRequest) -> WorkflowHandle[Any, Any]:
        """Start a request as n8n's HTTP Request node does: by the workflow's name, joining a run that is there.

        Args:
            trial: The request.

        Returns:
            The run.
        """
        return await self.client.start_workflow(
            WORKFLOW,
            trial,
            id=trial.reference,
            task_queue=self.queue,
            memo=steps_on(self.steps),
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
        )


PAIRINGS = [("java", "java"), ("java", "python"), ("python", "java")]
"""Which language runs the workflow, and which runs the steps."""


@pytest.fixture(params=PAIRINGS, ids=lambda pairing: f"{pairing[0]} workflow, {pairing[1]} steps")
def desk(request: pytest.FixtureRequest, env: WorkflowEnvironment, java: str, python_worker: str) -> Desk:
    """One pairing of languages for a test."""
    queues = {"java": java, "python": python_worker}
    runs, steps = (queues[language] for language in request.param)
    return Desk(env.client, runs, None if steps == runs else steps)


@pytest.fixture
def python(env: WorkflowEnvironment, python_worker: str) -> Desk:
    """The workflow and the steps in Python, to compare a pairing with."""
    return Desk(env.client, python_worker, None)


def record(said: list[tuple[Any, ...]], reference: str) -> list[Any]:
    """Make a run's record comparable with another's: the same, with its reference written as ``(trial)``.

    Args:
        said: The run's record, as ``asked`` lists it.
        reference: The run's reference.

    Returns:
        The record, with the reference replaced.
    """
    return json.loads(json.dumps(said).replace(reference, "(trial)"))


async def run(desk: Desk, value: float) -> tuple[list[Any], WorkflowHandle[Any, Any]]:
    """Carry out one trial request in one pairing, and read its record.

    Args:
        desk: The pairing.
        value: The device's value in dollars.

    Returns:
        The record, and the run.
    """
    trial = TrialRequest(f"trial-{uuid.uuid4().hex[:8]}", "Pat Lee", "laptop", value)
    handle = await desk.start(trial)
    await handle.result()
    return record(asked(await handle.fetch_history()), trial.reference), handle


@pytest.mark.parametrize("value", [1200, 800])
async def test_a_trial_takes_the_same_steps_and_ends_the_same_as_in_python(
    desk: Desk, python: Desk, company: Company, value: float
) -> None:
    theirs, handle = await run(desk, value)
    ours, _ = await run(python, value)
    assert theirs == ours
    reference = handle.id
    assert len(company.holds("notices", reference)) == (2 if value > 1000 else 1)


async def test_a_request_that_arrives_twice_runs_once_in_either_language(desk: Desk, company: Company) -> None:
    trial = TrialRequest(f"trial-{uuid.uuid4().hex[:8]}", "Pat Lee", "laptop", 1200)
    first, again = await desk.start(trial), await desk.start(trial)
    assert first.result_run_id == again.result_run_id
    await again.result()
    assert len(company.holds("notices", trial.reference)) == 2


async def test_a_service_that_is_away_is_asked_again_in_either_language(
    desk: Desk, python: Desk, company: Company
) -> None:
    company.fault("notices", "down", times=2)
    theirs, _ = await run(desk, 1200)
    company.well()
    company.fault("notices", "down", times=2)
    ours, _ = await run(python, 1200)
    company.well()
    assert theirs == ours, "the same retries, by the same rule, in both"
