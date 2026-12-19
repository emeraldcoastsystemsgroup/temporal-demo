"""The release script's workflow in Java against Python: the same record must come out.

Each release runs three times: the workflow and the steps in Java; the workflow in Java with the steps in Python; and
the workflow in Python with the steps in Java. Each is compared with the run all in Python. Each language's steps call
its own copy of the script (``python/script/release.py``, ``java/script/Release.java``), which note what they did in
the same file.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from temporalio.client import Client, WorkflowHandle
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from script import release
from script.activities import ALL
from script.shared import WORKFLOW, workflow_id
from script.workflow import ReleaseScriptWorkflow

from .languages import asked, java_missing, java_program, java_worker, own_server, steps_on


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone, whose clock moves in real time (see ``own_server``)."""
    async with own_server() as environment:
        with environment.auto_time_skipping_disabled():
            yield environment


@pytest.fixture(scope="module")
def folder(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The folder that the script of either language notes its steps in."""
    return tmp_path_factory.mktemp("script")


@pytest.fixture(scope="module")
async def java(env: WorkflowEnvironment, folder: Path) -> AsyncIterator[str]:
    """Run the release script's worker in Java, noting into the test's folder; yields its queue."""
    if missing := java_missing():
        pytest.skip(missing)
    async with java_worker(env, "script.Worker", SCRIPT_STATE=str(folder)) as queue:
        yield queue


@pytest.fixture(scope="module")
async def python_worker(env: WorkflowEnvironment, folder: Path) -> AsyncIterator[str]:
    """Run the release script's worker in Python, noting into the test's folder; yields its queue."""
    queue = f"script-test-{uuid.uuid4().hex[:8]}"
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(release, "LOG", folder / "release.log")
        async with Worker(env.client, task_queue=queue, workflows=[ReleaseScriptWorkflow], activities=ALL):
            yield queue


@dataclass(frozen=True)
class Desk:
    """Where releases are started in one pairing of languages.

    Attributes:
        client: The connection to the test's Temporal Service.
        queue: The task queue of the worker whose language runs the workflow.
        steps: The task queue of the worker whose language runs the steps, where it is another.
    """

    client: Client
    queue: str
    steps: str | None

    async def release(self, version: str) -> WorkflowHandle[Any, Any]:
        """Start the release of a version, by the workflow's name.

        Args:
            version: The version.

        Returns:
            The run.
        """
        return await self.client.start_workflow(
            WORKFLOW, version, id=workflow_id(version), task_queue=self.queue, memo=steps_on(self.steps)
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


def record(handle_history: list[tuple[Any, ...]], version: str) -> list[Any]:
    """Make a run's record comparable with another's: the same, with its version written as ``(version)``.

    Args:
        handle_history: The run's record, as ``asked`` lists it.
        version: The version it released.

    Returns:
        The record, with the version replaced.
    """
    return [tuple(str(part).replace(version, "(version)") for part in entry) for entry in handle_history]


async def released(desk: Desk) -> tuple[list[Any], str]:
    """Release a version of its own in one pairing, and read the record.

    Args:
        desk: The pairing.

    Returns:
        The record, and the version.
    """
    version = uuid.uuid4().hex[:6]
    handle = await desk.release(version)
    assert await handle.result() == {"version": version, "regions": list(release.REGIONS), "checks": 214}
    return record(asked(await handle.fetch_history()), version), version


async def test_a_release_takes_the_same_steps_and_ends_the_same_as_in_python(
    desk: Desk, python: Desk, folder: Path
) -> None:
    theirs, version = await released(desk)
    ours, _ = await released(python)
    assert theirs == ours
    notes = [line for line in (folder / "release.log").read_text().splitlines() if version in line]
    assert len(notes) == 6, "each step once, in whichever language ran it"


async def test_the_java_starter_prints_what_the_python_starter_prints(env: WorkflowEnvironment, java: str) -> None:
    version = uuid.uuid4().hex[:6]
    async with java_program(env, "script.Start", version, "--queue", java) as process:
        said, _ = await asyncio.wait_for(process.communicate(), 120)
    got = await env.client.get_workflow_handle(workflow_id(version)).result()
    assert said.decode().splitlines() == [f"started {workflow_id(version)}", str(got)]
    async with java_program(env, "script.Start") as process:
        said, _ = await asyncio.wait_for(process.communicate(), 60)
    assert (process.returncode, said.decode().strip()) == (2, "error: the following arguments are required: version")
