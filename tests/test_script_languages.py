"""``java/script/Attach.java`` against ``python/script/attach.py``: one program, attached in either language.

The workflow and its one step are the same in both languages, and a run names no program: the worker that carries out
the steps is attached to one. So every pairing is run with two workers that are attached to the same program, written
once in each language: ``script.release:release`` and ``script.Release:release``, or the programs of
``tests/scripts.py`` and ``java/script/Scripts.java``. The workflow of one language then gets the steps of the program
in the other. What cannot be paired is a wrapper of one language with a program of the other.

Each paired test runs three times: the workflow and the steps in Java; the workflow in Java with the steps in Python;
and the workflow in Python with the steps in Java. The fourth pairing, all in Python, is ``tests/test_script.py``, and
here it is what every other pairing is compared with.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import shutil
import uuid
from asyncio.subprocess import PIPE, STDOUT, Process
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
from temporalio import workflow
from temporalio.api.enums.v1 import PendingActivityState
from temporalio.client import Client, WorkflowFailureError, WorkflowHandle
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError, CancelledError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import UnsandboxedWorkflowRunner, Worker

from script import attach
from script.attach import Done, Job, Progress, Script, ScriptWorkflow, Steps

from .languages import asked, java_classpath, java_missing, java_worker, own_server, steps_on
from .test_cancel import how_it_ended

pytestmark = pytest.mark.skipif(bool(java_missing()), reason=java_missing())

RELEASE = {"python": "script.release:release", "java": "script.Release:release"}
TOTAL = {"python": "tests.scripts:total", "java": "script.Scripts:total"}
STRICT = {"python": "tests.scripts:strict", "java": "script.Scripts:strict"}
"""The same program in each language, as the wrapper of that language is pointed at it."""

REGIONS = ["us-east", "eu-west", "ap-south"]

TELL_IN_PYTHON, TELL_IN_JAVA = "Tell somebody. The first attempt fails", "Tell somebody"
"""The one label of the test programs that the languages write differently.

Python's wrapper takes a step's label from the first line of the function's description. Java keeps no description of
a compiled method, so its wrapper writes the method's name as words, and no name holds two sentences.
"""


class Redirected(Script):
    """The release script in Python, noting what it did where the tests look and not in the project's own folder.

    Attributes:
        seconds: How long each of its pretend steps takes.
    """

    def __init__(self, log: Path) -> None:
        """Read the script.

        Args:
            log: The file it notes its steps in.
        """
        self._log = log
        self.seconds = 0.05
        super().__init__(RELEASE["python"])

    def _load(self) -> ModuleType:
        """Load a fresh copy of the script, and give it the tests' file and pace."""
        module = super()._load()
        module.LOG, module.SECONDS = self._log, self.seconds  # type: ignore[attr-defined]
        return module


@dataclass(frozen=True)
class Attached:
    """Two workers that are attached to the same program, one in each language.

    Attributes:
        queues: The task queue of each worker, by its language.
        script: The program in Python, as the Python worker runs it.
    """

    queues: dict[str, str]
    script: Script

    async def start(self, client: Client, pairing: tuple[str, str], *arguments: Any) -> WorkflowHandle[Any, Any]:
        """Start a run of the program.

        Args:
            client: The connection to the test's Temporal Service.
            pairing: The language that runs the workflow, and the language that runs the steps.
            *arguments: What the program is called with.

        Returns:
            The run's handle.
        """
        workflow_queue, steps_queue = (self.queues[language] for language in pairing)
        job = Job(list(arguments), self.script.advance(list(arguments), [], carry_out=False).next)
        return await client.start_workflow(
            "ScriptWorkflow",
            job,
            id=f"script-test-{uuid.uuid4().hex[:8]}",
            task_queue=workflow_queue,
            memo=steps_on(None if steps_queue == workflow_queue else steps_queue),
        )


@workflow.defn
class OneStep:
    """Asks a worker that is attached to a program for its step once, with what a test says is recorded."""

    @workflow.run
    async def run(self, queue: str, arguments: list[Any], recorded: list[Done]) -> Progress:
        """Ask for the step, and do not ask again if it fails.

        Args:
            queue: The task queue of the worker that is attached to the program.
            arguments: The arguments of the program.
            recorded: The steps that are done, with what they returned.

        Returns:
            What the step gave.
        """
        progress: Progress = await workflow.execute_activity(
            "run_step",
            args=[arguments, recorded],
            task_queue=queue,
            result_type=Progress,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=RetryPolicy(maximum_attempts=1),
        )
        return progress


async def one_step(env: WorkflowEnvironment, queue: str, arguments: list[Any], recorded: list[Done]) -> Progress:
    """Let the worker on a task queue carry out the next step of its program.

    Args:
        env: The test's Temporal Service.
        queue: The task queue of the worker that is attached to the program.
        arguments: The arguments of the program.
        recorded: The steps that are done, with what they returned.

    Returns:
        What the step gave.
    """
    asking = f"script-step-{uuid.uuid4().hex[:8]}"
    runner = UnsandboxedWorkflowRunner()  # the workflow is in this file, which the sandbox would load a second time
    async with Worker(env.client, task_queue=asking, workflows=[OneStep], workflow_runner=runner):
        return await env.client.execute_workflow(
            OneStep.run, args=[queue, arguments, recorded], id=asking, task_queue=asking
        )


@asynccontextmanager
async def java_program(env: WorkflowEnvironment, *line: str, **settings: str) -> AsyncIterator[Process]:
    """Run one of the demo's Java programs until the block ends; yields the process, whose output can be read.

    Args:
        env: The test's Temporal Service, which the program connects to.
        line: The class with the program's ``main``, and its command line.
        settings: Variables of its environment.
    """
    connection = {
        "TEMPORAL_ADDRESS": env.client.service_client.config.target_host,
        "TEMPORAL_NAMESPACE": env.client.namespace,
    }
    process = await asyncio.create_subprocess_exec(
        shutil.which("java") or "java",
        "-Xmx384m",
        "-cp",
        java_classpath(),
        *line,
        env={**os.environ, **connection, **settings},
        stdout=PIPE,
        stderr=STDOUT,
    )
    try:
        yield process
    finally:
        with contextlib.suppress(ProcessLookupError):
            process.kill()
        await process.wait()


async def java_says(env: WorkflowEnvironment, *line: str) -> tuple[int | None, list[str]]:
    """Run one of the demo's Java programs to its end.

    Args:
        env: The test's Temporal Service, which the program connects to.
        line: The class with the program's ``main``, and its command line.

    Returns:
        The status it ended with, and the lines it printed.
    """
    async with java_program(env, *line) as process:
        said, _ = await asyncio.wait_for(process.communicate(), 120)
        return process.returncode, said.decode().splitlines()


@asynccontextmanager
async def python_worker(env: WorkflowEnvironment, script: Script) -> AsyncIterator[str]:
    """Run Python's wrapper as a worker for one program until the block ends; yields its task queue.

    Args:
        env: The test's Temporal Service.
        script: The program the worker is attached to.
    """
    queue = f"script-test-{uuid.uuid4().hex[:8]}"
    async with Worker(env.client, task_queue=queue, workflows=[ScriptWorkflow], activities=[Steps(script).run_step]):
        yield queue


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone, in place of the session's (see ``own_server``)."""
    async with own_server() as environment:
        yield environment


@pytest.fixture(scope="module")
def folder(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The folder that the programs of both languages note their steps in."""
    return tmp_path_factory.mktemp("script")


@pytest.fixture(autouse=True)
def notes(folder: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The file that the test programs of both languages note their steps in, empty before each test."""
    path = folder / "script.log"
    path.unlink(missing_ok=True)
    monkeypatch.setenv("SCRIPT_LOG", str(path))
    return path


@pytest.fixture(scope="module")
async def java_release(env: WorkflowEnvironment, folder: Path) -> AsyncIterator[str]:
    """Run Java's wrapper as a worker for the release program; yields its task queue."""
    async with java_worker(env, "script.Attach", RELEASE["java"], SCRIPT_STATE=str(folder)) as queue:
        yield queue


@pytest.fixture(scope="module")
async def java_total(env: WorkflowEnvironment, folder: Path) -> AsyncIterator[str]:
    """Run Java's wrapper as a worker for the test program that adds numbers up; yields its task queue."""
    async with java_worker(env, "script.Attach", TOTAL["java"], SCRIPT_LOG=str(folder / "script.log")) as queue:
        yield queue


@pytest.fixture(scope="module")
async def java_strict(env: WorkflowEnvironment, folder: Path) -> AsyncIterator[str]:
    """Run Java's wrapper as a worker for the test program that gives up; yields its task queue."""
    async with java_worker(env, "script.Attach", STRICT["java"], SCRIPT_LOG=str(folder / "script.log")) as queue:
        yield queue


@pytest.fixture
async def releases(env: WorkflowEnvironment, folder: Path, java_release: str) -> AsyncIterator[Attached]:
    """The release program with a worker in each language. Both note their steps in the same file."""
    script = Redirected(folder / "release.log")
    async with python_worker(env, script) as queue:
        yield Attached({"python": queue, "java": java_release}, script)


@pytest.fixture
async def totals(env: WorkflowEnvironment, java_total: str) -> AsyncIterator[Attached]:
    """The test program that adds numbers up, with a worker in each language."""
    script = Script(TOTAL["python"])
    async with python_worker(env, script) as queue:
        yield Attached({"python": queue, "java": java_total}, script)


@pytest.fixture
async def stricts(env: WorkflowEnvironment, java_strict: str) -> AsyncIterator[Attached]:
    """The test program that gives up, with a worker in each language."""
    script = Script(STRICT["python"])
    async with python_worker(env, script) as queue:
        yield Attached({"python": queue, "java": java_strict}, script)


PYTHON = ("python", "python")
PAIRINGS = [("java", "java"), ("java", "python"), ("python", "java")]
"""Which language runs the workflow, and which runs the steps."""


@pytest.fixture(params=PAIRINGS, ids=lambda pairing: f"{pairing[0]} workflow, {pairing[1]} steps")
def pairing(request: pytest.FixtureRequest) -> tuple[str, str]:
    """One pairing of languages for a test."""
    chosen: tuple[str, str] = request.param
    return chosen


def released(folder: Path, version: str) -> list[str]:
    """Read what the release programs noted for one version.

    Args:
        folder: The folder that the programs note their steps in.
        version: The version.

    Returns:
        The lines, in the order they were written.
    """
    log = folder / "release.log"
    return [line for line in log.read_text().splitlines() if version in line] if log.exists() else []


def release_lines(version: str) -> list[str]:
    """Say what one release of a version notes.

    Args:
        version: The version.

    Returns:
        The lines, in order.
    """
    package = f"shop-{version}.tar"
    rolled_out = [f"deploy {package} to {region}" for region in REGIONS]
    return [f"build {version}", f"check {package}", *rolled_out, f"announce {version} in 3 regions"]


def release_labels(version: str) -> list[str]:
    """Say which labels the steps of one release have, in either language.

    Args:
        version: The version.

    Returns:
        The labels, in order.
    """
    package = f"shop-{version}.tar"
    rolled_out = [f"Roll it out ({package}, {region})" for region in REGIONS]
    return [
        f"Build the package ({version})",
        f"Run the checks ({package})",
        *rolled_out,
        f"Tell the team ({version}, 3)",
    ]


def labels(said: list[tuple[Any, ...]]) -> list[str]:
    """Pick the labels of the steps out of what a run asked for.

    Args:
        said: What ``asked`` lists for a run.

    Returns:
        The labels, in the order the steps were asked for.
    """
    return [entry[2] for entry in said if entry[0] == "step"]


def in_java_words(said: Any) -> Any:
    """Write what a run in Python asked for as a run with the steps in Java asks for it.

    Args:
        said: What ``asked`` lists for a run of the test program whose steps Python carried out.

    Returns:
        The same, with the one label that the two languages write differently as Java writes it.
    """
    if isinstance(said, str):
        return said.replace(TELL_IN_PYTHON, TELL_IN_JAVA)
    if isinstance(said, dict):
        return {key: in_java_words(value) for key, value in said.items()}
    if isinstance(said, list | tuple):
        return type(said)(in_java_words(part) for part in said)
    return said


async def step_failure(handle: WorkflowHandle[Any, Any]) -> ApplicationError:
    """Wait for a run that a step ends, and return what the step said.

    Args:
        handle: The run.

    Returns:
        The failure of the step.
    """
    with pytest.raises(WorkflowFailureError) as failure:
        await handle.result()
    step = failure.value.cause
    assert isinstance(step, ActivityError)
    assert isinstance(step.cause, ApplicationError)
    return step.cause


async def under_way(handle: WorkflowHandle[Any, Any], finished: int) -> bool:
    """Say whether a run's step is being carried out by a worker now.

    Args:
        handle: The run.
        finished: How many steps are done before the one that is meant.

    Returns:
        True while that step is running.
    """
    pending = (await handle.describe()).raw_description.pending_activities
    events = (await handle.fetch_history()).events
    done = sum(event.HasField("activity_task_completed_event_attributes") for event in events)
    running = PendingActivityState.PENDING_ACTIVITY_STATE_STARTED
    return done == finished and bool(pending) and pending[0].state == running


async def test_a_release_asks_for_the_same_steps_as_in_python_and_notes_the_same_lines(
    env: WorkflowEnvironment, releases: Attached, pairing: tuple[str, str], folder: Path
) -> None:
    version = uuid.uuid4().hex[:6]
    result = {"version": version, "regions": REGIONS, "checks": 214}
    ours = await releases.start(env.client, PYTHON, version)
    assert await ours.result() == result
    assert released(folder, version) == release_lines(version)
    theirs = await releases.start(env.client, pairing, version)
    assert await theirs.result() == result
    # Each step was carried out once more, though the program ran from its first line for every one of them.
    assert released(folder, version) == release_lines(version) * 2
    said = asked(await theirs.fetch_history())
    assert said == asked(await ours.fetch_history())
    assert labels(said) == release_labels(version)
    assert [entry[1] for entry in said if entry[0] == "step"] == ["run_step"] * 6


async def test_a_failing_step_is_tried_again_without_the_program_noticing(
    env: WorkflowEnvironment, totals: Attached, pairing: tuple[str, str], notes: Path
) -> None:
    said = []
    for sides in (PYTHON, pairing):
        notes.unlink(missing_ok=True)
        handle = await totals.start(env.client, sides, [1, 2, 3])
        assert await handle.result() == {"total": 6}
        assert notes.read_text().splitlines() == ["add 1", "add 2", "add 3", "tell 6", "tell 6"]
        said.append(asked(await handle.fetch_history()))
    # The steps' language writes the labels. They differ in the one that Java cannot take from a description.
    assert said[1] == (in_java_words(said[0]) if pairing[1] == "java" else said[0])
    tell = TELL_IN_JAVA if pairing[1] == "java" else TELL_IN_PYTHON
    assert labels(said[1]) == ["Add a number (0, 1)", "Add a number (1, 2)", "Add a number (3, 3)", f"{tell} (6)"]


async def test_a_program_that_gives_up_ends_the_run_with_the_same_failure(
    env: WorkflowEnvironment, stricts: Attached, pairing: tuple[str, str], notes: Path
) -> None:
    said = []
    for sides in (PYTHON, pairing):
        workflow_queue, steps_queue = (stricts.queues[language] for language in sides)
        handle = await env.client.start_workflow(  # started here: the wrapper's own start runs the program first
            "ScriptWorkflow",
            Job([-1], "Add a number (-1, 1)"),
            id=f"script-test-{uuid.uuid4().hex[:8]}",
            task_queue=workflow_queue,
            memo=steps_on(None if steps_queue == workflow_queue else steps_queue),
        )
        failure = await step_failure(handle)
        assert (failure.message, failure.type) == ("the script stopped: below zero", "ScriptStopped")
        assert failure.non_retryable
        assert await how_it_ended(handle) == "FAILED"
        said.append(asked(await handle.fetch_history()))
    assert said[1] == said[0]
    assert not notes.exists(), "no step was carried out"
    went_on = await stricts.start(env.client, pairing, 1)
    assert await went_on.result() == 2
    assert notes.read_text() == "add 1"


async def test_a_cancelled_run_ends_as_cancelled(
    env: WorkflowEnvironment, releases: Attached, pairing: tuple[str, str], folder: Path
) -> None:
    assert isinstance(releases.script, Redirected)
    releases.script.seconds = 1.0  # the script's own pace, so that the cancel comes in the middle
    version = uuid.uuid4().hex[:6]
    handle = await releases.start(env.client, pairing, version)
    for _ in range(600):
        if released(folder, version):
            break
        await asyncio.sleep(0.05)
    assert released(folder, version) == [f"build {version}"], "the cancel comes after the first step"
    await handle.cancel()
    with pytest.raises(WorkflowFailureError) as ended:
        await handle.result()
    assert isinstance(ended.value.cause, CancelledError)
    assert await how_it_ended(handle) == "CANCELED"
    assert len(labels(asked(await handle.fetch_history()))) < 6


async def test_java_replays_recorded_steps_and_carries_out_one_more_as_python_does(
    env: WorkflowEnvironment, totals: Attached, notes: Path
) -> None:
    recorded = [Done("Add a number (0, 1)", 1)]
    ours = totals.script.advance([[1, 2, 3]], recorded)
    assert notes.read_text() == "add 2"
    notes.unlink()
    theirs = await one_step(env, totals.queues["java"], [[1, 2, 3]], recorded)
    assert theirs == ours == Progress(Done("Add a number (1, 2)", 3), next="Add a number (3, 3)")
    assert notes.read_text() == "add 2", "the recorded step was not carried out again"


async def test_java_notices_a_changed_program_in_the_words_of_python(
    env: WorkflowEnvironment, totals: Attached
) -> None:
    recorded = [Done("Something else", 1)]
    with pytest.raises(ApplicationError) as ours:
        totals.script.advance([[1, 2]], recorded)
    with pytest.raises(WorkflowFailureError) as failure:
        await one_step(env, totals.queues["java"], [[1, 2]], recorded)
    step = failure.value.cause
    assert isinstance(step, ActivityError)
    theirs = step.cause
    assert isinstance(theirs, ApplicationError)
    assert (theirs.message, theirs.type, theirs.non_retryable) == (ours.value.message, ours.value.type, True)
    changed = "step 1 was 'Something else' and is now 'Add a number (0, 1)'; was the script changed?"
    assert theirs.message == f"the script stopped: {changed}"


@pytest.mark.parametrize("language", ["java", "python"], ids=lambda language: f"{language} workflow")
async def test_a_run_goes_on_in_the_middle_of_its_loop_when_the_java_worker_with_its_steps_is_killed(
    env: WorkflowEnvironment, releases: Attached, language: str, folder: Path
) -> None:
    # The workflow is on a worker that stays. The test server keeps a workflow's next task for the worker that has the
    # workflow in memory, for ever; the Temporal Service gives it to another worker after `STICKY_TIMEOUT`.
    version = uuid.uuid4().hex[:6]
    first = java_worker(env, "script.Attach", RELEASE["java"], SCRIPT_STATE=str(folder))
    async with first as queue:
        paired = Attached({**releases.queues, "steps": queue}, releases.script)
        handle = await paired.start(env.client, (language, "steps"), version)
        for _ in range(600):  # until the second region is under way: the build, the checks and one region are done
            if await under_way(handle, 3):
                break
            await asyncio.sleep(0.05)
        assert released(folder, version) == release_lines(version)[:3]
    # Leaving the block killed the worker (kill -9). Another one takes the same task queue.
    second = java_worker(env, "script.Attach", RELEASE["java"], "--queue", queue, SCRIPT_STATE=str(folder))
    async with second:
        assert await handle.result() == {"version": version, "regions": REGIONS, "checks": 214}
    assert released(folder, version) == release_lines(version), "every step once: none was lost, none done twice"
    history = await handle.fetch_history()
    assert labels(asked(history)) == release_labels(version)
    started = [event.activity_task_started_event_attributes for event in history.events]
    assert [step.attempt for step in started if step.attempt] == [1, 1, 1, 2, 1, 1], "the cut step ran a second time"


async def test_the_java_wrapper_starts_a_run_and_prints_what_the_python_wrapper_prints(
    env: WorkflowEnvironment, java_release: str
) -> None:
    version = uuid.uuid4().hex[:6]
    target = RELEASE["java"]
    status, said = await java_says(env, "script.Attach", target, "--start", version, "--queue", java_release)
    result = {"version": version, "regions": REGIONS, "checks": 214}
    handle = env.client.get_workflow_handle(f"script-release-{version}")
    got = await handle.result()
    assert got == result
    # The Python wrapper prints the result as it reads it back, ``print(await handle.result())``: its names in the
    # order the converter wrote them, which is the order of the alphabet in both languages.
    assert (status, said) == (0, [f"started script-release-{version}", str(got)])
    assert labels(asked(await handle.fetch_history())) == release_labels(version)


async def test_a_run_that_python_starts_is_carried_out_in_java(
    env: WorkflowEnvironment, java_release: str, folder: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    version = uuid.uuid4().hex[:6]
    monkeypatch.setattr(attach, "TASK_QUEUE", java_release)  # as the pages do for Java: Python's queue, and -java
    handle = await attach.start(env.client, RELEASE["python"], f"script-{version}", version)
    assert await handle.result() == {"version": version, "regions": REGIONS, "checks": 214}
    assert released(folder, version) == release_lines(version)


async def test_starting_in_java_needs_no_worker_and_uses_the_java_task_queue(env: WorkflowEnvironment) -> None:
    version = uuid.uuid4().hex[:6]
    async with java_program(env, "script.Attach", RELEASE["java"], "--start", version) as process:
        assert process.stdout is not None
        line = await asyncio.wait_for(process.stdout.readline(), 60)
        assert line.decode().strip() == f"started script-release-{version}"
    handle = env.client.get_workflow_handle(f"script-release-{version}")
    assert (await handle.describe()).task_queue == f"{attach.TASK_QUEUE}-java"
    await handle.terminate()  # nobody polls that queue here, and a run left open stops the server from skipping time


async def test_the_java_worker_says_which_steps_it_found_and_has_the_name_of_the_python_worker(
    env: WorkflowEnvironment,
) -> None:
    queue = f"script-test-{uuid.uuid4().hex[:8]}"
    async with java_program(env, "script.Attach", RELEASE["java"], "--queue", queue) as process:
        assert process.stdout is not None
        said = [(await asyncio.wait_for(process.stdout.readline(), 60)).decode().strip() for _ in range(2)]
    assert said[0] == "steps found in script.Release: buildThePackage, rollItOut, runTheChecks, tellTheTeam"
    assert said[1].startswith(f"worker script polling task queue '{queue}' on ")


async def test_the_java_wrapper_refuses_what_it_cannot_attach_to(env: WorkflowEnvironment) -> None:
    status, said = await java_says(env, "script.Attach")
    assert (status, said) == (2, ["error: the following arguments are required: target"])
    status, said = await java_says(env, "script.Attach", "script.Scripts:nothing")
    wanted = "a public static method nothing that takes its steps, an interface, first"
    assert status == 1 and f"script.Scripts has no such method: {wanted}" in said[0]
    status, said = await java_says(env, "script.Attach", "script.Nothing:release")
    assert status == 1 and "there is no class script.Nothing" in said[0]
