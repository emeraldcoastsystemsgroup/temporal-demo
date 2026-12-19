"""The workers of the other languages, for tests that run a feature once for each language it is written in.

A feature's workflow and its steps are written in Python in ``python/`` and again in Java in ``java/``. They meet only
in Temporal: in the names of workflows and steps, in task queues and in JSON. So a test can run the workflow of one
language with the steps of another, and what a run asks for must read the same whichever language asked.

A Java worker needs Java and the built classes: ``./bin/java build``. Where either is missing, the tests that need one
are skipped and say so.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from temporalio.api.common.v1 import Payload, Payloads
from temporalio.client import WorkflowHistory
from temporalio.testing import WorkflowEnvironment

ROOT = Path(__file__).resolve().parent.parent

JAVA_LIBRARIES = ROOT / "java" / "build" / "install" / "temporal-demo" / "lib"
"""Where ``./bin/java build`` puts the demo's Java classes and the libraries they need."""

CLASSES_FIRST = "DEMO_JAVA_CLASSES"
"""A variable of the environment that names a folder of compiled classes to use before the built ones.

Someone who works on one feature compiles only ``java/blocks`` and that feature into a folder of their own, and the
tests then run those classes: see ``docs/LANGUAGES.md``.
"""

STEPS_QUEUE = "steps_queue"
"""The name under which a run's memo says which task queue its steps are asked for on; see ``blocks.policy``."""


def java_classpath() -> str:
    """Say where a Java program finds the demo's classes and the libraries they need.

    Returns:
        The class path: the folder ``DEMO_JAVA_CLASSES`` names, if any, and then the built libraries.
    """
    first = os.environ.get(CLASSES_FIRST)
    return os.pathsep.join(filter(None, [first, str(JAVA_LIBRARIES / "*")]))


def java_missing() -> str:
    """Say what a Java worker needs that this computer does not have.

    Returns:
        What to do about it, or nothing when a Java worker can run here.
    """
    if shutil.which("java") is None:
        return "needs Java (any version from 8 on)"
    if not (JAVA_LIBRARIES / "temporal-demo-1.0.0.jar").exists():
        return "needs the Java classes built: ./bin/java build"
    return ""


@asynccontextmanager
async def own_server() -> AsyncIterator[WorkflowEnvironment]:
    """Start a test server for one file of language tests.

    Every other test file shares the session's server, and that server stops skipping time once a run that an earlier
    file left open has a task that no worker takes. A worker in another language lives as long as its file, so the
    file gets a server of its own: nothing left behind elsewhere can stop it, and it leaves nothing behind. A file
    takes it by a fixture named ``env`` with the scope ``module``, which the fixtures of ``conftest.py`` then use too.

    Yields:
        The test server, which skips time.
    """
    async with await WorkflowEnvironment.start_time_skipping() as environment:
        yield environment


@asynccontextmanager
async def java_worker(env: WorkflowEnvironment, program: str, *options: str, **settings: str) -> AsyncIterator[str]:
    """Run a Java worker on a task queue of its own until the block ends; yields the queue's name.

    Args:
        env: The test's Temporal Service.
        program: The class with the worker's ``main``, for example ``tour.Worker``.
        options: Options of the worker's command line besides its queue.
        settings: Variables of its environment, for example ``TOUR_STATE``.
    """
    queue = f"{program.lower()}-test-{uuid.uuid4().hex[:8]}"
    address = env.client.service_client.config.target_host
    process = await asyncio.create_subprocess_exec(
        shutil.which("java") or "java",
        "-Xmx384m",  # many test files may run at once beside programs that need the memory
        "-cp",
        java_classpath(),
        program,
        "--queue",
        queue,
        *options,
        env={**os.environ, "TEMPORAL_ADDRESS": address, "TEMPORAL_NAMESPACE": env.client.namespace, **settings},
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    assert process.stdout is not None
    said = b""
    while b"polling task queue" not in said:
        line = await asyncio.wait_for(process.stdout.readline(), 60)
        assert line, f"the Java worker ended before it listened: {said.decode()}"
        said += line
    rest = asyncio.ensure_future(process.stdout.read())  # what it says later must not fill the pipe
    try:
        yield queue
    finally:
        process.kill()
        await process.wait()
        rest.cancel()


@asynccontextmanager
async def java_program(
    env: WorkflowEnvironment, program: str, *options: str, **settings: str
) -> AsyncIterator[asyncio.subprocess.Process]:
    """Run one of the demo's Java programs as a person would, until the block ends; yields it, to read what it prints.

    ``java_worker`` gives a worker a task queue of its own and does not keep what it prints. This runs a program with
    the options it is given and no others, so a test sees the names and the lines it has when nobody sets them.

    Args:
        env: The test's Temporal Service.
        program: The class with the program's ``main``, for example ``purchase.Start``.
        options: The options of its command line.
        settings: Variables of its environment, for example ``PURCHASE_STATE``.
    """
    address = env.client.service_client.config.target_host
    process = await asyncio.create_subprocess_exec(
        shutil.which("java") or "java",
        "-Xmx384m",
        "-cp",
        java_classpath(),
        program,
        *options,
        env={**os.environ, "TEMPORAL_ADDRESS": address, "TEMPORAL_NAMESPACE": env.client.namespace, **settings},
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    try:
        yield process
    finally:
        if process.returncode is None:
            process.kill()
        await process.wait()


async def said_until(process: asyncio.subprocess.Process, words: str) -> str:
    """Read what a program prints up to the line that holds some words.

    Args:
        process: The program.
        words: What the awaited line holds.

    Returns:
        That line, without its end.
    """
    assert process.stdout is not None
    said = b""
    while True:
        line = await asyncio.wait_for(process.stdout.readline(), 60)
        assert line, f"the program ended before it said {words!r}: {said.decode()}"
        said += line
        if words in line.decode():
            return line.decode().rstrip("\n")


async def said_to_the_end(process: asyncio.subprocess.Process) -> list[str]:
    """Read the rest of what a program prints, until it has ended.

    Args:
        process: The program.

    Returns:
        The lines.
    """
    assert process.stdout is not None
    rest = await asyncio.wait_for(process.stdout.read(), 60)
    await process.wait()
    return rest.decode().splitlines()


def steps_on(queue: str | None) -> dict[str, Any] | None:
    """Make the memo that sends a run's steps to another task queue than its own.

    Args:
        queue: The task queue of the worker that has the steps. None leaves them on the run's own queue.

    Returns:
        The memo to start the run with.
    """
    return {STEPS_QUEUE: queue} if queue else None


def _values(payloads: Payloads) -> list[Any]:
    """Read what payloads hold. Python records one empty value for nothing, and so must every other language."""
    return [_value(payload) for payload in payloads.payloads]


def _value(payload: Payload) -> Any:
    """Read what one payload holds."""
    return json.loads(payload.data) if payload.data else None


def _seconds(duration: Any) -> float:
    """Read a length of time in seconds."""
    return float(duration.ToTimedelta().total_seconds())


def asked(history: WorkflowHistory) -> list[tuple[Any, ...]]:
    """List what a run asked for and how it went, without what depends on the language or on the moment.

    Two runs of the same input, one by the workflow in Python and one by the workflow in Java, must give the same list:
    the same steps in the same order with the same labels, the same input, the same timeouts and the same retry rule,
    the same timers, the same results and the same end.

    Args:
        history: A run's history.

    Returns:
        One entry for each step asked for, each result, each timer, and the end.
    """
    said: list[tuple[Any, ...]] = []
    for event in history.events:
        label = _value(event.user_metadata.summary) if event.HasField("user_metadata") else None
        kind = event.WhichOneof("attributes")
        if kind == "activity_task_scheduled_event_attributes":
            step = event.activity_task_scheduled_event_attributes
            retry = step.retry_policy
            rule = (_seconds(retry.initial_interval), retry.backoff_coefficient, _seconds(retry.maximum_interval))
            times = (_seconds(step.start_to_close_timeout), _seconds(step.heartbeat_timeout))
            said.append(("step", step.activity_type.name, label, _values(step.input), times, rule))
            said.append(("tries", retry.maximum_attempts, list(retry.non_retryable_error_types)))
        elif kind == "activity_task_completed_event_attributes":
            said.append(("result", _values(event.activity_task_completed_event_attributes.result)))
        elif kind == "activity_task_canceled_event_attributes":
            said.append(("step cancelled",))
        elif kind == "timer_started_event_attributes":
            said.append(("timer", label, _seconds(event.timer_started_event_attributes.start_to_fire_timeout)))
        elif kind == "workflow_execution_signaled_event_attributes":
            signal = event.workflow_execution_signaled_event_attributes
            said.append(("signal", signal.signal_name, _values(signal.input)))
        elif kind == "workflow_execution_completed_event_attributes":
            said.append(("completed", _values(event.workflow_execution_completed_event_attributes.result)))
        elif kind == "workflow_execution_canceled_event_attributes":
            said.append(("cancelled",))
        elif kind == "workflow_execution_failed_event_attributes":
            failure = event.workflow_execution_failed_event_attributes.failure
            said.append(("failed", failure.message, failure.application_failure_info.type))
    return said
