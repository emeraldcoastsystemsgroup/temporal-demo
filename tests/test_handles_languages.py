"""The handles in Java against Python: the same record, the same refusals, and one sealed store for both.

Each run takes place three times: the workflow and the step in Java; the workflow in Java with the step in Python; and
the workflow in Python with the step in Java. Each is compared with the run all in Python. A value sealed by one
language opens in the other, a Java worker refuses another agent's handle with the words Python uses, and a run
recorded in Java still replays in Java after its agent's keys are rotated and the old epoch is removed.

The keys are handed to the Java programs in their environment, as a key service would hand them to a worker; this
file never puts them in its own.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import base64
import dataclasses
import json
import os
import re
import subprocess
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from temporalio.client import Client, WorkflowFailureError, WorkflowHandle, WorkflowHistory
from temporalio.exceptions import ActivityError, ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from handles import sealed, shared
from handles.activities import Agent
from handles.keys import Keyring
from handles.shared import WORKFLOW, BlobRef, report, workflow_id
from handles.workflow import HandleWorkflow

from .languages import (
    asked,
    java_classpath,
    java_missing,
    java_program,
    java_worker,
    own_server,
    said_to_the_end,
    said_until,
    steps_on,
)

TEXT = "the harbour plan moves the night shipment to pier nineteen before the inspectors arrive"
"""A text whose words must not be found in any history."""

KEYS = {agent: os.urandom(32) for agent in ("a", "b")}
"""Each agent's key of ``epoch-1``, for this file's run."""


def keyring(agent: str, epochs: dict[int, bytes] | None = None, active: int = 1) -> Keyring:
    """Make the keyring that a worker of an agent holds.

    Args:
        agent: The agent.
        epochs: Its keys by epoch. None for its one key of ``epoch-1``.
        active: The epoch that seals.

    Returns:
        The keyring.
    """
    return Keyring(agent, active, epochs or {1: KEYS[agent]})


def settings(folder: Path, ring: Keyring | None) -> dict[str, str]:
    """Write a keyring into the environment of a Java program, as ``HANDLES_KEY_<AGENT>`` and the rest.

    Args:
        folder: The sealed store both languages use.
        ring: The keyring. None for a program that is given no key at all.

    Returns:
        The variables.
    """
    if ring is None:
        return {"HANDLES_STATE": str(folder)}
    name = f"HANDLES_KEY_{ring.agent.upper()}"
    retired = ",".join(
        f"epoch-{epoch}={base64.b64encode(key).decode()}" for epoch, key in ring.keys.items() if epoch != ring.epoch
    )
    return {
        "HANDLES_STATE": str(folder),
        name: base64.b64encode(ring.key).decode(),
        f"{name}_ID": f"epoch-{ring.epoch}",
        f"{name}_RETIRED": retired,
    }


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone, whose clock moves in real time (see ``own_server``)."""
    async with own_server() as environment:
        with environment.auto_time_skipping_disabled():
            yield environment


@pytest.fixture(scope="module")
def folder(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The sealed store that the programs of both languages use."""
    return tmp_path_factory.mktemp("handles")


@pytest.fixture(autouse=True)
def store(folder: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Point Python's sealed store at the folder the Java programs use."""
    monkeypatch.setattr(shared, "STATE_DIR", folder)
    return folder


@pytest.fixture(scope="module")
def no_java() -> None:
    """Skip the tests that need a Java program where none can run."""
    if missing := java_missing():
        pytest.skip(missing)


@pytest.fixture(scope="module")
async def java(env: WorkflowEnvironment, folder: Path, no_java: None) -> AsyncIterator[dict[str, str]]:
    """Run a Java worker of each agent, each with its own keys; yields their queues by agent."""
    async with (
        java_worker(env, "handles.Worker", "--agent", "a", **settings(folder, keyring("a"))) as for_a,
        java_worker(env, "handles.Worker", "--agent", "b", **settings(folder, keyring("b"))) as for_b,
    ):
        yield {"a": for_a, "b": for_b}


@pytest.fixture(scope="module")
async def python_workers(env: WorkflowEnvironment, folder: Path) -> AsyncIterator[dict[str, str]]:
    """Run a Python worker of each agent, each with its own keys; yields their queues by agent."""
    queues = {agent: f"handles-{agent}-test-{uuid.uuid4().hex[:8]}" for agent in ("a", "b")}
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(shared, "STATE_DIR", folder)
        async with (
            Worker(
                env.client, task_queue=queues["a"], workflows=[HandleWorkflow], activities=[Agent(keyring("a")).work]
            ),
            Worker(
                env.client, task_queue=queues["b"], workflows=[HandleWorkflow], activities=[Agent(keyring("b")).work]
            ),
        ):
            yield queues


@dataclass(frozen=True)
class Desk:
    """Where runs are started in one pairing of languages.

    Attributes:
        client: The connection to the test's Temporal Service.
        queues: The queues of the workers whose language runs the workflow, by agent.
        steps: The queues of the workers whose language runs the step, by agent.
    """

    client: Client
    queues: dict[str, str]
    steps: dict[str, str]

    async def work(self, task: BlobRef, agent: str | None = None) -> WorkflowHandle[Any, BlobRef]:
        """Start a run on a handle, by the workflow's name, with its step on the worker of an agent.

        Args:
            task: The handle.
            agent: The agent whose worker gets the step. None for the handle's own.

        Returns:
            The run.
        """
        on = agent or task.scope
        return await self.client.start_workflow(
            WORKFLOW,
            task,
            id=f"{workflow_id(task)}-{uuid.uuid4().hex[:6]}",
            task_queue=self.queues[on],
            memo=steps_on(self.steps[on]),
            result_type=BlobRef,
        )


PAIRINGS = [("java", "java"), ("java", "python"), ("python", "java")]
"""Which language runs the workflow, and which runs the step."""


@pytest.fixture(params=PAIRINGS, ids=lambda pairing: f"{pairing[0]} workflow, {pairing[1]} step")
def desk(
    request: pytest.FixtureRequest, env: WorkflowEnvironment, java: dict[str, str], python_workers: dict[str, str]
) -> Desk:
    """One pairing of languages for a test."""
    queues = {"java": java, "python": python_workers}
    runs, steps = (queues[language] for language in request.param)
    return Desk(env.client, runs, steps)


@pytest.fixture
def python(env: WorkflowEnvironment, python_workers: dict[str, str]) -> Desk:
    """The workflow and the step in Python, to compare a pairing with."""
    return Desk(env.client, python_workers, python_workers)


def every_byte(history: WorkflowHistory) -> bytes:
    """Serialize a history as the service keeps it: every event, every payload's data as it is.

    Args:
        history: The history.

    Returns:
        The events' bytes, one after another.
    """
    return b"".join(event.SerializeToString() for event in history.events)


def plaintext_in(history: WorkflowHistory, *texts: str) -> list[str]:
    """Search a serialized history for texts and for each of their words.

    Args:
        history: The history.
        texts: The plaintexts.

    Returns:
        What was found: nothing, when the history holds no plaintext.
    """
    held = every_byte(history)
    pieces = {piece for text in texts for piece in [text, *text.split()] if len(piece) > 3}
    return sorted(piece for piece in pieces if piece.encode() in held)


def record(history: WorkflowHistory) -> list[str]:
    """Make a run's record comparable with another's: the same, with each value's name written as ``(cid)``.

    Args:
        history: The run's history.

    Returns:
        Each entry of the record, as text.
    """
    return [re.sub(r"[0-9a-f]{64}", "(cid)", json.dumps(entry, default=str)) for entry in asked(history)]


def check(what: str, cases: list[dict[str, Any]], **variables: str) -> list[dict[str, Any]]:
    """Run the Java program ``handles.Check`` on some cases.

    Args:
        what: ``seal``, ``open`` or ``replay``.
        cases: One input for each case.
        variables: Its environment besides this process's own: the keys it is given, and the server.

    Returns:
        One answer for each case.
    """
    said = subprocess.run(
        ["java", "-Xmx384m", "-cp", java_classpath(), "handles.Check", what],
        input="".join(json.dumps(case) + "\n" for case in cases),
        capture_output=True,
        text=True,
        timeout=120,
        env={**os.environ, **variables},
        check=True,
    )
    return [json.loads(line) for line in said.stdout.splitlines() if line.startswith("{")]


def server(env: WorkflowEnvironment) -> dict[str, str]:
    """Name the test's Temporal Service for a Java program.

    Args:
        env: The test server.

    Returns:
        The variables.
    """
    return {
        "TEMPORAL_ADDRESS": env.client.service_client.config.target_host,
        "TEMPORAL_NAMESPACE": env.client.namespace,
    }


async def test_a_run_takes_the_same_step_and_ends_the_same_as_in_python(desk: Desk, python: Desk) -> None:
    ring = keyring("a")
    runs = []
    for where in (desk, python):
        handle = await where.work(sealed.put(TEXT.encode(), ring))
        result = await handle.result()
        assert (result.scope, result.key_epoch) == ("a", 1)
        assert sealed.get(result, ring).decode() == report(TEXT)
        history = await handle.fetch_history()
        assert plaintext_in(history, TEXT, report(TEXT)) == [], "no word of the input or of the result"
        runs.append(record(history))
    assert runs[0] == runs[1]
    assert '"work on a handle of agent a"' in runs[0][0]


async def test_agent_b_s_java_worker_refuses_agent_a_s_handle_as_python_s_does(desk: Desk, python: Desk) -> None:
    task = sealed.put(TEXT.encode(), keyring("a"))
    refusals = []
    for where in (desk, python):
        with pytest.raises(WorkflowFailureError) as failed:
            await (await where.work(task, agent="b")).result()
        step = failed.value.cause
        assert isinstance(step, ActivityError) and isinstance(step.cause, ApplicationError)
        refusals.append((step.cause.type, step.cause.non_retryable, step.cause.message))
    assert refusals[0] == refusals[1] == ("NoKey", True, "this worker holds no key of agent a, only of agent b")
    opened = await (await desk.work(task)).result()
    assert sealed.get(opened, keyring("a")).decode() == report(TEXT), "a's own worker opens it"


def test_a_value_sealed_in_one_language_opens_in_the_other(folder: Path, no_java: None) -> None:
    ring = keyring("a")
    [made] = check("seal", [{"agent": "a", "text": TEXT}], **settings(folder, ring))
    ref = BlobRef(**made["ref"])
    assert (ref.scope, ref.key_epoch) == ("a", 1) and TEXT.encode() not in (
        folder / "blobs" / "a" / ref.cid
    ).read_bytes()
    assert sealed.get(ref, ring).decode() == TEXT, "sealed in Java, opened in Python"

    ours = sealed.put(TEXT.encode(), ring)
    [opened] = check("open", [{"agent": "a", "ref": dataclasses.asdict(ours)}], **settings(folder, ring))
    assert opened == {"text": TEXT}, "sealed in Python, opened in Java"
    cases = [
        {"agent": "b", "ref": dataclasses.asdict(ours)},
        {"agent": "a", "ref": dataclasses.asdict(dataclasses.replace(ours, key_epoch=2))},
    ]
    refused = check("open", cases, **{**settings(folder, keyring("b")), **settings(folder, ring)})
    assert refused == [
        {"refused": "NoKey", "message": "this worker holds no key of agent a, only of agent b"},
        {"refused": "NoKey", "message": "this worker holds no key epoch-2 of agent a"},
    ]


async def test_after_a_rotation_a_java_history_replays_and_old_results_open_until_their_epoch_is_removed(
    env: WorkflowEnvironment, folder: Path, tmp_path: Path, no_java: None
) -> None:
    first, second = KEYS["a"], os.urandom(32)
    before, rotated, removed = keyring("a"), keyring("a", {1: first, 2: second}, 2), keyring("a", {2: second}, 2)

    async def run(ring: Keyring) -> tuple[BlobRef, WorkflowHistory]:
        """Run once on a Java worker of agent a that holds this keyring."""
        async with java_worker(env, "handles.Worker", "--agent", "a", **settings(folder, ring)) as queue:
            handle = await Desk(env.client, {"a": queue}, {"a": queue}).work(sealed.put(TEXT.encode(), ring))
            return await handle.result(), await handle.fetch_history()

    old_result, old_history = await run(before)
    recorded = tmp_path / "history.json"
    recorded.write_text(old_history.to_json())
    # A replay runs no activity, so it opens no handle and needs no key: the program is given none, and no key file.
    nothing = {**server(env), **settings(tmp_path / "nothing-here", None)}
    assert check("replay", [{"history": str(recorded)}], **nothing) == [{"replay": ""}]

    new_result, _ = await run(rotated)
    assert (old_result.key_epoch, new_result.key_epoch) == (1, 2), "the new result is sealed under epoch-2"
    cases = [{"agent": "a", "ref": dataclasses.asdict(ref)} for ref in (old_result, new_result)]
    assert check("open", cases, **settings(folder, rotated)) == [{"text": report(TEXT)}] * 2, "epoch-1 still opens"
    assert check("open", cases, **settings(folder, removed)) == [
        {"refused": "NoKey", "message": "this worker holds no key epoch-1 of agent a"},
        {"text": report(TEXT)},
    ]
    assert check("replay", [{"history": str(recorded)}], **nothing) == [{"replay": ""}], "and it still replays"


async def test_the_java_worker_and_starter_use_the_agent_s_own_queue_and_say_what_python_says(
    env: WorkflowEnvironment, folder: Path, no_java: None
) -> None:
    ring = keyring("a")
    async with java_program(env, "handles.Worker", "--agent", "a", **settings(folder, ring)) as worker:
        assert await said_until(worker, "seals") == ring.describe() == "agent a: epoch-1 seals"
        assert "polling task queue 'handles-a-java'" in await said_until(worker, "polling task queue")
        async with java_program(env, "handles.Start", "--agent", "a", TEXT, **settings(folder, ring)) as starter:
            said = await said_to_the_end(starter)
    assert len(said) == 2 and said[1] == report(TEXT), said
    assert re.fullmatch(r"started handles-a-[0-9a-f]{12}", said[0]), said
    run = env.client.get_workflow_handle(said[0].removeprefix("started "), result_type=BlobRef)
    assert sealed.get(await run.result(), ring).decode() == report(TEXT)
    history = await run.fetch_history()
    queues = [
        event.activity_task_scheduled_event_attributes.task_queue.name
        for event in history.events
        if event.HasField("activity_task_scheduled_event_attributes")
    ]
    assert queues == ["handles-a-java"] and plaintext_in(history, TEXT, report(TEXT)) == []

    async with java_program(env, "handles.Start", TEXT) as process:
        said, _ = await asyncio.wait_for(process.communicate(), 60)
    assert (process.returncode, said.decode().strip()) == (2, "error: the following arguments are required: --agent")
    async with java_program(env, "handles.Worker", "--agent", "A") as process:
        said, _ = await asyncio.wait_for(process.communicate(), 60)
    assert process.returncode == 2
    assert (
        said.decode().strip() == "error: 'A' is not an agent's name: small letters and digits, beginning with a letter"
    )
