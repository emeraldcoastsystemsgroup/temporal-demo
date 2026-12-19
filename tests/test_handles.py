"""An agent's data is readable only by that agent's worker, and the history carries only handles to it.

Each agent has a keyring of its own (``python/handles/keys.py``); its values are sealed with it and kept beside
Temporal (``python/handles/sealed.py``); ``HandleWorkflow`` passes the handle to the agent's own worker and never sees
the plaintext. The tests run the real workflow and activity on a test server of this file's own, with the agents'
real task queues, ``handles-a`` and ``handles-b``.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import base64
import dataclasses
import hashlib
import os
import re
import signal
import sys
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from temporalio.client import Client, WorkflowFailureError, WorkflowHistory
from temporalio.exceptions import ActivityError, ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

from agent.blobs import BlobError
from blocks.policy import STEPS_QUEUE
from handles import keys, sealed, shared
from handles.activities import Agent
from handles.keys import Keyring
from handles.sealed import NoKeyError
from handles.shared import WORKFLOW, BlobRef, report, task_queue, workflow_id
from handles.start import start
from handles.workflow import HandleWorkflow

from .languages import own_server

TEXT = "the harbour plan moves the night shipment to pier nineteen before the inspectors arrive"
"""A text whose words must not be found in any history."""


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone, so the agents' own task queues are free for its workers."""
    async with own_server() as environment:
        yield environment


@pytest.fixture(autouse=True)
def folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The sealed values and the key files of one test, and no agent's keys in the environment."""
    monkeypatch.setattr(shared, "STATE_DIR", tmp_path / "handles")
    for name in list(os.environ):
        if name.startswith("HANDLES_KEY_"):
            monkeypatch.delenv(name)
    return tmp_path / "handles"


def keyring(
    monkeypatch: pytest.MonkeyPatch, agent: str, active: tuple[str, bytes], retired: dict[str, bytes] | None = None
) -> Keyring:
    """Give an agent its keys in the environment, as a key service would, and read its keyring as a worker does.

    Args:
        monkeypatch: Sets the variables for the test.
        agent: The agent.
        active: The active key's epoch name and its key.
        retired: The retired keys by their epoch names.

    Returns:
        The keyring that ``keys.load`` reads from them.
    """
    name = keys.variable(agent)
    monkeypatch.setenv(name, base64.b64encode(active[1]).decode())
    monkeypatch.setenv(f"{name}_ID", active[0])
    old = ",".join(f"{epoch}={base64.b64encode(key).decode()}" for epoch, key in (retired or {}).items())
    monkeypatch.setenv(f"{name}_RETIRED", old)
    return keys.load(agent)


@asynccontextmanager
async def worker_of(client: Client, ring: Keyring) -> AsyncIterator[None]:
    """Run one agent's worker on that agent's own task queue, with that agent's keyring and no other.

    Args:
        client: The connection to the test's Temporal Service.
        ring: The agent's keyring.
    """
    steps = [Agent(ring).work]
    async with Worker(client, task_queue=task_queue(ring.agent), workflows=[HandleWorkflow], activities=steps):
        yield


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


async def replays(history: WorkflowHistory) -> None:
    """Replay a history with the workflow alone: no activity, no keyring, no key in the environment or on disk.

    Args:
        history: The recorded history.
    """
    await Replayer(workflows=[HandleWorkflow]).replay_workflow(history)


def test_a_worker_reads_its_own_agent_s_keyring_and_no_other(monkeypatch: pytest.MonkeyPatch, folder: Path) -> None:
    first, second, other = os.urandom(32), os.urandom(32), os.urandom(32)
    ring = keyring(monkeypatch, "a", ("epoch-2", second), {"epoch-1": first})
    theirs = keyring(monkeypatch, "b", ("epoch-1", other))
    assert (ring.agent, ring.epoch, dict(ring.keys)) == ("a", 2, {1: first, 2: second})
    assert (theirs.agent, theirs.epoch, dict(theirs.keys)) == ("b", 1, {1: other}), "none of a's keys"
    assert ring.describe() == "agent a: epoch-2 seals, epoch-1 retired"
    assert theirs.describe() == "agent b: epoch-1 seals"
    assert second.hex() not in repr(ring), "a keyring does not show its keys"

    made = keys.load("c")
    assert (made.epoch, keys.key_file("c")) == (1, folder / "keys" / "c.key"), "without variables: a file, epoch-1"
    assert keys.load("c").key == made.key == (folder / "keys" / "c.key").read_bytes()
    for wrong in ("A", "1a", "a-b", "../a"):
        with pytest.raises(ValueError, match="is not an agent's name"):
            keys.load(wrong)
    monkeypatch.setenv("HANDLES_KEY_D_ID", "second")
    with pytest.raises(ValueError, match="is not a key epoch's name"):
        keys.load("d")


def test_a_sealed_value_holds_no_plaintext_and_opens_only_with_its_agent_s_key(
    monkeypatch: pytest.MonkeyPatch, folder: Path
) -> None:
    ring = keyring(monkeypatch, "a", ("epoch-1", os.urandom(32)))
    theirs = keyring(monkeypatch, "b", ("epoch-1", os.urandom(32)))
    ref = sealed.put(TEXT.encode(), ring)
    kept = folder / "blobs" / "a" / ref.cid
    assert (ref.scope, ref.key_epoch, kept.exists()) == ("a", 1, True)
    assert TEXT.encode() not in kept.read_bytes() and b"shipment" not in kept.read_bytes()
    assert ref.cid == hashlib.sha256(kept.read_bytes()).hexdigest() != hashlib.sha256(TEXT.encode()).hexdigest()
    assert sealed.put(TEXT.encode(), ring).cid != ref.cid, "a handle does not tell that two texts are the same"
    assert sealed.get(ref, ring) == TEXT.encode()

    with pytest.raises(NoKeyError) as refused:
        sealed.get(ref, theirs)
    assert (refused.value.type, refused.value.non_retryable) == ("NoKey", True)
    assert refused.value.message == "this worker holds no key of agent a, only of agent b"
    with pytest.raises(NoKeyError, match="holds no key epoch-2 of agent a"):
        sealed.get(dataclasses.replace(ref, key_epoch=2), ring)

    # The same bytes passed off as b's: b's key of that epoch does not open them, because the agent is bound in.
    (folder / "blobs" / "b").mkdir(parents=True)
    (folder / "blobs" / "b" / ref.cid).write_bytes(kept.read_bytes())
    with pytest.raises(NoKeyError, match="the key epoch-1 of agent b here does not open it"):
        sealed.get(dataclasses.replace(ref, scope="b"), theirs)
    kept.write_bytes(kept.read_bytes()[:-1] + b"!")
    with pytest.raises(BlobError, match="was changed after it was written"):
        sealed.get(ref, ring)


async def test_the_history_holds_handles_and_no_plaintext(
    env: WorkflowEnvironment, monkeypatch: pytest.MonkeyPatch
) -> None:
    ring = keyring(monkeypatch, "a", ("epoch-1", os.urandom(32)))
    async with worker_of(env.client, ring):
        handle = await start(env.client, TEXT, ring)
        result = await handle.result()
    assert handle.id.startswith("handles-a-") and isinstance(result, BlobRef)
    assert (result.scope, result.key_epoch) == ("a", 1)
    assert sealed.get(result, ring).decode() == report(TEXT) == "14 words, the longest: inspectors"

    history = await handle.fetch_history()
    held = every_byte(history)
    assert handle.id.removeprefix("handles-a-").encode() in held and result.cid.encode() in held, "the handles are"
    assert plaintext_in(history, TEXT, report(TEXT)) == [], "no word of the input or of the result"
    assert plaintext_in(history, "handle agent") == ["agent", "handle"], "the search reads the step's label"
    queues = [
        event.activity_task_scheduled_event_attributes.task_queue.name
        for event in history.events
        if event.HasField("activity_task_scheduled_event_attributes")
    ]
    assert queues == ["handles-a"], "the step was asked for on the queue of the handle's agent"


async def test_agent_b_s_worker_refuses_agent_a_s_handle_and_a_s_own_worker_opens_it(
    env: WorkflowEnvironment, monkeypatch: pytest.MonkeyPatch
) -> None:
    ring = keyring(monkeypatch, "a", ("epoch-1", os.urandom(32)))
    theirs = keyring(monkeypatch, "b", ("epoch-1", os.urandom(32)))
    task = sealed.put(TEXT.encode(), ring)
    async with worker_of(env.client, ring), worker_of(env.client, theirs):
        refused = await env.client.start_workflow(
            WORKFLOW,
            task,
            id=f"{workflow_id(task)}-on-b",
            task_queue=task_queue("b"),
            memo={STEPS_QUEUE: task_queue("b")},
            result_type=BlobRef,
        )
        with pytest.raises(WorkflowFailureError) as failed:
            await refused.result()
        opened = await env.client.start_workflow(
            WORKFLOW, task, id=workflow_id(task), task_queue=task_queue("a"), result_type=BlobRef
        )
        result = await opened.result()

    step = failed.value.cause
    assert isinstance(step, ActivityError) and isinstance(step.cause, ApplicationError)
    assert (step.cause.type, step.cause.non_retryable) == ("NoKey", True)
    assert step.cause.message == "this worker holds no key of agent a, only of agent b"
    tries = [
        event.activity_task_started_event_attributes.attempt
        for event in (await refused.fetch_history()).events
        if event.HasField("activity_task_started_event_attributes")
    ]
    assert tries == [1], "not retried: another try would find no key either"
    assert sealed.get(result, ring).decode() == report(TEXT)


async def test_after_a_rotation_old_histories_replay_and_old_results_open_until_their_epoch_is_removed(
    env: WorkflowEnvironment, monkeypatch: pytest.MonkeyPatch, folder: Path
) -> None:
    first, second = os.urandom(32), os.urandom(32)
    before = keyring(monkeypatch, "a", ("epoch-1", first))
    async with worker_of(env.client, before):
        old_run = await start(env.client, TEXT, before)
        old_result = await old_run.result()
    old_history = await old_run.fetch_history()
    assert old_result.key_epoch == 1

    rotated = keyring(monkeypatch, "a", ("epoch-2", second), {"epoch-1": first})
    # A replay runs no activity, so it opens no handle and needs no key at all: none in the environment, none on disk.
    for name in ("HANDLES_KEY_A", "HANDLES_KEY_A_ID", "HANDLES_KEY_A_RETIRED"):
        monkeypatch.delenv(name)
    monkeypatch.setattr(shared, "STATE_DIR", folder.parent / "nothing-here")
    await replays(old_history)
    monkeypatch.setattr(shared, "STATE_DIR", folder)

    async with worker_of(env.client, rotated):
        new_run = await start(env.client, TEXT, rotated)
        new_result = await new_run.result()
    assert new_result.key_epoch == 2, "sealed under the active epoch"
    assert sealed.get(new_result, rotated).decode() == report(TEXT)
    assert sealed.get(old_result, rotated).decode() == report(TEXT), "epoch-1 is retired: it still opens"

    removed = keyring(monkeypatch, "a", ("epoch-2", second))
    with pytest.raises(NoKeyError, match="this worker holds no key epoch-1 of agent a"):
        sealed.get(old_result, removed)
    await replays(old_history)  # the history still replays: it holds handles, and opening them is not replaying
    async with worker_of(env.client, removed):
        refused = await env.client.start_workflow(
            WORKFLOW, old_result, id=f"handles-a-{uuid.uuid4().hex[:12]}", task_queue="handles-a"
        )
        with pytest.raises(WorkflowFailureError) as failed:
            await refused.result()
    assert isinstance(failed.value.cause, ActivityError)
    assert isinstance(failed.value.cause.cause, ApplicationError) and failed.value.cause.cause.type == "NoKey"


async def test_the_worker_and_the_starter_take_the_agent_s_keys_from_the_environment(
    env: WorkflowEnvironment, folder: Path
) -> None:
    key = base64.b64encode(os.urandom(32)).decode()
    there = {
        **os.environ,
        "TEMPORAL_ADDRESS": env.client.service_client.config.target_host,
        "TEMPORAL_NAMESPACE": env.client.namespace,
        "HANDLES_STATE": str(folder),
        "HANDLES_KEY_A": key,
        "HANDLES_KEY_A_ID": "epoch-3",
    }
    pipe = asyncio.subprocess.PIPE
    worker = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "handles.worker", "--agent", "a", env=there, stdout=pipe, stderr=asyncio.subprocess.STDOUT
    )
    try:
        assert worker.stdout is not None
        said = [(await asyncio.wait_for(worker.stdout.readline(), 60)).decode().strip() for _ in range(2)]
        assert said[0] == "agent a: epoch-3 seals" and "polling task queue 'handles-a'" in said[1], said
        starter = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "handles.start", "--agent", "a", TEXT, env=there, stdout=pipe, stderr=pipe
        )
        out, errors = await asyncio.wait_for(starter.communicate(), 60)
    finally:
        worker.send_signal(signal.SIGINT)
        await worker.wait()
    lines = out.decode().splitlines()
    assert starter.returncode == 0 and len(lines) == 2, errors.decode()
    assert re.fullmatch(r"started handles-a-[0-9a-f]{12}", lines[0]) and lines[1] == report(TEXT)
    history = await env.client.get_workflow_handle(lines[0].removeprefix("started ")).fetch_history()
    assert plaintext_in(history, TEXT, report(TEXT)) == []
    assert [path.name for path in (folder / "keys").glob("*")] == [], "the key came from the environment, not a file"
