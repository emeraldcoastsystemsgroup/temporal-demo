"""The workflow that follows a run in n8n and its two steps in Java, against those in Python.

Each test runs three times: the workflow and the steps in Java; the workflow in Java with the steps in Python; and the
workflow in Python with the steps in Java. The fourth pairing, all in Python, is ``tests/test_n8n.py``, and here it is
what every other pairing is compared with.

The wrapper, ``python/n8n/attach.cjs``, and the engine it is loaded into are the same in every pairing. What differs is
the task queue the wrapper starts a run on, which its variable ``TEMPORAL_TASK_QUEUE`` names.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import shutil
import threading
import time
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
import uvicorn
from fastapi import FastAPI
from temporalio import workflow
from temporalio.client import Client, WorkflowFailureError, WorkflowHandle
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError, CancelledError
from temporalio.service import RPCError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import UnsandboxedWorkflowRunner, Worker

from n8n.activities import ALL
from n8n.shared import Again, Finished, Request, Start
from n8n.workflow import N8nWorkflow

from .languages import asked, java_missing, java_worker, own_server, steps_on
from .test_cancel import how_it_ended
from .test_n8n import Engine, free_port

pytestmark = pytest.mark.skipif(not shutil.which("node"), reason="needs Node.js")


@dataclass(frozen=True)
class Side:
    """One pairing of languages.

    Attributes:
        queue: The task queue of the worker whose language runs the workflow: the wrapper starts a run there.
        steps: The task queue of the worker whose language runs the steps, where it is another.
    """

    queue: str
    steps: str | None


class Temporal:
    """The one call of Temporal's HTTP interface that the wrapper makes; the test server does not have it."""

    def __init__(self, client: Client, loop: asyncio.AbstractEventLoop) -> None:
        """Serve the call on a port of its own.

        Args:
            client: The connection to the test server.
            loop: The loop that the connection belongs to.
        """
        self.steps: str | None = None
        api = FastAPI()

        @api.post("/api/v1/namespaces/default/workflows/{workflow_id}")
        def start(workflow_id: str, body: dict[str, Any]) -> dict[str, str]:
            """Start a workflow by its name on the task queue the wrapper names, as Temporal's HTTP interface does."""
            given = body["input"][0]
            call = client.start_workflow(
                body["workflowType"]["name"],
                Start(Request(**given["request"]), given["node"]),
                id=workflow_id,
                task_queue=body["taskQueue"]["name"],
                memo=steps_on(self.steps),
            )
            asyncio.run_coroutine_threadsafe(call, loop).result(10)
            return {}

        self.server = uvicorn.Server(uvicorn.Config(api, port=0, log_level="warning"))
        threading.Thread(target=self.server.run, daemon=True).start()
        while not self.server.started:
            time.sleep(0.01)
        self.address = f"http://127.0.0.1:{self.server.servers[0].sockets[0].getsockname()[1]}"


class Paired(Engine):
    """The engine of ``tests/test_n8n.py`` on ports that stay the same, for one pairing after the other.

    The Java worker lives as long as this file and is told once where the wrapper listens. The engine's own port is
    in what the first node gives, so two runs that are compared need the same one.
    """

    def __init__(self, folder: Path, temporal: Temporal, port: int, attached: int) -> None:
        """Choose its files, and take the ports it is given.

        Args:
            folder: Where it writes what it ran and what it said.
            temporal: What stands in for Temporal's HTTP interface.
            port: Where the engine takes requests.
            attached: Where the wrapper takes the worker's calls.
        """
        super().__init__(folder, temporal.address, "")
        self.temporal = temporal
        self.port, self.attached = port, attached
        self._environment.update(N8N_PORT=str(port), ATTACH_PORT=str(attached))

    async def serve(self, side: Side) -> None:
        """Start the engine afresh for one pairing: it knows no earlier run, and no node has been tried.

        Args:
            side: Where the wrapper starts runs, and where their steps are asked for.
        """
        self.crash()
        self.log.unlink(missing_ok=True)
        self.temporal.steps = side.steps
        self._environment["TEMPORAL_TASK_QUEUE"] = side.queue
        await asyncio.to_thread(self.start)

    async def started(self, client: Client, run: str, earlier: str = "") -> WorkflowHandle[Any, Any]:
        """Wait for the workflow that the wrapper starts for a request.

        Args:
            client: The connection to the test's Temporal Service.
            run: The workflow's id.
            earlier: The run id of a workflow that had this id before and has ended, which is not the one meant.

        Returns:
            The workflow that was started.

        Raises:
            TimeoutError: It was not started in ten seconds.
        """
        for _ in range(200):
            try:
                found = (await client.get_workflow_handle(run).describe()).run_id
            except RPCError:  # not started yet
                found = None
            if found and found != earlier:
                return client.get_workflow_handle(run, run_id=found)
            await asyncio.sleep(0.05)
        raise TimeoutError(self.output.read_text())


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone, in place of the session's (see ``own_server``)."""
    async with own_server() as environment:
        yield environment


@pytest.fixture(scope="module")
def ports() -> tuple[int, int]:
    """The engine's port and the wrapper's, the same for every test of this file."""
    return free_port(), free_port()


@pytest.fixture(scope="module")
async def java(env: WorkflowEnvironment, ports: tuple[int, int]) -> AsyncIterator[str]:
    """Run the worker beside n8n in Java for the tests of this file; yields its task queue."""
    if missing := java_missing():
        pytest.skip(missing)
    async with java_worker(env, "n8n.Worker", N8N_ATTACHED=f"http://127.0.0.1:{ports[1]}") as queue:
        yield queue


@pytest.fixture
async def python(
    env: WorkflowEnvironment, ports: tuple[int, int], monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[str]:
    """Run the worker beside n8n in Python for one test; yields its task queue."""
    monkeypatch.setenv("N8N_ATTACHED", f"http://127.0.0.1:{ports[1]}")
    queue = f"n8n-test-{uuid.uuid4().hex[:8]}"
    async with Worker(env.client, task_queue=queue, workflows=[N8nWorkflow], activities=ALL):
        yield queue


PAIRINGS = [("java", "java"), ("java", "python"), ("python", "java")]
"""Which language runs the workflow, and which runs the steps."""


@pytest.fixture(params=PAIRINGS, ids=lambda pairing: f"{pairing[0]} workflow, {pairing[1]} steps")
def theirs(request: pytest.FixtureRequest, java: str, python: str) -> Side:
    """One pairing of languages for a test."""
    queues = {"java": java, "python": python}
    workflow, steps = (queues[language] for language in request.param)
    return Side(workflow, None if steps == workflow else steps)


@pytest.fixture
def ours(python: str) -> Side:
    """The workflow and the steps in Python, to compare a pairing with."""
    return Side(python, None)


@pytest.fixture
async def engine(env: WorkflowEnvironment, tmp_path: Path, ports: tuple[int, int]) -> AsyncIterator[Paired]:
    """The engine with the wrapper loaded into it, not started yet: ``serve`` starts it for a pairing."""
    temporal = Temporal(env.client, asyncio.get_running_loop())
    engine = Paired(tmp_path, temporal, *ports)
    yield engine
    engine.crash()
    temporal.server.should_exit = True


@workflow.defn
class SentAgain:
    """Sends a run to n8n again with what a test says is recorded of it, and then asks for one of its steps."""

    @workflow.run
    async def run(self, queue: str, again: Again, number: int) -> Finished:
        """Ask the worker beside n8n for the two steps, each once.

        Args:
            queue: The task queue of the worker whose steps are asked for.
            again: The request that started the run, and what is recorded of it.
            number: The step to ask for after that, from 0.

        Returns:
            What the step gave.
        """
        once = RetryPolicy(maximum_attempts=1)
        await workflow.execute_activity(
            "run_again", again, task_queue=queue, start_to_close_timeout=timedelta(seconds=30), retry_policy=once
        )
        finished: Finished = await workflow.execute_activity(
            "run_node",
            number,
            task_queue=queue,
            result_type=Finished,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=once,
        )
        return finished


def labels(said: list[tuple[Any, ...]]) -> list[str]:
    """Pick the labels of the steps out of what a run asked for.

    Args:
        said: What ``asked`` lists for a run.

    Returns:
        The labels, in the order the steps were asked for.
    """
    return [entry[2] for entry in said if entry[0] == "step"]


async def test_every_node_is_a_step_and_the_same_one_as_in_python(
    env: WorkflowEnvironment, engine: Paired, ours: Side, theirs: Side
) -> None:
    run, earlier, said = f"n8n-{uuid.uuid4().hex[:8]}", "", []
    for side in (ours, theirs):
        await engine.serve(side)
        await asyncio.to_thread(engine.request, run, "a", "b")
        handle = await engine.started(env.client, run, earlier)
        assert await handle.result() == {"state": "completed", "last": "b"}
        assert await handle.query("stage") == "completed"
        assert engine.ran() == ["trigger", "a", "b", "end after b"]
        assert (await handle.describe()).task_queue == side.queue
        earlier = handle.run_id or ""
        said.append(asked(await handle.fetch_history()))
    assert said[1] == said[0]
    assert labels(said[1]) == ["trigger", "a", "b"]
    assert [entry[1] for entry in said[1] if entry[0] == "step"] == ["run_node"] * 3


async def test_after_a_crash_the_run_is_sent_again_and_finished_nodes_do_not_run_again(
    env: WorkflowEnvironment, engine: Paired, ours: Side, theirs: Side
) -> None:
    run, earlier, said = f"n8n-{uuid.uuid4().hex[:8]}", "", []
    for side in (ours, theirs):
        await engine.serve(side)
        await asyncio.to_thread(engine.request, run, "a", "slow", "b")
        handle = await engine.started(env.client, run, earlier)
        await engine.until("a")
        await asyncio.sleep(0.4)  # the slow node is running now
        engine.crash()
        await asyncio.to_thread(engine.start)
        assert await handle.result() == {"state": "completed", "last": "b"}
        assert engine.ran() == ["trigger", "a", "slow", "b", "end after b"]
        earlier = handle.run_id or ""
        said.append(asked(await handle.fetch_history()))
    assert said[1] == said[0]
    again = "n8n was gone: send the run again, with 2 recorded steps"
    assert labels(said[1]) == ["trigger", "a", "slow", again, "slow", "b"]
    sent = next(entry for entry in said[1] if entry[0] == "step" and entry[1] == "run_again")
    assert sent[3][0]["request"] == {"method": "POST", "path": "/webhook/x", "body": {"nodes": ["a", "slow", "b"]}}
    assert [(done["node"], done["next"], done["error"]) for done in sent[3][0]["finished"]] == [
        ("trigger", "a", None),
        ("a", "slow", None),
    ]


async def test_a_node_is_tried_again_while_a_system_is_busy(
    env: WorkflowEnvironment, engine: Paired, ours: Side, theirs: Side
) -> None:
    run, earlier, said = f"n8n-{uuid.uuid4().hex[:8]}", "", []
    for side in (ours, theirs):
        await engine.serve(side)
        await asyncio.to_thread(engine.request, run, "busy", "b")
        handle = await engine.started(env.client, run, earlier)
        assert await handle.result() == {"state": "completed", "last": "b"}
        assert engine.ran() == ["trigger", "busy", "b", "end after b"]
        earlier = handle.run_id or ""
        said.append(asked(await handle.fetch_history()))
    assert said[1] == said[0]
    assert labels(said[1]) == ["trigger", "busy", "b"]


async def test_a_refusal_ends_the_run_in_both_with_the_same_failure(
    env: WorkflowEnvironment, engine: Paired, ours: Side, theirs: Side
) -> None:
    run, earlier, said = f"n8n-{uuid.uuid4().hex[:8]}", "", []
    for side in (ours, theirs):
        await engine.serve(side)
        await asyncio.to_thread(engine.request, run, "a", "refused", "b")
        handle = await engine.started(env.client, run, earlier)
        with pytest.raises(WorkflowFailureError) as failure:
            await handle.result()
        cause = failure.value.cause
        assert isinstance(cause, ApplicationError)
        assert (cause.message, cause.type, cause.non_retryable) == ("refused: HTTP 422: no", "NodeRefused", True)
        assert await how_it_ended(handle) == "FAILED"
        assert await handle.query("stage") == "refused"
        assert engine.ran() == ["trigger", "a"]
        assert "run failed: no" in engine.output.read_text()
        earlier = handle.run_id or ""
        said.append(asked(await handle.fetch_history()))
    assert said[1] == said[0]
    assert said[1][-1] == ("failed", "refused: HTTP 422: no", "NodeRefused")


async def test_while_n8n_does_not_answer_a_step_is_tried_again_and_a_cancel_ends_the_run(
    env: WorkflowEnvironment, engine: Paired, ours: Side, theirs: Side
) -> None:
    failures = []
    for side in (ours, theirs):  # the engine is not started: nobody listens where the wrapper would
        handle = await env.client.start_workflow(
            "N8nWorkflow",
            Start(Request("POST", "/webhook/x", {"nodes": []}), "trigger"),
            id=f"n8n-{uuid.uuid4().hex[:8]}",
            task_queue=side.queue,
            memo=steps_on(side.steps),
        )
        for _ in range(200):
            pending = (await handle.describe()).raw_description.pending_activities
            if pending and pending[0].attempt >= 2:
                break
            await asyncio.sleep(0.05)
        assert pending and pending[0].activity_type.name == "run_node"
        failure = pending[0].last_failure
        failures.append((failure.message, failure.application_failure_info.type))
        assert await handle.query("stage") == "trigger"
        await handle.cancel()
        with pytest.raises(WorkflowFailureError) as ended:
            await handle.result()
        assert isinstance(ended.value.cause, CancelledError)
        assert await how_it_ended(handle) == "CANCELED"
    assert failures[1] == failures[0] == ("n8n does not answer", "N8nDown")


@pytest.mark.parametrize("language", ["python", "java"], ids=lambda language: f"{language} steps")
async def test_a_step_of_a_run_that_n8n_ended_fails_for_good_with_what_n8n_said(
    env: WorkflowEnvironment, engine: Paired, java: str, python: str, language: str
) -> None:
    await engine.serve(Side(python, None))
    # What is recorded says the second node was "a", and the request names "c": the workflow in n8n was changed.
    recorded = [Finished("trigger", {"data": [[{"json": {"from": "trigger"}}]]}, next="a"), Finished("a", {"data": []})]
    again = Again(Request("POST", "/webhook/x", {"nodes": ["c"]}), recorded)
    asking = f"n8n-{uuid.uuid4().hex[:8]}"
    runner = UnsandboxedWorkflowRunner()  # the workflow is in this file, which the sandbox would load a second time
    async with Worker(env.client, task_queue=asking, workflows=[SentAgain], workflow_runner=runner):
        with pytest.raises(WorkflowFailureError) as failure:
            queue = {"python": python, "java": java}[language]
            await env.client.execute_workflow(SentAgain.run, args=[queue, again, 2], id=asking, task_queue=asking)
    step = failure.value.cause
    assert isinstance(step, ActivityError)
    cause = step.cause
    assert isinstance(cause, ApplicationError)
    changed = 'the workflow was changed during this run: step 2 was "a" and is now "c"'
    assert (cause.message, cause.type, cause.non_retryable) == (changed, "RunEnded", True)
    assert engine.ran() == [], "no node ran: the first one is recorded, and the second is another one now"
