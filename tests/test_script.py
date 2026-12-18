"""``python/script/attach.py``: an unchanged script becomes a workflow, and survives what a workflow survives.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import uuid
from pathlib import Path

import pytest
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from script import attach
from script.attach import Done, Job, Script, ScriptWorkflow, Steps

TOTAL, STRICT = "tests.scripts:total", "tests.scripts:strict"


@pytest.fixture(autouse=True)
def log(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Where the scripts write down what they did."""
    path = tmp_path / "script.log"
    monkeypatch.setenv("SCRIPT_LOG", str(path))
    return path


def test_it_finds_the_steps_by_itself() -> None:
    assert Script(TOTAL).names == ["add", "strict", "tell"]
    assert Script("script.release:release").names == ["announce", "build", "check", "deploy"]
    with pytest.raises(ValueError, match="no public functions"):
        Script("keyword:iskeyword")


def test_recorded_steps_return_their_result_and_one_more_is_carried_out(log: Path) -> None:
    script = Script(TOTAL)
    first = script.advance([[1, 2, 3]], [], carry_out=False)
    assert (first.next, log.exists()) == ("Add a number (0, 1)", False)
    progress = script.advance([[1, 2, 3]], [Done("Add a number (0, 1)", 1)])
    assert (progress.done, progress.next) == (Done("Add a number (1, 2)", 3), "Add a number (3, 3)")
    assert log.read_text() == "add 2"


def test_a_changed_script_is_noticed() -> None:
    with pytest.raises(ApplicationError, match="was the script changed"):
        Script(TOTAL).advance([[1, 2]], [Done("Something else", 1)])


async def run_script(env: WorkflowEnvironment, target: str, *arguments: object) -> object:
    """Run a script through Temporal, with a worker of its own.

    Args:
        env: The test's Temporal Service.
        target: The script's module and function, as ``module:function``.
        *arguments: What the function is called with.

    Returns:
        What the function returned.
    """
    queue = f"script-test-{uuid.uuid4().hex[:8]}"
    script = Script(target)
    job = Job(list(arguments), script.advance(list(arguments), [], carry_out=False).next)
    async with Worker(env.client, task_queue=queue, workflows=[ScriptWorkflow], activities=[Steps(script).run_step]):
        return await env.client.execute_workflow(ScriptWorkflow.run, job, id=queue, task_queue=queue)


async def test_a_failing_step_is_tried_again_without_the_script_noticing(env: WorkflowEnvironment, log: Path) -> None:
    assert await run_script(env, TOTAL, [1, 2, 3]) == {"total": 6}
    assert log.read_text().splitlines() == ["add 1", "add 2", "add 3", "tell 6", "tell 6"]


async def test_a_script_that_gives_up_ends_the_workflow(env: WorkflowEnvironment) -> None:
    assert await run_script(env, STRICT, 1) == 2
    with pytest.raises(ApplicationError, match="the script stopped: below zero"):
        Script(STRICT).advance([-1], [])


async def test_starting_needs_no_worker(quiet_server: WorkflowEnvironment) -> None:
    handle = await attach.start(quiet_server.client, TOTAL, f"script-{uuid.uuid4().hex[:8]}", [1])
    assert (await handle.describe()).task_queue == attach.TASK_QUEUE
