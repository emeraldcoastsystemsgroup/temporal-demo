"""The release script as a workflow: its functions as activities, its order and its rule in ``ReleaseScriptWorkflow``.

The script itself (``python/script/release.py``) is not changed and runs alone as before; the workflow calls its
functions one by one, each as an activity, so a worker that dies in the middle loses nothing and repeats nothing.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from temporalio.api.history.v1 import HistoryEvent
from temporalio.client import Client, WorkflowFailureError
from temporalio.converter import DataConverter
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from script import activities, release
from script.activities import ALL
from script.shared import FEWEST_CHECKS, workflow_id
from script.start import start
from script.workflow import ReleaseScriptWorkflow


@pytest.fixture(autouse=True)
def log(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Where the script notes what it did, and steps that take no time."""
    path = tmp_path / "release.log"
    monkeypatch.setattr(release, "LOG", path)
    monkeypatch.setattr(release, "SECONDS", 0.0)
    return path


@pytest.fixture
async def worker(env: WorkflowEnvironment, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Client]:
    """A worker of the release script on a queue of its own, which the starter uses; yields the client."""
    queue = f"script-test-{uuid.uuid4().hex[:8]}"
    monkeypatch.setattr("script.start.TASK_QUEUE", queue)
    async with Worker(env.client, task_queue=queue, workflows=[ReleaseScriptWorkflow], activities=ALL):
        yield env.client


def labels(events: list[HistoryEvent]) -> list[str]:
    """List the labels of the steps a run asked for, in order.

    Args:
        events: The run's history events.

    Returns:
        Each step's label.
    """
    return [
        DataConverter.default.payload_converter.from_payload(event.user_metadata.summary, str)
        for event in events
        if event.HasField("activity_task_scheduled_event_attributes")
    ]


async def test_the_workflow_takes_the_script_s_steps_in_the_script_s_order(worker: Client, log: Path) -> None:
    version = uuid.uuid4().hex[:6]
    handle = await start(worker, version)
    assert handle.id == workflow_id(version) == f"script-release-{version}"
    assert await handle.result() == {"version": version, "regions": list(release.REGIONS), "checks": 214}
    done = [
        f"build {version}",
        f"check shop-{version}.tar",
        *(f"deploy shop-{version}.tar to {region}" for region in release.REGIONS),
        f"announce {version} in 3 regions",
    ]
    assert labels(list((await handle.fetch_history()).events)) == done, "one activity for each call the script makes"
    assert log.read_text().splitlines() == done, "the script's own functions did the work, each once"


async def test_too_few_checks_stop_the_release_as_the_script_does(
    worker: Client, log: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(release, "check", lambda package: FEWEST_CHECKS - 1)
    version = uuid.uuid4().hex[:6]
    with pytest.raises(WorkflowFailureError) as failed:
        await (await start(worker, version)).result()
    assert failed.value.cause.message == f"only {FEWEST_CHECKS - 1} checks passed: {version} is not released"
    assert "deploy" not in log.read_text(), "nothing was rolled out"


async def test_the_script_alone_still_runs_as_it_did(log: Path) -> None:
    assert release.release("9.9") == {"version": "9.9", "regions": list(release.REGIONS), "checks": 214}
    assert len(log.read_text().splitlines()) == 6


def test_each_activity_is_one_call_to_the_script_s_own_function() -> None:
    assert [step.__name__ for step in ALL] == ["build", "check", "deploy", "announce"]
    for step in ALL:
        assert f"release.{step.__name__}" in (step.__doc__ or ""), step.__name__
    assert activities.release is release, "the script as it is, imported"
