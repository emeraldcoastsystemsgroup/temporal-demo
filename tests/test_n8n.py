"""A trial request that n8n hands to Temporal: the workflow, its steps against the real services, and n8n's part.

n8n's part is two of its own nodes (``python/n8n/trial-request.json``): a webhook, and an HTTP Request that starts
``TrialRequestWorkflow`` through Temporal's HTTP API. Nothing is added to n8n. The workflow's steps run against the same
services as in the cluster (``tests/company.py``), which keep their own databases and answer over HTTP.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from typing import Any

import pytest
from temporalio.client import Client, WorkflowHandle
from temporalio.common import WorkflowIDConflictPolicy
from temporalio.converter import DataConverter
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from n8n.activities import ALL
from n8n.shared import TASK_QUEUE, WORKFLOW, TrialRequest
from n8n.workflow import TrialRequestWorkflow

from .company import KEY, Company

FOLDER = Path(__file__).resolve().parents[1] / "python" / "n8n"
"""Where the n8n workflows are, as they are imported into n8n (``k3s/n8n.yaml``)."""


@pytest.fixture(scope="module")
def company_systems(env: WorkflowEnvironment, tmp_path_factory: pytest.TempPathFactory) -> Iterator[Company]:
    """Run every system for the length of this file's tests."""
    company = Company(tmp_path_factory.mktemp("company"))
    company.start(env.client)
    yield company
    company.stop()


@pytest.fixture
def company(company_systems: Company, monkeypatch: pytest.MonkeyPatch) -> Iterator[Company]:
    """Every system, well, and known to the steps."""
    for name, url in company_systems.urls.items():
        monkeypatch.setenv(f"{name.upper()}_URL", url)
    monkeypatch.setenv("PAYMENTS_KEY", KEY)
    yield company_systems
    company_systems.well()


@pytest.fixture
async def worker(env: WorkflowEnvironment, company: Company) -> AsyncIterator[Client]:
    """A worker of the trial requests, as ``python -m n8n.worker`` runs one; yields the client to start them with."""
    async with Worker(env.client, task_queue=TASK_QUEUE, workflows=[TrialRequestWorkflow], activities=ALL):
        yield env.client


async def start(client: Client, trial: TrialRequest) -> WorkflowHandle[Any, dict[str, str]]:
    """Start a trial request as n8n's HTTP Request node does: under its reference, joining a run that is there.

    Args:
        client: The connection to Temporal.
        trial: The request.

    Returns:
        The workflow.
    """
    return await client.start_workflow(
        TrialRequestWorkflow.run,
        trial,
        id=trial.reference,
        task_queue=TASK_QUEUE,
        id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
    )


async def labels(handle: WorkflowHandle[Any, Any]) -> list[str]:
    """List the steps and timers a run asked for, by their labels, in order.

    Args:
        handle: The run.

    Returns:
        Each label.
    """
    said = []
    for event in (await handle.fetch_history()).events:
        if event.HasField("activity_task_scheduled_event_attributes") or event.HasField(
            "timer_started_event_attributes"
        ):
            said.append(DataConverter.default.payload_converter.from_payload(event.user_metadata.summary, str))
    return said


def trial(value: float) -> TrialRequest:
    """Make a request with a reference of its own.

    Args:
        value: The device's value in dollars.

    Returns:
        The request.
    """
    return TrialRequest(f"trial-{uuid.uuid4().hex[:8]}", "Pat Lee", "laptop", value)


async def test_a_trial_takes_the_steps_the_n8n_nodes_took(worker: Client, company: Company) -> None:
    asked = trial(1200)
    handle = await start(worker, asked)
    assert await handle.result() == {"state": "completed", "last": "Tell the customer"}
    assert await labels(handle) == [
        "Open the customer record",
        "Reserve the device",
        "Wait 3 seconds",
        "Tell the account manager",
        "Tell the customer",
    ]
    assert [state for _, state in company.holds("customers", asked.reference)] == ["pending"]
    assert [state for _, state in company.holds("inventory", asked.reference)] == ["reserved"]
    assert len(company.holds("notices", asked.reference)) == 2


async def test_a_trial_worth_less_is_not_told_to_the_account_manager(worker: Client, company: Company) -> None:
    asked = trial(800)
    handle = await start(worker, asked)
    await handle.result()
    assert "Tell the account manager" not in await labels(handle)
    assert len(company.holds("notices", asked.reference)) == 1


async def test_a_request_that_arrives_twice_runs_once(worker: Client, company: Company) -> None:
    asked = trial(1200)
    first, again = await start(worker, asked), await start(worker, asked)
    assert first.result_run_id == again.result_run_id, "n8n's second start joins the first run"
    await again.result()
    assert len(company.holds("notices", asked.reference)) == 2


async def test_a_service_that_is_away_is_asked_again_until_it_answers(worker: Client, company: Company) -> None:
    company.fault("notices", "down", times=2)
    asked = trial(1200)
    handle = await start(worker, asked)
    assert (await handle.result())["state"] == "completed"
    tries = [
        event.activity_task_started_event_attributes.attempt
        for event in (await handle.fetch_history()).events
        if event.HasField("activity_task_started_event_attributes")
    ]
    assert max(tries) == 3, "the step that met the service away was tried until it answered"
    assert len(company.holds("notices", asked.reference)) == 2


def test_n8n_starts_the_workflow_with_its_own_nodes() -> None:
    flow = json.loads((FOLDER / "trial-request.json").read_text())
    assert [node["type"] for node in flow["nodes"]] == ["n8n-nodes-base.webhook", "n8n-nodes-base.httpRequest"]
    request = flow["nodes"][1]["parameters"]
    assert request["method"] == "POST" and "http://temporal:7243/api/v1/namespaces/default/workflows/" in request["url"]
    for words in (f"name: '{WORKFLOW}'", f"|| '{TASK_QUEUE}'", "WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING"):
        assert words in request["jsonBody"], words
    assert flow["nodes"][0]["parameters"]["responseMode"] == "lastNode", "the caller hears whether Temporal took it"


def test_without_temporal_the_same_steps_are_n8n_s_own_nodes() -> None:
    alone = json.loads((FOLDER / "trial-request-alone.json").read_text())
    assert alone["nodes"][0]["parameters"]["path"] == "trial-request-alone"
    assert [node["name"] for node in alone["nodes"][1:]] == [
        "Open the customer record",
        "Reserve the device",
        "Wait 3 seconds",
        "Worth more than $1,000?",
        "Tell the account manager",
        "Tell the customer",
    ]


def test_n8n_runs_as_it_comes_with_nothing_loaded_into_it() -> None:
    deployment = (FOLDER.parents[1] / "k3s" / "n8n.yaml").read_text()
    assert "NODE_OPTIONS" not in deployment and "attach" not in deployment
    assert not (FOLDER / "attach.cjs").exists()
