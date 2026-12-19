"""The faults below the programs and the busy queues: the rules that decide, and the commands that are given.

The faults themselves are run by "Run every test" on the business page, against the real containers.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient
from temporalio import activity
from temporalio.common import Priority
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

from blocks import containers
from blocks.scaler import Scaler
from busy import limits, workflow
from busy.shared import QUEUES, Job, Quote
from busy.worker import PARTS
from demo.scenarios.base import Run
from services import partner

CLUSTER = Path(__file__).parent.parent / "cluster"


# ------------------------------------------------------------------------------------------------ the scaler


def test_the_scaler_adds_workers_at_once_and_takes_them_away_later() -> None:
    scaler = Scaler(least=1, most=6, each=15, quiet_seconds=8)
    assert scaler.wanted(0, now=0, running=1) == 1
    assert scaler.wanted(16, now=1, running=1) == 2
    assert scaler.wanted(500, now=2, running=2) == 6
    assert scaler.wanted(0, now=5, running=6) == 6, "a short pause is no reason"
    assert scaler.wanted(80, now=9, running=6) == 6, "it was busy again"
    assert scaler.wanted(0, now=16, running=6) == 6
    assert scaler.wanted(20, now=18, running=6) == 2


# ------------------------------------------------------------------------------------------------ the faults


@pytest.fixture
def commands(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, ...]]:
    """What docker is asked to do, instead of doing it. One rule stands in the way already."""
    given: list[tuple[str, ...]] = []
    rules = [1]

    async def docker(*words: str) -> str:
        """Write the command down, and behave like iptables."""
        given.append(words)
        if words[0] == "inspect":
            return "10.0.0.5"
        if "-D" in words:
            if not rules:
                raise RuntimeError("no such rule")
            rules.pop()
        if "-I" in words:
            rules.append(1)
        return ""

    monkeypatch.setattr(containers, "docker", docker)
    return given


async def test_the_network_is_cut_once_and_connected_again(commands: list[tuple[str, ...]]) -> None:
    await containers.cut()
    (made,) = [words for words in commands if "-I" in words]
    assert made[:4] == ("exec", "temporal-k3s", "iptables", "-I")
    assert made[4:] == ("FORWARD", "-d", "10.0.0.5", "-p", "tcp", "--dport", "7233", "-j", "DROP")
    commands.clear()
    await containers.heal()
    await containers.heal()
    removed = [words for words in commands if "-D" in words]
    assert len(removed) == 3 and all(words[4:] == made[4:] for words in removed)


async def test_the_database_is_ready_before_the_power_counts_as_back(commands: list[tuple[str, ...]]) -> None:
    await containers.power_off(containers.DATABASE, containers.HISTORY)
    assert commands.pop() == ("kill", "--signal", "KILL", "temporal-postgresql", "temporal-history")
    await containers.power_on(containers.DATABASE, containers.HISTORY)
    assert commands[0][0] == "start" and commands[1][:3] == ("exec", "temporal-postgresql", "pg_isready")


def test_only_the_demonstration_s_own_containers_are_touched() -> None:
    compose = yaml.safe_load((CLUSTER / "docker-compose.yml").read_text())
    named = {service["container_name"] for service in compose["services"].values()}
    assert {containers.DATABASE, containers.HISTORY, containers.MATCHING, containers.FRONTEND} <= named
    assert containers.NODE == "temporal-k3s"


async def test_a_command_that_fails_says_so() -> None:
    with pytest.raises(RuntimeError, match="docker nonsense failed"):
        await containers.docker("nonsense")


# ------------------------------------------------------------------------------------------------ the busy queues


async def test_a_job_keeps_its_customer_s_turn(env: WorkflowEnvironment) -> None:
    async with Worker(env.client, task_queue="jobs-test", workflows=PARTS["jobs"][0], activities=PARTS["jobs"][1]):
        handle = await env.client.start_workflow(
            workflow.JobWorkflow.run,
            Job("small", 7),
            id=uuid.uuid4().hex,
            task_queue="jobs-test",
            priority=Priority(fairness_key="small"),
        )
        assert await handle.result() == "small 7"
        history = await handle.fetch_history()
    assert history.events[0].workflow_execution_started_event_attributes.priority.fairness_key == "small"
    await Replayer(workflows=[workflow.JobWorkflow]).replay_workflow(history)


def test_the_queue_that_takes_turns_is_the_one_that_is_shown() -> None:
    (file,) = (CLUSTER / "dynamicconfig").glob("*.yaml")
    entries = yaml.safe_load(file.read_text())["matching.enableFairness"]
    queues = [QUEUES["jobs"], QUEUES["jobs"] + "-java"]  # the same queue for each language's workers
    assert entries == [{"value": True, "constraints": {"taskQueueName": queue}} for queue in queues]


def test_the_partner_answers_five_in_a_second() -> None:
    shop = TestClient(partner.build())
    answers = [shop.post("/quotes", json={"reference": str(number)}) for number in range(8)]
    assert [answer.status_code for answer in answers] == [200] * 5 + [429] * 3
    assert answers[-1].headers["Retry-After"] == "1"
    assert shop.get("/seen").json() == {"answered": 5, "refused": 3}


async def test_a_refused_price_is_asked_for_when_the_partner_says(env: WorkflowEnvironment) -> None:
    tries = []

    @activity.defn
    async def ask_partner(quote: Quote) -> float:
        """Refuse twice, then name a price."""
        tries.append(quote.number)
        if len(tries) < 3:
            raise ApplicationError("too many")
        return 10.0

    async with Worker(env.client, task_queue="quotes", workflows=[workflow.QuoteWorkflow], activities=[ask_partner]):
        price = await env.client.execute_workflow(
            workflow.QuoteWorkflow.run, Quote("b", 1), id=uuid.uuid4().hex, task_queue="quotes"
        )
    assert (price, tries) == (10.0, [1, 1, 1])


async def test_a_limit_is_set_for_the_activities_and_taken_away() -> None:
    asked: list[Any] = []

    async def update(request: Any) -> None:
        """Write the request down."""
        asked.append(request)

    service = SimpleNamespace(update_task_queue_config=update)
    client: Any = SimpleNamespace(namespace="default", identity="me", workflow_service=service)
    await limits.limit(client, "busy-quotes", 4, "the partner")
    await limits.limit(client, "busy-quotes", None, "no more")
    assert asked[0].update_queue_rate_limit.rate_limit.requests_per_second == 4
    assert asked[0].task_queue == "busy-quotes" and asked[0].task_queue_type == 2
    assert asked[1].HasField("update_queue_rate_limit")
    assert not asked[1].update_queue_rate_limit.HasField("rate_limit")


# ------------------------------------------------------------------------------------------------ the chart


def test_a_run_draws_each_number_on_a_panel_of_its_own() -> None:
    run = Run("r1", "rush", "", "")
    run.draw(steps_waiting=3, worker_pods=1)
    run.draw(steps_waiting=5)
    assert run.chart is not None
    assert [(panel["title"], [value for _, value in panel["points"]]) for panel in run.chart["panels"]] == [
        ("Steps waiting", [3, 5]),
        ("Worker pods", [1]),
    ]
