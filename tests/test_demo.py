"""The dashboard's pieces that need no cluster: run buttons, worker discovery, history summaries.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from temporalio.api.enums.v1 import EventType
from temporalio.api.history.v1 import HistoryEvent

from demo.scenarios import CATALOG, Run
from demo.timeline import Event, summarise, timeline
from demo.workers import _worker_kind


async def test_a_run_accepts_only_the_buttons_it_offers() -> None:
    run = Run(id="r1", scenario="approval", question="q", answer="a")
    run.offer(("approve", "Approve"), ("reject", "Reject"))
    with pytest.raises(ValueError):
        run.press("ship")
    run.press("approve")
    assert run.actions == []
    assert await run.wait_for_action(timeout=1) == "approve"


async def test_waiting_for_a_button_times_out() -> None:
    assert await Run(id="r2", scenario="x", question="q", answer="a").wait_for_action(timeout=0.05) is None


@pytest.mark.parametrize(
    ("argv", "kind"),
    [
        (["/x/.venv/bin/python", "-u", "-m", "tour.worker", "--name", "w2"], "orders"),
        (["python3", "-m", "pipeline.worker"], "pipeline"),
        (["python", "-m", "releases.worker", "--build", "v2", "--name", "v2-1"], "invoices-v2"),
        (["python", "-m", "releases.worker", "--build", "v1"], "invoices-v1"),
        (["python", "-m", "tour.start"], None),
        (["python", "-m", "business.worker", "--role", "finance", "--name", "f1"], "finance"),
        (["python", "-m", "business.worker", "--role", "general"], None),
        (["python", "-m", "script.attach", "script.release:release", "--name", "s1-1"], "script"),
        (["python", "-m", "training.worker", "--name", "tr1"], "training"),
        (["/x/.venv-gpu/bin/python", "-u", "-m", "training.worker", "--gpu", "--name", "g1"], "training-gpu"),
        (["bash", "-c", "python -m tour.worker"], None),
        (["/usr/bin/java", "-Xmx384m", "-cp", "/x/lib/*", "tour.Worker", "--name", "w2", "--grace", "10"], "orders"),
        (["java", "-cp", "/x/lib/*", "releases.Worker", "--build", "v1", "--name", "v1-1"], "invoices-v1"),
        (["java", "-cp", "/x/lib/*", "business.Worker", "--role", "finance"], "finance"),
        (["java", "-cp", "/x/lib/*", "busy.Worker", "--part", "quotes"], "busy-quotes"),
        (["java", "-cp", "/x/lib/*", "training.Worker", "--name", "tr2"], "training"),
        (["java", "-cp", "/x/lib/*", "tour.Start", "--amount", "5000"], None),
        (["java", "-cp", "/x/lib/*", "tour.Worker", "--queue", "tour.worker-test-12ab34cd"], None),
        (["bash", "-c", "java -cp x tour.Worker"], None),
    ],
)
def test_worker_processes_are_recognised_by_command_line(argv: list[str], kind: str | None) -> None:
    assert _worker_kind(argv) == kind


def test_history_events_are_summarised_with_their_step_names() -> None:
    names: dict[int, str] = {}
    scheduled = HistoryEvent(event_id=5, event_type=EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
    scheduled.activity_task_scheduled_event_attributes.activity_type.name = "charge_card"
    started = HistoryEvent(event_id=6, event_type=EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED)
    started.activity_task_started_event_attributes.scheduled_event_id = 5
    started.activity_task_started_event_attributes.attempt = 2
    started.activity_task_started_event_attributes.identity = "w2@host"
    assert summarise(scheduled, names).detail == "charge_card"
    view = summarise(started, names)
    assert (view.type, view.detail, view.attempt, view.worker) == ("ActivityTaskStarted", "charge_card", 2, "w2@host")


async def test_the_timeline_marks_loops_branches_and_an_open_decision(env, purchase_worker) -> None:  # type: ignore[no-untyped-def]
    import uuid

    from purchase.shared import LineItem, PurchaseRequest
    from purchase.workflows import PurchaseWorkflow

    request = PurchaseRequest(
        f"purchase-tl-{uuid.uuid4().hex[:6]}", "pat@example.com", [LineItem("A", 1, 600.0)] * 2, 0.01
    )
    handle = await env.client.start_workflow(
        PurchaseWorkflow.run, request, id=request.request_id, task_queue=purchase_worker
    )
    for _ in range(200):
        if awaiting := await handle.query(PurchaseWorkflow.awaiting):
            break
        await asyncio.sleep(0.05)
    raw = [event async for event in handle.fetch_history_events()]
    names: dict[int, str] = {}
    nodes = timeline([summarise(event, names) for event in raw], raw, {}, awaiting)
    kinds = [node.kind for node in nodes]
    assert kinds[:3] == ["start", "loop", "loop"]
    decision = next(node for node in nodes if node.kind == "decision")
    assert decision.state == "waiting" and decision.options == ["approve", "reject"]
    await handle.execute_update(PurchaseWorkflow.decide, "reject")
    await handle.result()


def test_a_run_shows_the_language_it_was_started_in_and_who_carried_out_what() -> None:
    run = Run("r1", "happy", "?", "!")
    assert (run.as_dict()["language"], run.as_dict()["parts"]) == ("python", {})
    run.language, run.parts["tour"] = "java", "java"
    assert (run.as_dict()["language"], run.as_dict()["parts"]) == ("java", {"tour": "java"})


def test_every_demonstration_has_its_own_key_and_something_to_press() -> None:
    assert len({scenario.key for scenario in CATALOG}) == len(CATALOG)
    assert all(scenario.buttons and scenario.question.endswith("?") and scenario.group for scenario in CATALOG)


def _child_events(count: int, done: int) -> list[Event]:
    """Make the events of a parent with some finished and some open children."""
    start = [
        Event(
            number,
            "2026-01-01T00:00:00+00:00",
            "StartChildWorkflowExecutionInitiated",
            "StatementWorkflow",
            link=f"s-{number}",
        )
        for number in range(1, count + 1)
    ]
    end = [
        Event(1000 + number, "2026-01-01T00:00:09+00:00", "ChildWorkflowExecutionCompleted", ref=number)
        for number in range(1, done + 1)
    ]
    return start + end


def test_a_few_child_processes_are_drawn_one_by_one_with_links() -> None:
    nodes = timeline(_child_events(2, 1), [], {}, None)
    assert [(node.kind, node.state, node.link) for node in nodes] == [
        ("child", "done", "s-1"),
        ("child", "waiting", "s-2"),
    ]


def test_a_crowd_of_child_processes_is_counted_in_one_line() -> None:
    (node,) = timeline(_child_events(500, 480), [], {}, None)
    assert node.label == "500 child processes (StatementWorkflow)"
    assert node.detail == "480 done, 20 waiting" and node.state == "running"


# ------------------------------------------------------------------------------------------------ the business page


async def test_each_page_lists_its_own_questions(monkeypatch) -> None:  # type: ignore[no-untyped-def]
    from types import SimpleNamespace

    from demo.app import app, scenarios

    catalogue = SimpleNamespace(catalog={scenario.key: scenario for scenario in CATALOG})
    monkeypatch.setattr(app.state, "scenarios", catalogue, raising=False)
    pages = [await scenarios(page) for page in ("", "business", "integrations", "distributed", "training")]
    first, business, integrations, distributed, training = pages
    assert "sale" not in {scenario["key"] for scenario in first}
    assert [scenario["key"] for scenario in business][:3] == ["sale", "onboarding", "subscription"]
    assert integrations[0]["key"] == "ticket"
    assert {"split", "power", "rush"} <= {scenario["key"] for scenario in distributed}
    keys = ["train-found", "train-corrected", "train-named", "train-crash"]
    assert [scenario["key"] for scenario in training] == keys
    assert sum(map(len, pages)) == len(CATALOG)


def test_a_pod_is_summarised() -> None:
    from blocks.kubernetes import _pod

    metadata = {"name": "inventory-1", "labels": {"app": "inventory", "kind": "service"}}
    running = {"ready": True, "restartCount": 2, "state": {"running": {"startedAt": "2026-01-01T00:00:00Z"}}}
    pod = _pod({"metadata": metadata, "status": {"containerStatuses": [running]}})
    assert (pod.app, pod.kind, pod.ready, pod.state, pod.restarts) == ("inventory", "service", True, "ready", 2)
    crashed = {"ready": False, "restartCount": 3, "state": {"waiting": {"reason": "CrashLoopBackOff"}}}
    assert _pod({"metadata": metadata, "status": {"containerStatuses": [crashed]}}).state == "CrashLoopBackOff"
    assert _pod({"metadata": metadata, "status": {}}).state == "starting"


async def test_without_kubernetes_the_page_says_how_to_start_it(tmp_path, monkeypatch) -> None:  # type: ignore[no-untyped-def]
    from blocks import kubernetes

    monkeypatch.setattr(kubernetes, "STATE", tmp_path)
    with pytest.raises(kubernetes.NotRunningError, match="bin/k3s up"):
        await kubernetes.Kubernetes().pods()


async def test_a_run_fails_when_the_systems_do_not_agree() -> None:
    from types import SimpleNamespace

    from demo.scenarios.business import CANCELLED, COMPLETED, compare

    held = {
        "inventory": [{"what": "2 x laptop", "state": "reserved"}],
        "payments": [{"what": "$10.00", "state": "charged"}],
        "shipping": [{"what": "TRK-1", "state": "delivered"}],
        "ledger": [{"what": "invoice 1", "state": "$10.00"}],
        "notices": [{"what": "Delivered", "state": "sent"}],
    }

    async def facts(process: str) -> dict[str, list[dict[str, str]]]:
        """Answer as the systems would."""
        return held

    stage = SimpleNamespace(company=SimpleNamespace(facts=facts))
    run = Run(id="r3", scenario="sale", question="q", answer="a")
    await compare(stage, run, "sale-1", COMPLETED)  # type: ignore[arg-type]
    with pytest.raises(AssertionError, match="Warehouse, Payment provider, Carrier, Finance system"):
        await compare(stage, run, "sale-1", CANCELLED)  # type: ignore[arg-type]
    assert run.table and [row[2] for row in run.table["rows"]] == ["NO", "NO", "NO", "NO", "yes"]


@pytest.mark.parametrize(
    ("label", "kind"),
    [
        ("Loop: month 2, charge $50.00", "loop"),
        ("Branch: over the limit?", "branch"),
        ("Agentic turn 3", "turn"),
        ("Post 2, continued", "post"),
        ("Post the invoice, $2,400.00", "step"),
    ],
)
def test_a_summary_says_what_kind_of_step_it_is(label: str, kind: str) -> None:
    from demo.timeline import _kind

    assert _kind(label) == kind


# ------------------------------------------------------------------------------------------------ the page's guard


def test_another_site_cannot_press_the_page_s_buttons_or_rebind_its_name(monkeypatch) -> None:  # type: ignore[no-untyped-def]
    from types import SimpleNamespace

    from fastapi.testclient import TestClient

    from demo.app import app

    monkeypatch.setattr(app.state, "scenarios", SimpleNamespace(catalog={}), raising=False)
    page = TestClient(app, base_url="http://127.0.0.1:8400")  # without its start-up, so without a cluster
    elsewhere = {"origin": "https://elsewhere.example"}
    refused = page.post("/api/scenarios/crash", headers=elsewhere)
    assert (refused.status_code, refused.json()["detail"]) == (
        403,
        "a change from https://elsewhere.example is not accepted: only this page may make one",
    )
    assert page.post("/api/scenarios/crash", headers={"origin": "http://127.0.0.1:8400"}).status_code == 404
    assert page.post("/api/scenarios/crash").status_code == 404, "a program, such as the CLI, sends no Origin"
    web_ui = {"origin": "http://localhost:8233"}
    assert page.post("/api/scenarios/crash", headers=web_ui).status_code == 403
    assert page.post("/codec/decode", headers=web_ui, json={"payloads": 3}).status_code == 400, "the codec is its"
    assert page.get("/", headers={"host": "rebound.example:8400"}).status_code == 403
    assert page.get("/python/", headers={"host": "localhost:8400"}).status_code == 200
    assert page.get("/", headers={"host": "127.0.0.1:9999"}).status_code == 403


def test_the_page_s_kubernetes_account_changes_only_the_deployments_it_names() -> None:
    import yaml

    from demo.company import IN_CLUSTER

    documents = yaml.safe_load_all((Path(__file__).parent.parent / "k3s" / "cluster.yaml").read_text())
    (role,) = [document for document in documents if document and document["kind"] == "Role"]
    changes = [rule for rule in role["rules"] if {"patch", "update", "create"} & set(rule["verbs"])]
    by_resource = {resource: set(rule.get("resourceNames", [])) for rule in changes for resource in rule["resources"]}
    assert all(names for resource, names in by_resource.items() if resource.startswith("deployments")), by_resource
    workers = {"general-worker", "payments-worker"}
    java = {f"{worker}-java" for worker in workers}  # the same workers in Java (k3s/workers-java.yaml)
    assert by_resource["deployments"] == {"general-worker", "general-worker-java"}
    assert by_resource["deployments/scale"] == {*workers, *java, "tickets", *IN_CLUSTER}
    assert not [rule for rule in role["rules"] if "secrets" in rule["resources"]]
