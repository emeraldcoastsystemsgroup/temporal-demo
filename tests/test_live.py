"""The Live code page: its three programs, the checks on a model's advice, the shop, the source reader and the chart.

The model and Kubernetes are not needed: the steps that use them are replaced by functions with the same names.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import ast
import asyncio
import json
import shutil
import uuid
from collections.abc import AsyncIterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient
from temporalio import activity
from temporalio.client import Client, WorkflowFailureError, WorkflowHandle
from temporalio.exceptions import ApplicationError, CancelledError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

from agent import shared as agent_shared
from blocks.where import QUERY, CodeLine
from demo import source
from demo.live_chart import NO_MATCH, Row, Segment, exchanges, figures, stuck_times
from live import advice, shop, steps
from live.incident import IncidentWorkflow
from live.order import LiveOrderWorkflow
from live.release import ReleaseWorkflow
from live.shared import PROGRAMS, Advice, Evidence, Release, Review
from services import checkout
from tools import record_histories as histories
from tour import activities as order_steps
from tour.shared import Order

NOW = 1_000_000.0
BROKEN = "9 times: ERROR checkout failed: KeyError: 'TAX_RATE'"

# ------------------------------------------------------------------------------------------------ the checkout


def test_the_tax_release_needs_a_setting_that_only_the_tests_have():
    basket = {"prices": [10.0, 5.0]}
    good = TestClient(checkout.build({"RELEASE": "1.4.9"}))
    assert good.post("/checkout", json=basket).json()["total"] == 15.0
    tested = TestClient(checkout.build({"RELEASE": "1.5.0", **steps.TEST_SETTINGS, "TAX_RATE": "0.10"}))
    assert tested.post("/checkout", json=basket).json()["total"] == 16.5
    shipped = TestClient(checkout.build({"RELEASE": "1.5.0"}))
    assert shipped.get("/healthz").status_code == 200, "Kubernetes sees nothing wrong"
    assert shipped.post("/checkout", json=basket).status_code == 500


def test_a_jammed_checkout_fails_and_says_why_in_its_log_only(capsys: pytest.CaptureFixture[str]):
    service = TestClient(checkout.build({"RELEASE": "1.4.0"}))
    service.post("/jam")
    assert service.post("/checkout", json={}).json() == {"error": "internal error"}
    assert "connection pool exhausted, 10 of 10 in use" in capsys.readouterr().out


# ------------------------------------------------------------------------------------------------ the advice


def evidence(age: float = 20, tried: tuple[str, ...] = (), earlier: bool = True) -> Evidence:
    """Make the evidence of an incident.

    Args:
        age: How many seconds ago the running version was released.
        tried: The fixes that did not help.
        earlier: Whether there is a release before it.
    """
    releases = [Release("1.5.0", NOW - age, "a person, by hand"), Release("1.4.1", NOW - 90_000, "the pipeline")]
    return Evidence([BROKEN], releases if earlier else releases[:1], list(tried))


GOOD = Advice("1.5.0 reads a setting that is not there.", "KeyError: 'TAX_RATE'", "roll back")


def failed(said: Advice, known: Evidence) -> list[str]:
    """List the checks that a piece of advice does not pass.

    Args:
        said: The advice.
        known: The evidence.
    """
    return [one.text for one in advice.check(said, known, NOW) if not one.ok]


def test_advice_that_holds_comes_first():
    assert failed(GOOD, evidence()) == []
    question, choices = advice.weigh(GOOD, evidence(), NOW)
    assert question == "The model says: roll back. Do it?"
    assert choices == ["roll back", "restart", "hand over"]


@pytest.mark.parametrize(
    ("said", "known", "reason"),
    [
        (Advice("A guess.", "OutOfMemoryError", "roll back"), evidence(), "the line it quotes is real"),
        (Advice("Nothing quoted.", " ", "restart"), evidence(), "the line it quotes is real"),
        (GOOD, evidence(tried=("roll back",)), "not tried before"),
        (GOOD, evidence(earlier=False), "there is a release to go back to"),
        (GOOD, evidence(age=10_800), "1.5.0 came just before this (3 h ago)"),
    ],
    ids=["invented line", "no line", "tried already", "nothing before it", "an old release"],
)
def test_advice_that_does_not_hold_is_never_the_first_choice(said: Advice, known: Evidence, reason: str):
    assert reason in failed(said, known)
    question, choices = advice.weigh(said, known, NOW)
    assert question.startswith("The model's advice does not hold")
    assert choices[0] != said.fix


def test_without_advice_a_person_still_gets_every_choice():
    question, choices = advice.weigh(None, evidence(), NOW)
    assert question.startswith("No advice from the model")
    assert choices == advice.FIXES


async def test_a_model_that_is_switched_off_is_not_asked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    switch = tmp_path / "model-down"
    switch.touch()
    monkeypatch.setattr(agent_shared, "MODEL_DOWN", switch)
    with pytest.raises(ConnectionError, match="switched off"):
        await advice.ask("", "", advice.ADVICE_SHAPE)


# ------------------------------------------------------------------------------------------------ the shop


class PretendCluster:
    """A cluster with one deployment, which takes every change at once."""

    def __init__(self) -> None:
        """Start with version 1.4.0, and no note about it."""
        self.changes = 0
        self.found: dict[str, Any] = {
            "metadata": {"creationTimestamp": "2026-01-01T00:00:00Z"},
            "spec": {"template": {"spec": {"containers": [{"env": [{"name": "RELEASE", "value": "1.4.0"}]}]}}},
        }

    async def deployment(self, app: str) -> dict[str, Any]:
        """Answer as Kubernetes does.

        Args:
            app: The program.
        """
        return self.found

    async def change(self, app: str, change: dict[str, Any]) -> None:
        """Take a change, and count it.

        Args:
            app: The program.
            change: The fields to change.
        """
        self.changes += 1
        self.found["metadata"]["annotations"] = change["metadata"]["annotations"]
        self.found["spec"]["template"]["spec"]["containers"][0]["env"] = [
            *change["spec"]["template"]["spec"]["containers"][0]["env"]
        ]

    async def rolled_out(self, app: str) -> bool:
        """Say that the change has taken hold.

        Args:
            app: The program.
        """
        return True


async def test_a_release_and_its_return_do_no_harm_when_they_are_asked_for_twice():
    one = shop.Shop()
    one.cluster = cluster = PretendCluster()  # type: ignore[assignment]
    assert [release.version for release in await one.releases()] == ["1.4.0"]
    for _ in range(2):  # the second is a step that was tried again
        await one.release("1.5.0", "the pipeline")
    assert [release.version for release in await one.releases()] == ["1.5.0", "1.4.0"]
    for _ in range(2):
        assert await one.roll_back("1.5.0") == "1.4.0"
    assert [release.version for release in await one.releases()] == ["1.4.0"]
    assert cluster.changes == 2
    with pytest.raises(LookupError, match="no release before"):
        await one.roll_back("1.4.0")


async def test_a_note_that_does_not_fit_what_runs_is_not_believed():
    one = shop.Shop()
    one.cluster = cluster = PretendCluster()  # type: ignore[assignment]
    cluster.found["metadata"]["annotations"] = {shop.RECORD: json.dumps([{"version": "9.9.9", "at": 1, "by": "x"}])}
    assert [release.version for release in await one.releases()] == ["1.4.0"]


def test_a_log_is_condensed_and_the_next_version_is_numbered():
    lines = ["INFO checkout 1.5.0 started", "ERROR no", "ERROR no", "Traceback: noise"]
    assert shop.condense(lines) == ["2 times: ERROR no", "INFO checkout 1.5.0 started"]
    versions = [Release(version, 0, "") for version in ("1.5.0", "1.4.2", "1.4.10")]
    assert shop.next_fix(versions) == "1.4.11"


# ------------------------------------------------------------------------------------------------ the programs


class Stage:
    """The outside world of a release and an incident: what breaks, what the model says, and what was done."""

    now = 0.0
    """The test server's time when the run began."""
    known: Evidence
    """What the model was shown last."""

    def __init__(self, works: list[bool], said: Advice | None = GOOD, tests_pass: bool = True) -> None:
        """Set the scene.

        Args:
            works: Whether the checkout works, each time somebody checks.
            said: What the model recommends. None means that it is switched off.
            tests_pass: Whether the new version passes its tests.
        """
        self.works, self.said, self.done, self.tests_pass = works, said, list[str](), tests_pass

    def steps(self) -> list[Any]:
        """Make the steps. They have the names of the real ones, so the workflows do not notice."""

        @activity.defn
        async def run_tests(version: str) -> str:
            """Pass, or fail the way the real step fails."""
            if not self.tests_pass:
                raise ApplicationError("a test failed: 500", type="TestFailed", non_retryable=True)
            return "2 tests passed"

        @activity.defn
        async def review_release(version: str) -> Review:
            """Find nothing wrong, unless the model is off."""
            if self.said is None:
                raise ApplicationError("the model is switched off")
            return Review("low", "No setting is missing.")

        @activity.defn
        async def deploy(version: str) -> str:
            """Write down what was deployed."""
            self.done.append(f"deploy {version}")
            return version

        @activity.defn
        async def roll_back(version: str) -> str:
            """Write down what was taken back."""
            self.done.append(f"roll back {version}")
            return "1.4.1"

        @activity.defn
        async def read_log() -> list[str]:
            """Show the fault."""
            return [BROKEN]

        @activity.defn
        async def list_releases() -> list[Release]:
            """Show a new release and the one before it."""
            return [Release("1.5.0", self.now - 20, "a person"), Release("1.4.1", self.now - 90_000, "the pipeline")]

        @activity.defn
        async def ask_model(known: Evidence) -> Advice:
            """Give the advice of this test, unless the model is off."""
            self.known = known
            if self.said is None:
                raise ApplicationError("the model is switched off")
            return self.said

        @activity.defn
        async def apply_fix(fix: str, version: str) -> str:
            """Write down what was done."""
            self.done.append(f"{fix} {version}")
            return fix

        @activity.defn
        async def checkout_works() -> bool:
            """Answer with the next result of this test."""
            return self.works.pop(0)

        return [step for step in locals().values() if callable(step)]


@asynccontextmanager
async def running(env: WorkflowEnvironment, program: type, stage: Stage, *args: Any) -> AsyncIterator[Any]:
    """Start one of the programs with pretend steps.

    Args:
        env: The test server.
        program: The workflow.
        stage: The outside world.
        *args: What the workflow is given.
    """
    stage.now = (await env.get_current_time()).timestamp()
    queue = f"live-test-{uuid.uuid4().hex[:8]}"
    async with Worker(
        env.client, task_queue=queue, workflows=[program], activities=stage.steps(), interceptors=[CodeLine()]
    ):
        yield await env.client.start_workflow(program.__name__, args=args, id=queue, task_queue=queue, result_type=str)


async def question(handle: WorkflowHandle[Any, str]) -> dict[str, Any]:
    """Wait until a run asks a person something.

    Args:
        handle: The run.
    """
    for _ in range(200):
        if asked := await handle.query("awaiting"):
            return dict(asked)
        await asyncio.sleep(0.05)
    raise AssertionError("it never asked")


@pytest.mark.parametrize(
    ("works", "result", "done"),
    [
        ([True], "released 1.5.0", ["deploy 1.5.0"]),
        ([False], "rolled back to 1.4.1", ["deploy 1.5.0", "roll back 1.5.0"]),
    ],
    ids=["it works", "it fails"],
)
async def test_a_release_is_kept_only_when_production_works(env, works, result, done):  # type: ignore[no-untyped-def]
    stage = Stage(works)
    async with running(env, ReleaseWorkflow, stage, "1.5.0") as handle:
        assert (await question(handle))["options"] == ["release", "stop"]
        assert stage.done == [], "nothing changes before a person said yes"
        await handle.execute_update("decide", "release")
        assert await handle.result() == result
    assert stage.done == done


async def test_a_failed_test_stops_the_release_before_anything_changes(env: WorkflowEnvironment):
    stage = Stage([], tests_pass=False)
    async with running(env, ReleaseWorkflow, stage, "1.5.0") as handle:
        assert await handle.result() == "stopped, a test failed: 500"
    assert stage.done == []


async def test_the_real_test_step_fails_once_and_for_good_without_the_setting(monkeypatch: pytest.MonkeyPatch):
    from temporalio.testing import ActivityEnvironment

    monkeypatch.setattr(steps, "LEAST_SECONDS", 0)
    monkeypatch.setattr(steps, "TEST_SETTINGS", {"CURRENCY": "USD"})  # the tests forgot TAX_RATE, like production
    with pytest.raises(ApplicationError) as failed:
        await ActivityEnvironment().run(steps.run_tests, "1.5.0")
    assert failed.value.non_retryable and failed.value.type == "TestFailed"
    assert await ActivityEnvironment().run(steps.run_tests, "1.4.9") == "2 tests passed"


async def test_a_release_does_not_need_the_model_and_a_person_can_stop_it(env: WorkflowEnvironment):
    stage = Stage([], said=None)
    async with running(env, ReleaseWorkflow, stage, "1.5.0") as handle:
        await question(handle)
        await handle.execute_update("decide", "stop")
        assert await handle.result() == "stopped, nothing was changed"
    assert stage.done == []


async def test_a_wrong_fix_is_noticed_and_the_model_is_told(env: WorkflowEnvironment):
    stage = Stage([False, True])
    async with running(env, IncidentWorkflow, stage) as handle:
        assert (await question(handle))["options"][0] == "roll back"
        await handle.execute_update("decide", "restart")  # the person does something else, and it does not help
        while stage.known.tried != ["restart"]:
            await asyncio.sleep(0.05)
        await question(handle)
        await handle.execute_update("decide", "roll back")
        assert await handle.result() == "fixed: roll back"
    assert stage.done == ["restart 1.5.0", "roll back 1.5.0"]


async def test_an_incident_nobody_answers_is_handed_over_and_nothing_is_changed(env: WorkflowEnvironment):
    stage = Stage([], said=None)
    async with running(env, IncidentWorkflow, stage) as handle:
        assert await handle.result() == "handed over to a person"  # the test server skips the ten minutes
    assert stage.done == []


async def test_a_waiting_run_says_which_line_it_stands_on(env: WorkflowEnvironment):
    stage = Stage([])
    async with running(env, IncidentWorkflow, stage) as handle:
        await question(handle)
        line = await handle.query(QUERY)
        read = source.read(PROGRAMS["incident"].path)
        assert read.statement(line) == read.steps["ask_person"][0]
        await handle.execute_update("decide", "hand over")
        await handle.result()
        history = await handle.fetch_history()
    seen = exchanges(history.events)
    assert seen["ask_model"].given[0]["log"] == [BROKEN]
    assert seen["ask_model"].answer["fix"] == "roll back"
    assert seen["ask_model"].at > 0


async def test_a_cancelled_live_order_gives_the_money_and_the_stock_back(env: WorkflowEnvironment):
    order = Order(f"order-live-{uuid.uuid4().hex[:8]}", "test@example.com", 5000.0, step_seconds=1.0)
    queue = f"live-test-{uuid.uuid4().hex[:8]}"
    with ThreadPoolExecutor(max_workers=4) as pool:
        async with Worker(
            env.client,
            task_queue=queue,
            workflows=[LiveOrderWorkflow],
            activities=order_steps.ALL,
            activity_executor=pool,
        ):
            handle = await env.client.start_workflow(LiveOrderWorkflow.run, order, id=order.order_id, task_queue=queue)
            await question(handle)
            await handle.cancel()
            with pytest.raises(WorkflowFailureError) as ended:
                await handle.result()
    assert isinstance(ended.value.cause, CancelledError)
    entry = order_steps.ledger_entry(order.order_id)
    assert entry is not None and (entry["charged"], entry["refunded"]) == (5000.0, 5000.0)
    names = [
        event.activity_task_scheduled_event_attributes.activity_type.name
        for event in (await handle.fetch_history()).events
        if event.HasField("activity_task_scheduled_event_attributes")
    ]
    assert names[-2:] == ["release_stock", "refund_card"]


async def test_record_the_live_histories(env: WorkflowEnvironment):
    """Run each program of the page to its end, replay it, and keep it when histories are recorded."""
    kept: dict[str, Any] = {}
    stage = Stage([True])
    async with running(env, ReleaseWorkflow, stage, "1.5.0") as handle:
        await question(handle)
        await handle.execute_update("decide", "release")
        await handle.result()
        kept["release"] = (ReleaseWorkflow, await handle.fetch_history())
    stage = Stage([True])
    async with running(env, IncidentWorkflow, stage) as handle:
        await question(handle)
        await handle.execute_update("decide", "roll back")
        await handle.result()
        kept["incident"] = (IncidentWorkflow, await handle.fetch_history())
    order = Order(f"order-live-{uuid.uuid4().hex[:8]}", "test@example.com", 5000.0, step_seconds=0.01)
    queue = f"live-test-{uuid.uuid4().hex[:8]}"
    with ThreadPoolExecutor(max_workers=4) as pool:
        async with Worker(
            env.client,
            task_queue=queue,
            workflows=[LiveOrderWorkflow],
            activities=order_steps.ALL,
            activity_executor=pool,
        ):
            handle = await env.client.start_workflow(LiveOrderWorkflow.run, order, id=order.order_id, task_queue=queue)
            await question(handle)
            await handle.execute_update("decide", "approve")
            await handle.result()
            kept["order"] = (LiveOrderWorkflow, await handle.fetch_history())
    for name, (program, history) in kept.items():
        await Replayer(workflows=[program], interceptors=[CodeLine()]).replay_workflow(history)
        if histories.recording():
            histories.save(f"live-{name}", history)


# ------------------------------------------------------------------------------------------------ the source


@pytest.mark.parametrize("program", PROGRAMS.values(), ids=list(PROGRAMS))
def test_the_bug_fits_into_every_program_and_comes_out_without_a_trace(program, tmp_path: Path):  # type: ignore[no-untyped-def]
    copy = Path(shutil.copy(program.path, tmp_path / "program.py"))
    before = copy.read_text()
    assert not source.read(copy).has_bug, "a program was left with the bug in it"
    source.add_bug(copy)
    ast.parse(copy.read_text())
    assert source.read(copy).has_bug
    with pytest.raises(ValueError, match="has the bug already"):
        source.add_bug(copy)
    source.remove_bug(copy)
    assert copy.read_text() == before


def test_a_file_with_a_syntax_error_is_still_shown(tmp_path: Path):
    copy = tmp_path / "program.py"
    copy.write_text(
        PROGRAMS["order"].path.read_text().replace("        tracking = ", "        if order >\n        x = ")
    )
    read = source.read(copy)
    assert read.problem and "syntax" in read.problem["text"]
    assert "".join(text for _, text in read.lines[read.problem["line"] - 1]).strip() == "if order >"
    assert read.folds, "long texts stay folded while somebody types"


# ------------------------------------------------------------------------------------------------ the chart


def test_steps_side_by_side_are_counted_once():
    chart = [
        Row("Read the log", "done", [Segment(0, 4, "done")]),
        Row("List the releases", "done", [Segment(1, 3, "done")]),
        Row("Ask the model", "done", [Segment(4, 5, "failed"), Segment(5, 6, "gap"), Segment(6, 8, "done")], tries=2),
        Row("Do it?", "waiting", [Segment(8, None, "person")]),
    ]
    sums = figures(chart, 0, 10)
    assert (sums["total"], sums["work"], sums["person"], sums["rest"], sums["tries"]) == (10, 6, 2, 2, 1)


async def test_a_changed_program_is_found_out_and_the_run_goes_on_once_it_is_put_back(env: WorkflowEnvironment):
    """The oldest rule of durable code: what a run did already may not change."""
    from temporalio.api.enums.v1 import WorkflowTaskFailedCause
    from temporalio.api.history.v1 import HistoryEvent

    failed_task, repaired = HistoryEvent(event_id=5), HistoryEvent(event_id=8)
    failed_task.event_time.FromSeconds(100)
    details = failed_task.workflow_task_failed_event_attributes
    details.cause = WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_NON_DETERMINISTIC_ERROR
    details.failure.message = "[TMPRL1100] Nondeterminism error: Timer machine does not handle this event"
    details.failure.stack_trace = 'File "/somewhere/live/release.py", line 48, in run'
    repaired.event_time.FromSeconds(107)
    repaired.workflow_task_completed_event_attributes.identity = "rel2"
    (stuck,) = stuck_times([failed_task, repaired], "release.py")
    assert (stuck.began, stuck.ended, stuck.line, stuck.message) == (100, 107, 48, NO_MATCH)


# ------------------------------------------------------------------------------------------------ the page


def test_the_api_knows_its_programs_and_their_buttons(monkeypatch: pytest.MonkeyPatch):
    from demo.app import app
    from demo.live import LiveDesk
    from demo.stories import STORIES
    from demo.workers import COMMANDS, NAME_PREFIX, WorkerPool

    client: Client = SimpleNamespace(namespace="default")  # type: ignore[assignment]
    desks = {story.program.name: LiveDesk(client, WorkerPool(), story(client)) for story in STORIES}
    monkeypatch.setattr(app.state, "desks", desks, raising=False)
    assert list(desks) == list(PROGRAMS)
    assert {program.queue for program in PROGRAMS.values()} <= COMMANDS.keys() & NAME_PREFIX.keys()
    page = TestClient(app, base_url="http://127.0.0.1:8400")  # without its start-up, so without a cluster
    assert page.post("/api/live/payroll/runs", json={}).status_code == 404
    answer = page.post("/api/live/incident/runs", json={"choice": "flood"})
    assert (answer.status_code, answer.json()["detail"]) == (400, "choose one of release, jam")
    assert page.post("/api/live/order/workers/kill", json={}).status_code == 409


async def test_a_run_that_somebody_deleted_does_not_hold_up_the_others(quiet_server: WorkflowEnvironment):
    from demo.live import LiveDesk, Record
    from demo.stories import OrderStory
    from demo.workers import WorkerPool

    run = f"order-live-{uuid.uuid4().hex[:8]}"
    order = Order(run, "test@example.com", 50.0, step_seconds=0.01)
    await quiet_server.client.start_workflow(LiveOrderWorkflow.run, order, id=run, task_queue=run)
    desk = LiveDesk(quiet_server.client, WorkerPool(), OrderStory(quiet_server.client))
    desk._records = {"deleted": Record("deleted", "$50"), run: Record(run, "$50")}
    await desk.look()
    assert list(desk._records) == [run] and desk._records[run].view["status"] == "running"


def test_a_switch_turns_the_outside_world_off_and_on(state_dir: Path):
    from demo.stories import OrderStory

    switch = OrderStory(SimpleNamespace()).switch  # type: ignore[arg-type]
    assert not switch.is_off
    switch.set(True)
    assert switch.is_off and (state_dir / "carrier-down").exists()
    switch.set(False)
    switch.set(False)  # twice is fine
    assert not switch.is_off
