"""Check that the pages run a demonstration on the workers of the language a visitor chose.

The registry of languages, the client interceptor, the way from the header to a run, the pool's commands in both
languages, each language's replay check, the line a run says when a part is not written in the language, and the list
the pages show. The last two tests place real orders through the application with Java chosen, on Java workers that
the pool starts, on a test server of this file's own; they are skipped where Java or the built classes are missing.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import itertools
import os
import shutil
import signal
import subprocess
import sys
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast, override

import httpx
import pytest
from temporalio.client import (
    Client,
    CreateScheduleInput,
    DescribeScheduleInput,
    OutboundInterceptor,
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleSpec,
    StartWorkflowInput,
    TriggerScheduleInput,
)
from temporalio.testing import WorkflowEnvironment

from blocks.kubernetes import NotRunningError
from demo import languages, observe, workers
from demo.app import app, pages
from demo.scenarios import Run, Scenario, Scenarios, Stage
from demo.workers import WorkerPool
from script import release
from tests.languages import java_missing, own_server
from tour.shared import Order, next_order_id

JAVA = languages.LANGUAGES["java"]
NOT_WRITTEN = "This part is not written in Java yet; it runs in Python."
NOT_IN_CLUSTER = "is written in Java, but the cluster has no Java workers for it yet"
PAGE = "http://127.0.0.1:8400"


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone: its Java workers leave nothing behind on the one the other files share."""
    async with own_server() as environment:
        yield environment


@pytest.fixture(autouse=True)
def no_choice_left_over() -> Iterator[None]:
    """Give every test the first language and no cluster, and take back what it chose."""
    token = languages.choose(None)
    languages.attach(None)
    yield
    languages.restore(token)
    languages.attach(None)


@pytest.fixture
def java_built(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Callable[..., None]:
    """Pretend that Java is on this computer, with some programs written and some of those built.

    Returns:
        A function that takes the written programs, such as ``tour.Worker``, and as ``built`` those that are built
        too; without it all of them are.
    """

    def pretend(*written: str, built: tuple[str, ...] | None = None) -> None:
        """Write empty source files, and say which classes the build holds."""
        for program in written:
            source = tmp_path / "java" / (program.replace(".", "/") + ".java")
            source.parent.mkdir(parents=True, exist_ok=True)
            source.write_text("")
        classes = frozenset(program.replace(".", "/") + ".class" for program in (written if built is None else built))
        monkeypatch.setattr(languages, "ROOT", tmp_path)
        monkeypatch.setattr(languages, "_java_classes", lambda: classes | {"blocks/Runner.class"})
        monkeypatch.setattr(shutil, "which", lambda name: f"/usr/bin/{name}")

    return pretend


class Started:
    """A process that was never started: it keeps its command line and its environment."""

    numbers = itertools.count(4_000_000)  # no real process has such a number

    def __init__(self, argv: list[str], **options: Any) -> None:
        """Keep what ``subprocess.Popen`` was given.

        Args:
            argv: The command line.
            **options: The other options, of which the environment is kept.
        """
        self.args, self.env, self.pid = argv, options["env"], next(Started.numbers)
        self.stdout: Iterator[str] = iter(())
        self.stopped = False

    def poll(self) -> int | None:
        """Say whether it has ended: only once it was asked to stop."""
        return 0 if self.stopped else None

    def wait(self, timeout: float | None = None) -> int:
        """End at once.

        Args:
            timeout: How long to wait, which it never needs.

        Returns:
            Zero.
        """
        return 0


@pytest.fixture
def pool(monkeypatch: pytest.MonkeyPatch) -> WorkerPool:
    """A pool that starts no process and sees none of this computer's: it keeps the commands it would have run."""
    started: dict[int, Started] = {}

    def start(argv: list[str], **options: Any) -> Started:
        """Stand in for ``subprocess.Popen``."""
        process = Started(argv, **options)
        started[process.pid] = process
        return process

    def kill(pid: int, how: int) -> None:
        """Stand in for ``os.kill``: only a process of this pool is stopped, and only in name."""
        if pid in started and how in (signal.SIGTERM, signal.SIGKILL):
            started[pid].stopped = True

    monkeypatch.setattr(subprocess, "Popen", start)
    monkeypatch.setattr(os, "kill", kill)
    made = WorkerPool()
    monkeypatch.setattr(made, "_outside_workers", lambda known: [])
    return made


def command_line(pool: WorkerPool, name: str) -> list[str]:
    """Read the command line of a real worker that a pool started.

    Args:
        pool: The pool.
        name: The worker's name.

    Returns:
        The command line, or nothing when no such worker runs.
    """
    pids = [worker.pid for worker in pool.live() if worker.name == name]
    return (workers._cmdline(pids[0]) or []) if pids else []


def command(worker: workers.WorkerProcess) -> list[str]:
    """Read the command line a worker of the pretended pool was started with.

    Args:
        worker: The worker.

    Returns:
        The command line.
    """
    return list(cast(Started, worker.process).args)


# ------------------------------------------------------------------------------------------------ the registry


def test_the_first_language_is_python_and_an_unknown_choice_means_python() -> None:
    assert next(iter(languages.LANGUAGES)) == languages.DEFAULT == "python"
    assert [languages.known(key) for key in (None, "", "cobol", " Java ", "java")] == ["python"] * 3 + ["java"] * 2
    assert (languages.FIRST.suffix, JAVA.suffix, JAVA.title) == ("", "-java", "Java")
    assert languages.chosen().key == "python", "a request that named none"


def test_a_java_worker_is_the_python_module_with_its_last_part_capitalised(java_built: Callable[..., None]) -> None:
    java_built("tour.Worker", "releases.Worker", "script.Worker", "business.Worker", "busy.Worker")
    assert JAVA.program("orders") == ["tour.Worker"]
    assert JAVA.program("invoices-v2") == ["releases.Worker", "--build", "v2"]
    assert JAVA.program("finance") == ["business.Worker", "--role", "finance"]
    assert JAVA.program("busy-quotes") == ["busy.Worker", "--part", "quotes"]
    assert JAVA.program("script") == ["script.Worker"]
    started = languages.launch("orders", "w7", JAVA)
    classes = str(languages.JAVA_LIBRARIES / "*")
    assert started.argv == ["/usr/bin/java", "-Xmx384m", "-cp", classes, "tour.Worker", "--name", "w7", "--grace", "10"]
    assert started.environment == {"TEMPORAL_DEMO_ROOT": str(languages.ROOT)}


def test_a_java_worker_s_memory_is_a_setting(java_built: Callable[..., None], monkeypatch: pytest.MonkeyPatch) -> None:
    java_built("tour.Worker")
    monkeypatch.setenv("JAVA_MEMORY", "256m")
    assert "-Xmx256m" in languages.launch("orders", "w1", JAVA).argv


def test_a_python_worker_starts_as_before() -> None:
    started = languages.launch("invoices-v1", "v1-1", languages.FIRST)
    module = ["releases.worker", "--build", "v1"]
    assert started.argv == [sys.executable, "-u", "-m", *module, "--name", "v1-1", "--grace", "10"]
    assert started.environment["PYTHONPATH"].split(os.pathsep)[0] == str(languages.ROOT / "python")


def test_what_java_needs_is_said_in_words_a_person_can_act_on(
    java_built: Callable[..., None], monkeypatch: pytest.MonkeyPatch
) -> None:
    java_built("tour.Worker")
    assert JAVA.missing() == ""
    monkeypatch.setattr(languages, "_java_classes", lambda: frozenset())
    assert JAVA.missing() == "the Java programs are not built: run ./bin/java build"
    assert languages.unable(JAVA, "tour") == f"cannot run in Java here ({JAVA.missing()})"
    monkeypatch.setattr(shutil, "which", lambda name: None)
    assert JAVA.missing() == "Java is not on this computer: install any Java from version 8 on"
    with pytest.raises(ValueError, match="cannot run in Java here"):
        languages.launch("orders", "w1", JAVA)


def test_a_part_runs_in_java_only_when_all_of_it_is_written_and_built(java_built: Callable[..., None]) -> None:
    java_built("tour.Worker", "purchase.Worker", "busy.Worker", built=("tour.Worker",))
    assert languages.unable(JAVA, "tour") == ""
    assert languages.unable(JAVA, "pipeline") == "is not written in Java yet"
    assert languages.unable(JAVA, "purchase") == "is written in Java but not built here (run ./bin/java build)"
    assert languages.fallback(languages.unable(JAVA, "pipeline")) == NOT_WRITTEN
    assert languages.unable(JAVA, "live") == "shows its Python program on the page", "whatever is written"
    assert languages.unable(languages.FIRST, "pipeline") == ""
    with pytest.raises(ValueError, match="a purchases worker is written in Java but not built here"):
        languages.launch("purchases", "b1", JAVA)


def test_what_is_there_once_has_no_language(java_built: Callable[..., None]) -> None:
    java_built("tour.Worker", "training.Worker", "agent.Worker")
    languages.choose("java")
    for kind in ("ledger", "partner", "training-gpu"):
        assert languages.part_of(kind) is None and languages.of(kind) is languages.FIRST
        with pytest.raises(ValueError, match="is there once, in Python"):
            languages.launch(kind, "x1", JAVA)
    assert languages.named("training-gpu") == "training-gpu", "the trainer on the graphics card has one task queue"
    assert languages.of("training") is JAVA and languages.steps("training") is languages.FIRST
    assert languages.queues("training") == ["training-java", "training"], "its steps stay with Python's worker"
    assert languages.queues("orders") == ["orders-java"]


def test_every_shared_name_gets_the_ending_once_and_nothing_else_does(java_built: Callable[..., None]) -> None:
    java_built("tour.Worker", "releases.Worker", "reports.Worker")
    assert languages.named("orders") == "orders", "nobody chose another language"
    languages.choose("java")
    assert languages.named("orders") == "orders-java"
    assert languages.named(languages.named("orders")) == "orders-java"
    assert [languages.named(name) for name in ("invoices", "nightly-report", "report")] == [
        "invoices-java",
        "nightly-report-java",
        "report-java",
    ]
    assert languages.named("orders-test-1234") == "orders-test-1234", "a name the demo does not share"
    assert languages.named("purchases") == "purchases", "not written in Java: the whole part stays with Python"


class Cluster:
    """A cluster that has the deployments it was given, or does not run at all."""

    def __init__(self, *deployments: str, running: bool = True) -> None:
        """Keep what it has.

        Args:
            *deployments: The names of its deployments.
            running: Whether it answers.
        """
        self.deployments, self.running, self.asked = deployments, running, 0

    async def deployment(self, app: str) -> dict[str, Any]:
        """Read a deployment, as ``blocks.kubernetes.Kubernetes`` does.

        Args:
            app: The deployment's name.

        Returns:
            The deployment.

        Raises:
            NotRunningError: The cluster does not run.
            httpx.HTTPStatusError: There is no such deployment.
        """
        self.asked += 1
        if not self.running:
            raise NotRunningError
        if app not in self.deployments:
            request = httpx.Request("GET", f"https://cluster/{app}")
            raise httpx.HTTPStatusError("404", request=request, response=httpx.Response(404, request=request))
        return {"metadata": {"name": app}}


async def test_a_part_with_pods_runs_in_java_only_when_the_cluster_has_its_java_deployments(
    java_built: Callable[..., None],
) -> None:
    java_built("business.Worker", "n8n.Worker")
    assert languages.unable(JAVA, "business") == NOT_IN_CLUSTER, "nobody has asked a cluster"
    for cluster in (Cluster(running=False), Cluster("general-worker", "payments-worker", "general-worker-java")):
        languages.attach(cluster)
        await languages.look()
        assert languages.unable(JAVA, "business") == NOT_IN_CLUSTER
    every = Cluster("general-worker-java", "payments-worker-java", "n8n-worker-java")
    languages.attach(every)
    await languages.look()
    await languages.look()
    assert every.asked == 3, "it is asked once for each deployment, and not again within half a minute"
    assert languages.unable(JAVA, "business") == languages.unable(JAVA, "n8n") == ""
    languages.choose("java")
    assert languages.named("general-worker") == "general-worker-java"
    assert languages.named("business-finance") == "business-finance-java"


def test_a_part_is_settled_once_for_a_run_and_says_so_once(
    java_built: Callable[..., None], monkeypatch: pytest.MonkeyPatch
) -> None:
    java_built("tour.Worker")
    said: list[str] = []
    settled: dict[str, str] = {}
    languages.choose("java", said.append, settled)
    assert [languages.named("purchases"), languages.of("purchases").key, languages.named("orders")] == [
        "purchases",
        "python",
        "orders-java",
    ]
    assert said == [NOT_WRITTEN] and settled == {"purchase": "python", "tour": "java"}
    monkeypatch.setattr(languages, "_java_classes", lambda: frozenset({"purchase/Worker.class"}))
    assert languages.named("orders") == "orders-java", "what the run began with holds to its end"
    assert said == [NOT_WRITTEN]


async def test_a_choice_made_in_one_task_does_not_reach_another(java_built: Callable[..., None]) -> None:
    java_built("tour.Worker")
    seen: dict[str, list[str]] = {}

    async def run(key: str) -> None:
        """Choose a language as a run does, and name the order queue before and after others have chosen."""
        languages.choose(key)
        first = languages.named("orders")
        await asyncio.sleep(0.05)
        seen[key] = [first, languages.named("orders")]

    await asyncio.gather(run("java"), run("python"), run("cobol"))
    assert seen == {"java": ["orders-java"] * 2, "python": ["orders"] * 2, "cobol": ["orders"] * 2}
    assert languages.chosen().key == "python", "and none of them reaches the task that started them"


# ------------------------------------------------------------------------------------------------ the client


class Sent(OutboundInterceptor):
    """The end of the chain of interceptors: it keeps what would have gone to the Temporal Service."""

    def __init__(self) -> None:
        """Start with nothing sent."""
        self.inputs: list[Any] = []

    @override
    async def start_workflow(self, input: StartWorkflowInput) -> Any:
        """Keep a start."""
        self.inputs.append(input)

    @override
    async def create_schedule(self, input: CreateScheduleInput) -> Any:
        """Keep a new schedule."""
        self.inputs.append(input)

    @override
    async def describe_schedule(self, input: DescribeScheduleInput) -> Any:
        """Keep a question about a schedule."""
        self.inputs.append(input)

    @override
    async def trigger_schedule(self, input: TriggerScheduleInput) -> None:
        """Keep a schedule's run by hand."""
        self.inputs.append(input)


def a_start(queue: str) -> StartWorkflowInput:
    """Make what a client sends to start a workflow.

    Args:
        queue: The task queue it names.

    Returns:
        The start.
    """
    values: dict[str, Any] = dict.fromkeys(StartWorkflowInput.__dataclass_fields__)
    return StartWorkflowInput(**{**values, "workflow": "OrderWorkflow", "id": "order-1", "task_queue": queue})


async def test_the_interceptor_starts_a_workflow_on_the_chosen_language_s_queue(
    java_built: Callable[..., None],
) -> None:
    java_built("tour.Worker")
    sent = Sent()
    client = languages.Follow().intercept_client(sent)
    await client.start_workflow(a_start("orders"))
    languages.choose("java")
    await client.start_workflow(a_start("orders"))
    await client.start_workflow(a_start("purchases"))
    await client.start_workflow(a_start("orders-test-12"))
    await client.start_workflow(a_start("training-gpu"))
    queues = [start.task_queue for start in sent.inputs]
    assert queues == ["orders", "orders-java", "purchases", "orders-test-12", "training-gpu"]
    assert {start.id for start in sent.inputs} == {"order-1"}, "a workflow's id is the same in every language"


async def test_the_interceptor_gives_each_language_its_own_schedule(java_built: Callable[..., None]) -> None:
    java_built("reports.Worker")
    languages.choose("java")
    sent = Sent()
    client = languages.Follow().intercept_client(sent)
    action = ScheduleActionStartWorkflow("ReportWorkflow", id="report", task_queue="reports")
    schedule = Schedule(action=action, spec=ScheduleSpec())
    values: dict[str, Any] = dict.fromkeys(CreateScheduleInput.__dataclass_fields__)
    await client.create_schedule(CreateScheduleInput(**{**values, "id": "nightly-report", "schedule": schedule}))
    made = sent.inputs[0]
    assert (made.id, made.schedule.action.task_queue, made.schedule.action.id) == (
        "nightly-report-java",
        "reports-java",
        "report-java",
    )
    assert (action.task_queue, action.id) == ("reports", "report"), "the caller's own schedule is left as written"
    asked: dict[str, Any] = dict.fromkeys(DescribeScheduleInput.__dataclass_fields__)
    await client.describe_schedule(DescribeScheduleInput(**{**asked, "id": made.id}))
    await client.describe_schedule(DescribeScheduleInput(**{**asked, "id": "nightly-report"}))
    triggered: dict[str, Any] = dict.fromkeys(TriggerScheduleInput.__dataclass_fields__)
    await client.trigger_schedule(TriggerScheduleInput(**{**triggered, "id": "tickets-sweep"}))
    assert [call.id for call in sent.inputs[1:]] == ["nightly-report-java", "nightly-report-java", "tickets-sweep"]


async def test_a_following_client_starts_real_workflows_on_the_real_queue(
    env: WorkflowEnvironment, java_built: Callable[..., None]
) -> None:
    java_built("tour.Worker")
    client = languages.following(env.client)
    assert languages.following(client) is client, "it follows once"
    languages.choose("java")
    handle = await client.start_workflow("OrderWorkflow", id="order-nobody-takes", task_queue="orders")
    try:
        assert (await handle.describe()).task_queue == "orders-java"
    finally:
        await handle.terminate()


# ------------------------------------------------------------------------------------------------ the replay check

JAVA_SAID = (
    "Version 1, unchanged           safe\n"
    "Version 2, dropped in place    BREAKS IT: [TMPRL1100] Event 11 of type EVENT_TYPE_TIMER_STARTED does not match\n"
    "Version 2, patched             safe\n"
)
"""What ``releases.Check`` prints for an invoice that waits for its payment: ``%-30s`` and the verdict."""


class Checked:
    """A replay check that was never started: it keeps its command line and says what it was told to."""

    def __init__(self, said: str, status: int = 0, complained: str = "") -> None:
        """Keep what the program will have printed.

        Args:
            said: Its output.
            status: Its exit status.
            complained: What it wrote as errors.
        """
        self.said, self.returncode, self.complained = said, status, complained
        self.argv: tuple[str, ...] = ()
        self.environment: dict[str, str] = {}

    async def start(self, *argv: str, **options: Any) -> Checked:
        """Stand in for ``asyncio.create_subprocess_exec``.

        Args:
            *argv: The command line.
            **options: The other options, of which the environment is kept.

        Returns:
            The program, as if it ran.
        """
        self.argv, self.environment = argv, options["env"]
        return self

    async def communicate(self) -> tuple[bytes, bytes]:
        """Hand over what the program printed.

        Returns:
            Its output and its errors.
        """
        return self.said.encode(), self.complained.encode()


class Invoice:
    """A running invoice, as far as a replay check in a program of its own needs one: its id."""

    id = "invoice-123456-check-1"


def test_a_replay_check_s_lines_are_read_as_python_and_java_print_them() -> None:
    read = languages.read_check(JAVA_SAID + "\nSLF4J: a line that is about no version\n")
    assert [(one.name, one.reason is None, one.seconds) for one in read] == [
        ("Version 1, unchanged", True, None),
        ("Version 2, dropped in place", False, None),
        ("Version 2, patched", True, None),
    ]
    assert read[1].reason == "[TMPRL1100] Event 11 of type EVENT_TYPE_TIMER_STARTED does not match"
    assert languages.read_check(f"{'A version with a name longer than its column':<30} safe")[0].reason is None


async def test_java_s_replay_check_is_one_start_of_the_java_program(
    java_built: Callable[..., None], monkeypatch: pytest.MonkeyPatch
) -> None:
    java_built("releases.Worker", "releases.Check")
    program = Checked(JAVA_SAID)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", program.start)
    replayed = await JAVA.replay(cast(Any, Invoice()))
    classes = str(languages.JAVA_LIBRARIES / "*")
    assert program.argv == ("/usr/bin/java", "-Xmx384m", "-cp", classes, "releases.Check", Invoice.id)
    assert program.environment["TEMPORAL_DEMO_ROOT"] == str(languages.ROOT)
    assert [one.reason is None for one in replayed] == [True, False, True]

    failing = Checked("", status=1, complained="Exception in thread main\nNOT_FOUND: no such workflow")
    monkeypatch.setattr(asyncio, "create_subprocess_exec", failing.start)
    with pytest.raises(RuntimeError, match="ended with status 1: NOT_FOUND: no such workflow"):
        await JAVA.replay(cast(Any, Invoice()))
    java_built("releases.Worker")
    with pytest.raises(RuntimeError, match="is not built: run"):
        await JAVA.replay(cast(Any, Invoice()))


async def test_the_replay_demonstration_asks_the_language_that_wrote_the_history(
    java_built: Callable[..., None], monkeypatch: pytest.MonkeyPatch
) -> None:
    from demo.scenarios import platform

    class Invoices:
        """A stage on which an invoice already waits for its payment."""

        client = None

        def workers_ready(self, run: Run, kind: str) -> None:
            """Take the request for a worker."""

    async def nothing(*given: Any, **named: Any) -> None:
        """Stand in for a call to the Temporal Service."""

    async def started(*given: Any, **named: Any) -> list[Invoice]:
        """Stand in for the start of one invoice."""
        return [Invoice()]

    async def waiting(*given: Any, **named: Any) -> Any:
        """Stand in for the invoice's history, in which the payment timer has started."""
        return SimpleNamespace(events=[SimpleNamespace(type="TimerStarted")])

    java_built("releases.Worker", "releases.Check")
    monkeypatch.setattr(platform, "_set_current", nothing)
    monkeypatch.setattr(platform, "_start_invoices", started)
    monkeypatch.setattr(observe, "workflow_view", waiting)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", Checked(JAVA_SAID).start)
    languages.choose("java")
    run = Run("r1", "check", "?", "!")
    await platform.check_edit(cast(Stage, Invoices()), run, {})
    assert run.result == {
        "Version 1, unchanged": "safe",
        "Version 2, dropped in place": "would break it",
        "Version 2, patched": "safe",
    }
    assert "of the Java code" in run.lines[1]["text"]
    assert run.table is not None and all(row[2].endswith(" s for all") for row in run.table["rows"])


# ------------------------------------------------------------------------------------------------ the pool


def test_the_pool_starts_a_kind_in_the_chosen_language(pool: WorkerPool, java_built: Callable[..., None]) -> None:
    java_built("tour.Worker")
    first = pool.start("orders")
    languages.choose("java")
    second = pool.start("orders")
    assert command(first)[1:4] == ["-u", "-m", "tour.worker"] and first.language == "python"
    assert command(second)[4:] == ["tour.Worker", "--name", "w2", "--grace", "10"] and second.language == "java"
    assert cast(Started, second.process).env["TEMPORAL_DEMO_ROOT"] == str(languages.ROOT)
    assert (first.name, second.name) == ("w1", "w2"), "a name is taken once, whatever the language"
    assert second.as_dict()["language"] == "java" and second.as_dict()["language_title"] == "Java"
    assert [worker.name for worker in pool.alike("orders")] == ["w2"]
    assert [worker.name for worker in pool.alike("orders", "python")] == ["w1"]
    assert pool.start("orders", language="python").language == "python", "a language that is named wins"


def test_a_worker_asked_to_stop_counts_no_longer_while_it_drains(
    pool: WorkerPool, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = pool.start("invoices-v1")
    monkeypatch.setattr(os, "kill", lambda pid, how: None)  # it drains, and runs on for a moment
    pool.stop(first.pid)
    assert first.alive and [worker.pid for worker in pool.live()] == [first.pid], "the page still shows it"
    assert pool.alike("invoices-v1") == []
    assert pool.ensure("invoices-v1") == 1, "the next run starts the worker it needs"
    assert [worker.name for worker in pool.alike("invoices-v1")] == ["v1-2"]


def test_the_pool_counts_scales_and_stops_one_language_s_workers(
    pool: WorkerPool, java_built: Callable[..., None]
) -> None:
    java_built("tour.Worker")
    pool.start("orders")
    languages.choose("java")
    assert pool.ensure("orders", 2) == 2, "Python's order worker does not count for Java"
    assert pool.ensure("orders", 2) == 0
    assert [worker.language for worker in pool.scale(1)] == ["java"]
    assert sorted(worker.language for worker in pool.live()) == ["java", "python"]
    pool.stop_all("orders")
    assert [worker.language for worker in pool.live()] == ["python"]
    pool.stop_all("orders", "python")
    assert pool.live() == []


def test_a_kind_whose_steps_stay_in_python_gets_a_python_worker_beside_the_java_one(
    pool: WorkerPool, java_built: Callable[..., None]
) -> None:
    java_built("training.Worker")
    languages.choose("java")
    assert pool.ensure("training") == 2
    assert sorted((worker.language, command(worker)[-5]) for worker in pool.live()) == [
        ("java", "training.Worker"),
        ("python", "training.worker"),
    ]
    assert pool.ensure("training") == 0


def test_the_pool_starts_in_python_what_java_does_not_have_and_never_a_program_that_is_not_there(
    pool: WorkerPool, java_built: Callable[..., None]
) -> None:
    java_built("tour.Worker")
    said: list[str] = []
    languages.choose("java", said.append)
    assert pool.start("purchases").language == "python" and said == [NOT_WRITTEN]
    assert pool.start("ledger").language == "python" and said == [NOT_WRITTEN], "nothing to say: it is there once"
    with pytest.raises(ValueError, match="a purchases worker is not written in Java yet"):
        pool.start("purchases", language="java")
    assert [worker.kind for worker in pool.live()] == ["ledger", "purchases"]


@pytest.mark.parametrize(
    ("argv", "found"),
    [
        (["/x/.venv/bin/python", "-u", "-m", "tour.worker", "--name", "w2"], ("orders", "python")),
        (["/usr/bin/java", "-Xmx384m", "-cp", "/x/lib/*", "tour.Worker", "--name", "w2"], ("orders", "java")),
        (["java", "-cp", "/x/lib/*", "releases.Worker", "--build", "v2", "--name", "v2-1"], ("invoices-v2", "java")),
        (["java", "-cp", "/x/lib/*", "script.Worker"], ("script", "java")),
        (["java", "-cp", "/x/lib/*", "training.Worker"], ("training", "java")),
        (["java", "-cp", "/x/lib/*", "business.Worker", "--role", "general"], None),
        (["java", "-cp", "/x/lib/*", "tour.Start", "--amount", "50"], None),
        (["java", "-Xmx384m", "-cp", "/x/lib/*", "tour.Worker", "--queue", "tour.worker-test-1"], None),
        (["/x/.venv/bin/python", "-u", "-m", "agent.worker", "--privileged"], ("agent-privileged", "python")),
        (["/x/.venv/bin/python", "-u", "-m", "agent.worker", "--name", "a2"], ("agent", "python")),
        ([], None),
    ],
)
def test_a_worker_started_elsewhere_is_recognised_in_either_language(
    argv: list[str], found: tuple[str, str] | None
) -> None:
    assert languages.recognise(argv) == found


# ------------------------------------------------------------------------------------------------ a run


class Ensured:
    """A pool that starts nothing and keeps what it was asked for."""

    def __init__(self) -> None:
        """Start with nothing asked."""
        self.asked: list[tuple[str, str]] = []

    def ensure(self, kind: str = "orders", at_least: int = 1, language: str | None = None) -> int:
        """Keep a request for workers, with the language it comes down to.

        Args:
            kind: The kind of worker.
            at_least: How many have to run.
            language: The language that was named, if one was.

        Returns:
            One, as if a worker had to start.
        """
        self.asked.append((kind, language or languages.of(kind).key))
        return 1


async def shows(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """A demonstration that needs two kinds of worker, lets others choose meanwhile, and shows where it would start.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    stage.workers_ready(run, "orders")
    stage.workers_ready(run, "purchases")
    await asyncio.sleep(0.2)
    run.result = {"chosen": languages.chosen().key, "queues": [languages.named("orders"), languages.named("purchases")]}


@pytest.fixture
async def page(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[httpx.AsyncClient]:
    """The pages without their start-up: two demonstrations of this file's own, and a pool that starts nothing."""
    scenarios = Scenarios(cast(Client, None), cast(WorkerPool, Ensured()))
    scenarios.catalog = {"shows": Scenario("shows", "?", "!", [], shows)}
    monkeypatch.setattr(app.state, "scenarios", scenarios, raising=False)
    monkeypatch.setattr(app.state, "pool", scenarios.stage.pool, raising=False)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=PAGE) as client:
        yield client
    await scenarios.close()


async def finished(page: httpx.AsyncClient, run: dict[str, Any], within: float = 10) -> dict[str, Any]:
    """Wait for a run to end.

    Args:
        page: The pages.
        run: The run as it was when it started.
        within: How long to wait, in seconds.

    Returns:
        The run as it ended.
    """
    try:
        async with asyncio.timeout(within):
            while run["state"] == "running":
                await asyncio.sleep(0.05)
                run = (await page.get(f"/api/runs/{run['id']}")).json()
    except TimeoutError:
        raise AssertionError(f"the run did not end within {within:g} s: {run['lines'][-6:]}") from None
    return run


async def test_every_page_s_address_begins_with_its_language(page: httpx.AsyncClient) -> None:
    assert pages() == {
        "/",
        "/demonstrations",
        "/business",
        "/distributed",
        "/integrations",
        "/training",
        "/chat",
        "/performance",
        "/watch",
    }
    for path in pages():
        moved = await page.get(f"{path}?id=1")
        assert (moved.status_code, moved.headers["location"]) == (308, f"/python{path}?id=1"), path
        python, java = await page.get(f"/python{path}"), await page.get(f"/java{path}")
        assert python.status_code == java.status_code == 200 and python.content == java.content, path
    alone = await page.get("/java")
    assert (alone.status_code, alone.headers["location"]) == (308, "/java/")
    assert (await page.get("/cobol/business")).status_code == 404, "a language there is not"
    assert (await page.get("/java/static/js/lib/api.js")).status_code == 200, "the same files under each language"
    languages_seen = {
        prefix: [one["chosen"] for one in (await page.get(f"{prefix}/api/languages")).json()]
        for prefix in ("", "/python", "/java")
    }
    assert languages_seen == {"": [True, False], "/python": [True, False], "/java": [False, True]}


async def test_the_address_s_language_holds_for_the_whole_run_whatever_other_requests_choose(
    page: httpx.AsyncClient, java_built: Callable[..., None]
) -> None:
    java_built("tour.Worker")
    in_java = (await page.post("/java/api/scenarios/shows")).json()
    in_python = (await page.post("/python/api/scenarios/shows")).json()
    plain = (await page.post("/api/scenarios/shows")).json()
    assert [run["language"] for run in (in_java, in_python, plain)] == ["java", "python", "python"]
    assert (await page.post("/cobol/api/scenarios/shows")).status_code == 404, "a language there is not"
    in_java, in_python = await finished(page, in_java), await finished(page, in_python)
    assert in_java["result"] == {"chosen": "java", "queues": ["orders-java", "purchases"]}
    assert in_python["result"] == {"chosen": "python", "queues": ["orders", "purchases"]}
    assert in_java["parts"] == {"tour": "java", "purchase": "python"} and in_python["parts"] == {}
    assert languages.chosen().key == "python", "a request leaves nothing behind for the next"


async def test_a_run_says_in_one_line_that_a_part_is_not_in_java_and_runs_it_in_python(
    page: httpx.AsyncClient, java_built: Callable[..., None]
) -> None:
    java_built("tour.Worker")
    run = await finished(page, (await page.post("/java/api/scenarios/shows")).json())
    said = [line["text"] for line in run["lines"]]
    assert said == ["Started 1 orders worker in Java.", NOT_WRITTEN, "Started 1 purchases worker."]
    assert [line["kind"] for line in run["lines"]] == ["info", "warn", "info"]
    pool = cast(Ensured, app.state.pool)
    assert pool.asked == [("orders", "java"), ("purchases", "python")], "never a queue that nobody polls"


async def test_the_pages_list_the_languages_with_what_each_has_and_why_not(
    page: httpx.AsyncClient, java_built: Callable[..., None], monkeypatch: pytest.MonkeyPatch
) -> None:
    java_built("tour.Worker", "training.Worker", "purchase.Worker", built=("tour.Worker", "training.Worker"))
    listed = (await page.get("/java/api/languages")).json()
    python, java = listed
    assert (python["key"], python["title"], python["suffix"], python["available"]) == ("python", "Python", "", True)
    assert {"orders", "purchases", "finance", "training"} <= set(python["kinds"]) and python["without"] == []
    assert "ledger" not in python["kinds"], "what is there once is no language's"
    assert (java["key"], java["title"], java["suffix"], java["available"], java["missing"]) == (
        "java",
        "Java",
        "-java",
        True,
        "",
    )
    assert java["kinds"] == ["orders", "training"] and (python["chosen"], java["chosen"]) == (False, True)
    without = {part["part"]: part for part in java["without"]}
    assert without["pipeline"] == {"part": "pipeline", "kinds": ["pipeline"], "why": NOT_WRITTEN}
    assert without["purchase"]["why"].startswith("This part is written in Java but not built here")
    assert without["business"]["why"] == NOT_WRITTEN, "its pods are not in the cluster in Java"
    monkeypatch.setattr(shutil, "which", lambda name: None)
    java = (await page.get("/api/languages")).json()[1]
    assert (java["available"], java["kinds"], java["chosen"]) == (False, [], False)
    assert java["missing"] == "Java is not on this computer: install any Java from version 8 on"


async def test_the_overview_names_the_queues_of_the_chosen_language_and_each_worker_s_language(
    page: httpx.AsyncClient, pool: WorkerPool, java_built: Callable[..., None], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def healthy(client: Client) -> dict[str, Any]:
        """Stand in for the service's health."""
        return {"ok": True}

    async def empty(client: Client, name: str) -> dict[str, Any]:
        """Stand in for a task queue that nobody polls."""
        return {"name": name, "pollers": [], "backlog": 0}

    java_built("tour.Worker", "training.Worker")
    monkeypatch.setattr(observe, "cluster_health", healthy)
    monkeypatch.setattr(observe, "task_queue", empty)
    app.state.pool = pool  # in place of the one the pages of this file start with, which goes with them
    started = (await page.post("/java/api/workers", json={"kind": "orders"})).json()
    assert (started["language"], started["language_title"]) == ("java", "Java")
    assert (await page.post("/api/workers", json={"kind": "orders", "language": "cobol"})).status_code == 400
    seen = (await page.get("/java/api/overview")).json()
    queues = {(queue["name"], queue["base"], queue["language"]) for queue in seen["queues"]}
    assert {("orders-java", "orders", "java"), ("purchases", "purchases", "python")} <= queues
    assert {("training-java", "training", "java"), ("training", "training", "python")} <= queues
    assert ("training-gpu", "training-gpu", "python") in queues and seen["language"] == "java"
    assert [(worker["kind"], worker["language"]) for worker in seen["workers"]] == [("orders", "java")]
    plain = (await page.get("/api/overview")).json()
    assert ("orders", "orders", "python") in {
        (queue["name"], queue["base"], queue["language"]) for queue in plain["queues"]
    }


# ------------------------------------------------------------------------------------------------ real Java workers


@asynccontextmanager
async def pages_on(
    env: WorkflowEnvironment, state: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[tuple[httpx.AsyncClient, WorkerPool]]:
    """Run the pages on one Temporal Service with a pool that starts real workers, and send every request as Java's.

    Args:
        env: The Temporal Service.
        state: Where the workers keep the bank's ledger.
        monkeypatch: Puts back what is changed here.

    Yields:
        The pages, and their pool. The workers the pool started are stopped at the end.
    """
    monkeypatch.setenv("TEMPORAL_ADDRESS", env.client.service_client.config.target_host)
    monkeypatch.setenv("TEMPORAL_NAMESPACE", env.client.namespace)
    monkeypatch.setenv("TOUR_STATE", str(state))
    pool = WorkerPool()
    monkeypatch.setattr(pool, "_outside_workers", lambda known: [])  # this computer's other workers are not ours
    scenarios = Scenarios(languages.following(env.client), pool)
    monkeypatch.setattr(app.state, "scenarios", scenarios, raising=False)
    monkeypatch.setattr(app.state, "pool", pool, raising=False)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=f"{PAGE}/java") as page:
            yield page, pool
    finally:
        await scenarios.close()
        await asyncio.to_thread(pool.shutdown)


@pytest.mark.skipif(bool(java_missing()), reason=java_missing())
async def test_an_order_placed_with_java_chosen_is_carried_out_by_a_java_worker(
    env: WorkflowEnvironment, state_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with pages_on(env, state_dir, monkeypatch) as (page, pool):
        assert (await page.get("/api/languages")).json()[1]["available"]
        run = await finished(page, (await page.post("/api/scenarios/happy")).json(), within=120)
        assert run["state"] == "done", run["lines"]
        assert (run["language"], run["parts"]) == ("java", {"tour": "java"})
        assert run["lines"][0]["text"] == "Started 1 orders worker in Java."
        assert not any("it runs in Python" in line["text"] for line in run["lines"])
        placed = await env.client.get_workflow_handle(run["workflow_id"]).describe()
        assert placed.task_queue == "orders-java"
        assert [(worker.kind, worker.language) for worker in pool.live()] == [("orders", "java")]
        assert "tour.Worker" in command_line(pool, "w1"), "a real Java process did the work"


@pytest.mark.skipif(bool(java_missing()), reason=java_missing())
async def test_the_release_script_started_from_the_java_page_is_carried_out_by_java_s_copy_of_it(
    env: WorkflowEnvironment, state_dir: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("SCRIPT_STATE", str(tmp_path))  # where the Java script notes what it did
    monkeypatch.setattr(release, "LOG", tmp_path / "release.log")  # where the page reads it
    async with pages_on(env, state_dir, monkeypatch) as (page, pool):
        run = await finished(page, (await page.post("/api/scenarios/script")).json(), within=120)
        assert run["state"] == "done", run["lines"]
        assert run["parts"] == {"script": "java"}
        assert [(worker.kind, worker.language) for worker in pool.live()] == [("script", "java")]


@pytest.mark.skipif(bool(java_missing()), reason=java_missing())
async def test_a_crash_with_java_chosen_kills_the_java_worker_and_another_java_worker_takes_over(
    env: WorkflowEnvironment, state_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with pages_on(env, state_dir, monkeypatch) as (_, pool):
        languages.choose("java")
        stage: Stage = app.state.scenarios.stage
        run = Run("r1", "crash", "?", "!")
        stage.workers_ready(run)
        order = Order(next_order_id(), "pat@example.com", 120.0, step_seconds=4)
        await stage.start_order(run, order)
        try:
            victim = await stage.crash_worker_running(order.order_id, "charge", "orders")
            assert (victim.name, victim.language) == ("w1", "java")
            async with asyncio.timeout(10):  # a killed process takes a moment to be gone
                while victim.alive:
                    await asyncio.sleep(0.1)
            assert "tour.Worker" in command_line(pool, "w2"), "another Java worker was started in its place"
            assert [(worker.name, worker.language) for worker in pool.live()] == [("w2", "java")]
            # The test server never hands on the decision that waits for a dead worker, so the order does not end
            # here, in any language. The charge is given out again, and that is what the Java worker has to take:
            # the history says who began the attempt that came through.
            began: list[Any] = []
            async with asyncio.timeout(60):
                while not began:
                    await asyncio.sleep(0.3)
                    view = await observe.workflow_view(stage.client, order.order_id, with_queries=False)
                    began = [event for event in view.events if event.type == "ActivityTaskStarted"]
            assert (began[0].attempt, began[0].worker.split("@")[0]) == (2, "w2"), "the Java worker that took over"
        finally:
            await env.client.get_workflow_handle(order.order_id).terminate()
        said = [line["text"] for line in run.lines]
        assert said[0] == "Started 1 orders worker in Java."
        crashed = [str(line["text"]) for line in pool.console if line["worker"] == "w1"]
        assert "CRASHED: killed with SIGKILL (kill -9)" in crashed and "orders-java" in crashed[1]
