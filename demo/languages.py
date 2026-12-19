"""The languages the demo's Temporal work is written in, and the one a visitor chose.

The workflows, the steps and the workers are written in Python in ``python/`` and again in other languages beside it
(``docs/LANGUAGES.md``). A worker in another language polls the Python worker's task queue with an ending of its own:
``orders`` in Python, ``orders-java`` in Java. So the task queue a run is started on decides which language carries
it out, and this module is the one place in the pages that knows the endings:

    LANGUAGES            one entry for each language: its ending, how its workers start, whether it can run here
    choose, chosen       the language of one request or of one demonstration's run, kept in a context variable
    Language.replay      how a running invoice's history is tried against each version of that language's code
    of, named, queues    which language carries out a part of the demo, and the real name of what it shares
    Follow, following    a client interceptor that starts workflows and schedules under those real names
    recognise            which kind of worker a command line runs, and in which language

A part is a folder of ``python/``: ``tour``, ``purchase``, ``business``. A part runs in the chosen language only when
all of it can: every kind of worker it has is written and built there, and every deployment it has in the cluster is
there too. Otherwise the whole part runs in the first language and the run says so in one line, so no workflow is
started on a task queue that nobody polls.

Another language is one more entry in ``LANGUAGES``.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import contextvars
import copy
import dataclasses
import os
import re
import shutil
import time
import zipfile
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

import httpx
from temporalio.client import (
    BackfillScheduleInput,
    Client,
    CreateScheduleInput,
    DeleteScheduleInput,
    DescribeScheduleInput,
    Interceptor,
    OutboundInterceptor,
    PauseScheduleInput,
    ScheduleActionStartWorkflow,
    ScheduleDescription,
    ScheduleHandle,
    StartWorkflowInput,
    StartWorkflowUpdateWithStartInput,
    TriggerScheduleInput,
    UnpauseScheduleInput,
    UpdateScheduleInput,
    WorkflowHandle,
    WorkflowUpdateHandle,
)

import agent.shared
import agent.tune
import batch.shared
import business.shared
import busy.shared
import live.shared
import n8n.shared
import payroll.shared
import pipeline.workflow
import purchase.shared
import releases.check
import releases.shared
import reports.shared
import script.attach
import tickets.attach
import tickets.shared
import tour.shared
import training.shared
from blocks.kubernetes import NotRunningError
from blocks.settings import setting

ROOT = Path(__file__).resolve().parent.parent

DEFAULT = "python"
"""The first language: the one everything is written in, and the one a request without a choice gets."""

ONE_FORM = frozenset({"harness", "library", "ledger", "partner", "training-gpu"})
"""Kinds of worker that are there once, whatever the language: the systems that workers talk to, which are not
Temporal work, and the trainer on the graphics card, whose steps stay in Python."""

FIRST_ONLY = {
    "live": "shows its Python program on the page",
    "tickets": "is started by the webhook's pod, on Python's task queue",
}
"""Parts that run in the first language only, each with the reason as the middle of a sentence.

The live code page shows a workflow's own program as it runs. The text it shows is the Python file, so the run has to
be the Python one. The tickets' runs are not started by the pages but inside the cluster, by a program that names
Python's task queue itself (``python/tickets/door.py``), so a choice made on a page cannot reach them. n8n's runs can:
the page's request names the task queue, and n8n starts the workflow there (``python/n8n/trial-request.json``).
"""

CLUSTER = {"business": ("general-worker", "payments-worker"), "n8n": ("n8n-worker",)}
"""The deployments in Kubernetes that poll for a part.

A part with one of these runs in another language only when the cluster has each deployment under its name with that
language's ending: ``general-worker-java``.
"""

SHARED = {
    tour.shared.TASK_QUEUE: "tour",
    purchase.shared.TASK_QUEUE: "purchase",
    pipeline.workflow.TASK_QUEUE: "pipeline",
    agent.shared.TASK_QUEUE: "agent",
    agent.tune.SCHEDULE_ID: "agent",
    agent.tune.CHECK_ID: "agent",
    releases.shared.TASK_QUEUE: "releases",
    releases.shared.DEPLOYMENT: "releases",
    payroll.shared.TASK_QUEUE: "payroll",
    reports.shared.TASK_QUEUE: "reports",
    reports.shared.SCHEDULE_ID: "reports",
    reports.shared.WORKFLOW_ID: "reports",
    batch.shared.TASK_QUEUE: "batch",
    business.shared.GENERAL: "business",
    business.shared.PAYMENTS: "business",
    business.shared.FINANCE: "business",
    n8n.shared.TASK_QUEUE: "n8n",
    script.attach.TASK_QUEUE: "script",
    tickets.shared.QUEUE: "tickets",
    tickets.attach.SWEEP_ID: "tickets",
    training.shared.TASK_QUEUE: "training",
    **dict.fromkeys(busy.shared.QUEUES.values(), "busy"),
    **{program.queue: "live" for program in live.shared.PROGRAMS.values()},
    **{name: part for part, names in CLUSTER.items() for name in names},
}
"""Every name that two languages would collide on, and the part it belongs to.

These are the task queues, the schedules and the workflows a schedule starts, the worker deployment of the releases
and the deployments of worker pods in the cluster. Each language has its own of each, under the name here with the
language's ending. The task queue of the trainer on the graphics card is not here: it is there once.
"""

JAVA_LIBRARIES = ROOT / "java" / "build" / "install" / "temporal-demo" / "lib"
"""Where ``./bin/java build`` puts the demo's Java classes and the libraries they need."""

JAVA_OPTIONS = {"script": ["script.Release:release"]}
"""Kinds whose options are written another way in Java than in Python: the script is named by its class."""

JAVA_MEMORY = "JAVA_MEMORY"
"""The setting that says how much memory a Java program may take at most, as Java writes it: ``384m``."""

JAVA_CHECK = "releases.Check"
"""The Java program that replays one invoice's history against each version of the Java code. It takes the workflow's
id and prints one line for each version: its name, and ``safe`` or ``BREAKS IT:`` with the reason."""

CHECKED = re.compile(r"^(?P<name>.+?)\s+(?:safe|BREAKS IT: (?P<reason>.*))$")
"""One line of a replay check's output, as ``python -m releases.check`` and ``releases.Check`` both print it."""

CHECK_WITHIN = 120
"""How many seconds a replay check in a program of its own may take."""


@dataclass(frozen=True)
class Launch:
    """How to start one worker: the command line, and what its environment gets on top of the page's own."""

    argv: list[str]
    environment: dict[str, str]


@dataclass(frozen=True)
class Replayed:
    """What became of one history tried against one version of the code."""

    name: str
    """The version of the code, as its language's check names it."""
    reason: str | None
    """Why that code cannot continue the process; None when it can."""
    seconds: float | None = None
    """How long this replay took. None where one start of a program replayed every version."""


@dataclass(frozen=True)
class Language:
    """One language the demo's Temporal work is written in."""

    key: str
    """Its name at the start of an address, and the folder of its code."""
    title: str
    suffix: str
    """What it adds to the name of a task queue, and of anything else two languages would collide on."""
    extension: str
    """How the name of a file of its code ends."""
    program: Callable[[str], list[str]]
    """The words of a kind's command line that name the program and set it apart from another kind's."""
    launch: Callable[[str, str], Launch]
    """How a worker of a kind is started under a name."""
    missing: Callable[[], str]
    """What this computer lacks to run it at all, in words a person can act on; empty when it can run."""
    lacks: Callable[[str], str]
    """Why a kind of worker cannot start in it, as the middle of a sentence; empty when it can."""
    runs: Callable[[list[str]], bool]
    """Whether a command line is a program of this language."""
    replay: Callable[[WorkflowHandle[Any, Any]], Awaitable[list[Replayed]]]
    """Try a running invoice's history against each version of this language's code. A history can only be replayed by
    code of the language that wrote it: the SDKs note what a workflow did in different ways."""
    beside: frozenset[str] = frozenset()
    """Kinds whose steps stay with the first language's worker, which therefore has to run beside this one's."""


class Cluster(Protocol):
    """What this module asks of Kubernetes: one read."""

    async def deployment(self, app: str) -> dict[str, Any]:
        """Read a deployment; it fails when there is none.

        Args:
            app: The deployment's name.

        Returns:
            The deployment, as Kubernetes describes it.
        """
        ...


def _commands() -> dict[str, list[str]]:
    """Find the kinds of worker. They are in ``workers``, which builds on this module."""
    from .workers import COMMANDS

    return COMMANDS


# ------------------------------------------------------------------------------------------------ Python


def _python_launch(kind: str, name: str) -> Launch:
    """Make the command that starts a Python worker.

    Args:
        kind: The kind of worker.
        name: The worker's name.

    Returns:
        The command.

    Raises:
        ValueError: The Python this kind needs is not on this computer.
    """
    from .workers import OWN_PYTHON, python_for

    python = python_for(kind)
    if not python:
        raise ValueError(f"a {kind} worker is switched off: .env names no Python as {OWN_PYTHON[kind]}")
    if not Path(python).exists():
        raise ValueError(f"a {kind} worker needs the Python at {python}, which is not there")
    # The packages are in python/. A Python other than the dashboard's own does not know that, so each is told.
    paths = [str(ROOT / "python"), os.environ.get("PYTHONPATH", "")]
    argv = [python, "-u", "-m", *_commands()[kind], "--name", name, "--grace", "10"]
    return Launch(argv, {"PYTHONPATH": os.pathsep.join(filter(None, paths))})


async def _python_replay(handle: WorkflowHandle[Any, Any]) -> list[Replayed]:
    """Replay an invoice's history against each version of the Python code, here in the pages' own process.

    Args:
        handle: The running invoice.

    Returns:
        What each version made of it, and how long each replay took.
    """
    history = await handle.fetch_history()
    replayed = []
    for name, code in releases.check.CANDIDATES.items():
        began = time.monotonic()
        reason = await releases.check.replay(history, code)
        replayed.append(Replayed(name, reason, time.monotonic() - began))
    return replayed


def _python_runs(argv: list[str]) -> bool:
    """Whether a command line is Python running a module."""
    return "-m" in argv and "python" in Path(argv[0]).name


# ------------------------------------------------------------------------------------------------ Java


def _java_program(kind: str) -> list[str]:
    """Name a kind's Java program: the Python module's name with its last part capitalised, and the kind's options."""
    module, *options = _commands()[kind]
    package, _, last = module.rpartition(".")
    return [f"{package}.{last.capitalize()}", *JAVA_OPTIONS.get(kind, options)]


_jar: tuple[Path, float, frozenset[str]] | None = None
"""The built Java classes as they were last read: the file, when it was written and what it holds."""


def _java_classes() -> frozenset[str]:
    """List the classes ``./bin/java build`` made. The file is read again only when it has changed."""
    global _jar
    built = sorted(JAVA_LIBRARIES.glob("temporal-demo-*.jar"))
    if not built:
        return frozenset()
    written = built[-1].stat().st_mtime
    if _jar is None or _jar[:2] != (built[-1], written):
        with zipfile.ZipFile(built[-1]) as archive:
            _jar = (built[-1], written, frozenset(archive.namelist()))
    return _jar[2]


def _java_missing() -> str:
    """Say what this computer lacks to run a Java worker, or nothing."""
    if shutil.which("java") is None:
        return "Java is not on this computer: install any Java from version 8 on"
    if not _java_classes():
        return "the Java programs are not built: run ./bin/java build"
    return ""


def _java_lacks(kind: str) -> str:
    """Say why a kind's Java worker cannot start: not written, or written and not built since."""
    path = _java_program(kind)[0].replace(".", "/")
    if not (ROOT / "java" / f"{path}.java").exists():
        return "is not written in Java yet"
    if f"{path}.class" not in _java_classes():
        return "is written in Java but not built here (run ./bin/java build)"
    return ""


def _java_launch(kind: str, name: str) -> Launch:
    """Make the command that starts a Java worker, as ``bin/java`` does, with a limit on its memory.

    Args:
        kind: The kind of worker.
        name: The worker's name.

    Returns:
        The command.
    """
    return _java_command(*_java_program(kind), "--name", name, "--grace", "10")


def _java_command(*program: str) -> Launch:
    """Make the command that runs one of the demo's Java programs, as ``bin/java`` does, with a limit on its memory.

    Args:
        *program: The class with the program's ``main``, and its options.

    Returns:
        The command.
    """
    memory = setting(JAVA_MEMORY, "384m")
    argv = [shutil.which("java") or "java", f"-Xmx{memory}", "-cp", str(JAVA_LIBRARIES / "*"), *program]
    return Launch(argv, {"TEMPORAL_DEMO_ROOT": str(ROOT)})


async def _java_replay(handle: WorkflowHandle[Any, Any]) -> list[Replayed]:
    """Replay an invoice's history against each version of the Java code, with the Java program that does so.

    The program reads the history itself, from the Temporal Service that the pages' environment names, and replays
    every version in one start.

    Args:
        handle: The running invoice.

    Returns:
        What each version made of it.

    Raises:
        RuntimeError: The program is not built, failed, took too long, or said nothing that can be read.
    """
    if JAVA_CHECK.replace(".", "/") + ".class" not in _java_classes():
        raise RuntimeError(f"the Java program {JAVA_CHECK} is not built: run ./bin/java build")
    command = _java_command(JAVA_CHECK, handle.id)
    process = await asyncio.create_subprocess_exec(
        *command.argv,
        cwd=ROOT,
        env={**os.environ, **command.environment},
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        said, failed = await asyncio.wait_for(process.communicate(), CHECK_WITHIN)
    except TimeoutError:
        process.kill()
        await process.wait()
        raise RuntimeError(f"{JAVA_CHECK} did not finish within {CHECK_WITHIN} s") from None
    replayed = read_check(said.decode(errors="replace"))
    if process.returncode != 0 or not replayed:
        why = (failed.decode(errors="replace").strip().splitlines() or ["it printed no version"])[-1]
        raise RuntimeError(f"{JAVA_CHECK} ended with status {process.returncode}: {why}")
    return replayed


def read_check(output: str) -> list[Replayed]:
    """Read what a replay check printed: one line for each version of the code.

    Args:
        output: The program's output.

    Returns:
        Each version with the reason it would break the process, or with None where it is safe. A line that is not
        about a version is left out.
    """
    lines = [CHECKED.match(line.rstrip()) for line in output.splitlines()]
    return [Replayed(line["name"], line["reason"]) for line in lines if line]


def _java_runs(argv: list[str]) -> bool:
    """Whether a command line is Java running a class."""
    return Path(argv[0]).name == "java"


LANGUAGES = {
    language.key: language
    for language in (
        Language(
            key=DEFAULT,
            title="Python",
            suffix="",
            extension="py",
            program=lambda kind: _commands()[kind],
            launch=_python_launch,
            missing=lambda: "",
            lacks=lambda kind: "",
            runs=_python_runs,
            replay=_python_replay,
        ),
        Language(
            key="java",
            title="Java",
            suffix="-java",
            extension="java",
            program=_java_program,
            launch=_java_launch,
            missing=_java_missing,
            lacks=_java_lacks,
            runs=_java_runs,
            replay=_java_replay,
            beside=frozenset({"training"}),
        ),
    )
}
"""The languages, by key. The first is the one everything is written in."""

FIRST = LANGUAGES[DEFAULT]


# ------------------------------------------------------------------------------------------------ the cluster

_cluster: Cluster | None = None
"""Kubernetes, as the pages reach it. Without one, no part has a deployment in another language."""

_deployments: dict[str, bool] = {}
"""Whether the cluster has each deployment of another language, as it was last asked."""

_looked = 0.0
"""When the cluster was last asked, on the monotonic clock."""


def attach(cluster: Cluster | None) -> None:
    """Say where to ask which deployments the cluster has. What was known before is forgotten.

    Args:
        cluster: Kubernetes, as the pages reach it, or None for no cluster.
    """
    global _cluster, _looked
    _cluster = cluster
    _deployments.clear()
    _looked = 0.0


async def look(within: float = 30.0) -> None:
    """Ask the cluster which deployments it has in the other languages. It only reads.

    Args:
        within: How old the last answer may be, in seconds, before the cluster is asked again.
    """
    global _looked
    if _cluster is None or (_looked and time.monotonic() - _looked < within):
        return
    _looked = time.monotonic()
    names = [name + language.suffix for language in LANGUAGES.values() if language.suffix for name in _cluster_names()]
    for name in names:
        try:
            await asyncio.wait_for(_cluster.deployment(name), 5)
            _deployments[name] = True
        except (httpx.HTTPError, NotRunningError, TimeoutError, OSError):
            _deployments[name] = False


def _cluster_names() -> list[str]:
    """List the deployments that poll for a part or start its runs."""
    return [name for names in CLUSTER.values() for name in names]


# ------------------------------------------------------------------------------------------------ parts


def part_of(name: str) -> str | None:
    """Say which part of the demo a name belongs to.

    Args:
        name: A kind of worker, or a name that languages share: a task queue, a schedule, a deployment.

    Returns:
        The part, or None for a name that is the same in every language.
    """
    if name in SHARED:
        return SHARED[name]
    if name in _commands() and name not in ONE_FORM:
        return _commands()[name][0].partition(".")[0]
    return None


def kinds_of(part: str) -> list[str]:
    """List a part's kinds of worker that each language has its own form of.

    Args:
        part: The part.

    Returns:
        The kinds.
    """
    return [kind for kind in _commands() if kind not in ONE_FORM and part_of(kind) == part]


def parts() -> list[str]:
    """List every part of the demo that a language can carry out.

    Returns:
        The parts, by name.
    """
    return sorted({part for part in map(part_of, [*_commands(), *SHARED]) if part})


def unable(language: Language, part: str) -> str:
    """Say why a part cannot run in a language here.

    Args:
        language: The language.
        part: The part.

    Returns:
        The reason as the middle of a sentence, "is not written in Java yet", or nothing when it can.
    """
    if language is FIRST:
        return ""
    if missing := language.missing():
        return f"cannot run in {language.title} here ({missing})"
    if part in FIRST_ONLY:
        return FIRST_ONLY[part]
    for kind in kinds_of(part):
        if why := language.lacks(kind):
            return why
    if not all(_deployments.get(name + language.suffix) for name in CLUSTER.get(part, ())):
        return f"is written in {language.title}, but the cluster has no {language.title} workers for it yet"
    return ""


def fallback(reason: str, what: str = "This part") -> str:
    """Write the line a run says when it leaves the chosen language.

    Args:
        reason: Why, as the middle of a sentence.
        what: What the sentence is about.

    Returns:
        The line: "This part is not written in Java yet; it runs in Python."
    """
    return f"{what} {reason}; it runs in {FIRST.title}."


# ------------------------------------------------------------------------------------------------ the choice


@dataclass
class Choice:
    """The language one request, or one demonstration's run, asked for, and what came of it."""

    key: str = DEFAULT
    tell: Callable[[str], None] | None = None
    """Where a line goes when a part cannot run in the language: a run's log."""
    parts: dict[str, str] = field(default_factory=dict)
    """The language that carries out each part asked about so far. A part is settled once, for the whole run."""


_choice: contextvars.ContextVar[Choice | None] = contextvars.ContextVar("language", default=None)


def known(key: str | None) -> str:
    """Read a language's key as an address or a caller gave it.

    Args:
        key: The first part of the address, or a key a caller named, if there was one.

    Returns:
        The key of a language there is: the first language's for a missing or an unknown one.
    """
    key = (key or "").strip().lower()
    return key if key in LANGUAGES else DEFAULT


def choose(
    key: str | None, tell: Callable[[str], None] | None = None, settled: dict[str, str] | None = None
) -> contextvars.Token[Choice | None]:
    """Fix the language for what runs from here on in this task and in the tasks it starts.

    A task started later copies the variable as it is at that moment. A demonstration's run calls this as its own
    first step, so what another request chooses meanwhile never reaches it.

    Args:
        key: The language's key. A missing or unknown one means the first language.
        tell: Where to say that a part runs in the first language instead.
        settled: Where to note the language of each part; a run shows it.

    Returns:
        What ``contextvars`` needs to put the earlier choice back.
    """
    return _choice.set(Choice(known(key), tell, {} if settled is None else settled))


def restore(token: contextvars.Token[Choice | None]) -> None:
    """Put back the choice that held before ``choose``.

    Args:
        token: What ``choose`` returned.
    """
    _choice.reset(token)


def chosen() -> Choice:
    """Find the choice of the request or the run this code works for.

    Returns:
        The choice. Without one it is the first language.
    """
    return _choice.get() or Choice()


def of(name: str) -> Language:
    """Say which language carries out a part for this request or run.

    The first time a run asks about a part, the answer is fixed for the rest of the run, and a part that cannot run
    in the chosen language is said in the run's log.

    Args:
        name: A kind of worker, a part, or a name that languages share.

    Returns:
        The chosen language where the whole part can run in it, else the first language.
    """
    choice = chosen()
    part = name if name in parts() else part_of(name)
    if part is None or choice.key == DEFAULT:
        return FIRST
    if part not in choice.parts:
        reason = unable(LANGUAGES[choice.key], part)
        choice.parts[part] = DEFAULT if reason else choice.key
        if reason and choice.tell:
            choice.tell(fallback(reason))
    return LANGUAGES[choice.parts[part]]


def steps(kind: str) -> Language:
    """Say which language's worker runs the steps of a kind of worker for this request or run.

    Args:
        kind: The kind of worker.

    Returns:
        The language of the workflow, unless that language leaves this kind's steps with the first language.
    """
    language = of(kind)
    return FIRST if kind in language.beside else language


def named(name: str) -> str:
    """Give the real name of something languages share, for this request or run.

    Args:
        name: The name as Python has it: a task queue, a schedule, a deployment.

    Returns:
        The name with the ending of the language that carries out its part. A name that is not shared comes back
        as it is, and so does one that already has its ending.
    """
    return name + of(name).suffix if name in SHARED else name


def queues(name: str) -> list[str]:
    """List the task queues whose workers a run needs for one of Python's task queues.

    Args:
        name: The task queue as Python names it.

    Returns:
        The real task queue, and Python's own too where the steps stay with the Python worker.
    """
    real = named(name)
    stays = any(part_of(kind) == part_of(name) for kind in of(name).beside)
    return [real, name] if stays and real != name else [real]


# ------------------------------------------------------------------------------------------------ the client


class _Named(OutboundInterceptor):
    """Sends each start of a workflow, and each call about a schedule, to the real name."""

    async def start_workflow(self, input: StartWorkflowInput) -> WorkflowHandle[Any, Any]:
        """Start a workflow on the task queue of the language that carries out its part.

        Args:
            input: What to start.

        Returns:
            The workflow's handle.
        """
        input.task_queue = named(input.task_queue)
        return await super().start_workflow(input)

    async def start_update_with_start_workflow(
        self,
        input: StartWorkflowUpdateWithStartInput,
    ) -> WorkflowUpdateHandle[Any]:
        """Send an update that starts its workflow if need be, on the real task queue.

        Args:
            input: The update and the workflow.

        Returns:
            The update's handle.
        """
        input.start_workflow_input.task_queue = named(input.start_workflow_input.task_queue)
        return await super().start_update_with_start_workflow(input)

    async def create_schedule(self, input: CreateScheduleInput) -> ScheduleHandle:
        """Make a schedule under the real name, which starts its workflows on the real task queue.

        Args:
            input: The schedule.

        Returns:
            The schedule's handle.
        """
        input.id = named(input.id)
        action = input.schedule.action
        if isinstance(action, ScheduleActionStartWorkflow):
            real = copy.copy(action)  # the caller's own is left as it wrote it
            real.task_queue = named(action.task_queue)
            real.id = named(action.id)
            input.schedule = dataclasses.replace(input.schedule, action=real)
        return await super().create_schedule(input)

    async def describe_schedule(self, input: DescribeScheduleInput) -> ScheduleDescription:
        """Read the schedule of the real name.

        Args:
            input: Which schedule.

        Returns:
            The schedule.
        """
        input.id = named(input.id)
        return await super().describe_schedule(input)

    async def delete_schedule(self, input: DeleteScheduleInput) -> None:
        """Delete the schedule of the real name.

        Args:
            input: Which schedule.
        """
        input.id = named(input.id)
        await super().delete_schedule(input)

    async def pause_schedule(self, input: PauseScheduleInput) -> None:
        """Pause the schedule of the real name.

        Args:
            input: Which schedule.
        """
        input.id = named(input.id)
        await super().pause_schedule(input)

    async def unpause_schedule(self, input: UnpauseScheduleInput) -> None:
        """Let the schedule of the real name run again.

        Args:
            input: Which schedule.
        """
        input.id = named(input.id)
        await super().unpause_schedule(input)

    async def trigger_schedule(self, input: TriggerScheduleInput) -> None:
        """Run the schedule of the real name now.

        Args:
            input: Which schedule.
        """
        input.id = named(input.id)
        await super().trigger_schedule(input)

    async def update_schedule(self, input: UpdateScheduleInput) -> None:
        """Change the schedule of the real name.

        Args:
            input: Which schedule, and the change.
        """
        input.id = named(input.id)
        await super().update_schedule(input)

    async def backfill_schedule(self, input: BackfillScheduleInput) -> None:
        """Make up missed runs of the schedule of the real name.

        Args:
            input: Which schedule, and the time to make up.
        """
        input.id = named(input.id)
        await super().backfill_schedule(input)


class Follow(Interceptor):
    """A client interceptor: what the pages start goes to the workers of the language a visitor chose."""

    def intercept_client(self, next: OutboundInterceptor) -> OutboundInterceptor:
        """Put the renaming in front of the client's own calls.

        Args:
            next: What makes the calls.

        Returns:
            The same, behind the renaming.
        """
        return _Named(next)


def following(client: Client) -> Client:
    """Make a client that starts workflows and schedules for the language a visitor chose.

    Args:
        client: A connection to Temporal.

    Returns:
        A client on the same connection with ``Follow`` among its interceptors.
    """
    config = client.config()
    if any(isinstance(interceptor, Follow) for interceptor in config["interceptors"]):
        return client
    config["interceptors"] = [*config["interceptors"], Follow()]
    return Client(**config)


# ------------------------------------------------------------------------------------------------ workers


def recognise(argv: list[str]) -> tuple[str, str] | None:
    """Say which kind of worker a command line runs, and in which language.

    A worker that was given a task queue of its own with ``--queue`` is somebody's test: it is not one of the demo's.

    Args:
        argv: A process's command line.

    Returns:
        The kind and the language's key, or None for a process that is not one of the demo's workers.
    """
    if any(word.endswith("agent/cline/serve.mjs") for word in argv):
        return "library", DEFAULT  # ``python -m agent.library`` becomes this program
    if not argv or "--queue" in argv:
        return None
    for language in LANGUAGES.values():
        if not language.runs(argv):
            continue
        own = [kind for kind in _commands() if language is FIRST or kind not in ONE_FORM]
        words = {kind: language.program(kind) for kind in own}
        kinds = [kind for kind in own if set(words[kind]) <= set(argv)]
        # The kind with the most words is the exact one: a training worker with ``--gpu`` is not a plain one.
        if kinds:
            return max(kinds, key=lambda kind: len(words[kind])), language.key
    return None


def launch(kind: str, name: str, language: Language) -> Launch:
    """Make the command that starts a worker of a kind in a language.

    Args:
        kind: The kind of worker.
        name: The worker's name.
        language: The language.

    Returns:
        The command.

    Raises:
        ValueError: The kind cannot start in that language here.
    """
    if language is not FIRST:
        if kind in ONE_FORM:
            raise ValueError(f"a {kind} worker is there once, in {FIRST.title}")
        if reason := unable(language, part_of(kind) or kind):
            raise ValueError(f"a {kind} worker {reason}")
    return language.launch(kind, name)


# ------------------------------------------------------------------------------------------------ the list


def described() -> list[dict[str, Any]]:
    """Describe every language for the pages' list.

    Returns:
        For each language its key and title, what it adds to a task queue's name, whether it can run here and what is
        missing if not, whether this request chose it, the kinds of worker it has, and the parts it leaves to the
        first language with the reason for each.
    """
    listed = []
    for language in LANGUAGES.values():
        missing = language.missing()
        reasons = {part: unable(language, part) for part in parts()}
        kinds = [kind for kind in _commands() if kind not in ONE_FORM and not reasons[part_of(kind) or ""]]
        listed.append(
            {
                "key": language.key,
                "title": language.title,
                "suffix": language.suffix,
                "available": not missing,
                "missing": missing,
                "chosen": language.key == chosen().key,
                "kinds": kinds if not missing else [],
                "without": [
                    {"part": part, "kinds": kinds_of(part), "why": fallback(reason)}
                    for part, reason in reasons.items()
                    if reason
                ],
            }
        )
    return listed
