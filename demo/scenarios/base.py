"""What every demonstration is made of: a question, a run that narrates itself, and the stage it runs on.

Nothing here knows which demonstrations exist; the catalogue is in ``__init__.py`` and the scripts are in the
modules beside it.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Awaitable, Callable
from dataclasses import asdict, dataclass, field
from typing import Any

from temporalio.client import Client
from temporalio.service import RPCError

from tour.shared import Order
from tour.start import start_order

from .. import languages, observe, timeline
from ..company import Company
from ..workers import WorkerPool, WorkerProcess

POLL_SECONDS = 0.5
"""How often a running scenario reads the workflow's history."""


@dataclass
class Button:
    """One way to run a scenario: a label and the parameters it sends, or a page it opens instead."""

    label: str
    params: dict[str, Any] = field(default_factory=dict)
    href: str = ""


@dataclass
class Scenario:
    """A question, the one-sentence answer the run proves, and the buttons that run it."""

    key: str
    question: str
    answer: str
    buttons: list[Button]
    body: Callable[[Stage, Run, dict[str, Any]], Awaitable[None]] = field(repr=False)
    group: str = ""
    page: str = ""
    """The page that lists it: empty for the first one, else the page's name, such as ``business`` or ``training``."""

    def as_dict(self) -> dict[str, Any]:
        """Convert to plain data for JSON, without the function."""
        return {
            "key": self.key,
            "group": self.group,
            "page": self.page,
            "question": self.question,
            "answer": self.answer,
            "buttons": [asdict(button) for button in self.buttons],
        }


@dataclass
class Run:
    """One press of a scenario button: its narration, its workflow, and any buttons it offers meanwhile."""

    id: str
    scenario: str
    question: str
    answer: str
    started: float = field(default_factory=time.time)
    state: str = "running"
    workflow_id: str | None = None
    lines: list[dict[str, Any]] = field(default_factory=list)
    actions: list[dict[str, str]] = field(default_factory=list)
    progress: dict[str, Any] | None = None
    table: dict[str, Any] | None = None
    chart: dict[str, Any] | None = None
    """Lines over time: the panels, each with its title and its points (seconds, value)."""
    result: Any = None
    unattended: bool = False
    """Nobody watches: the script presses its own buttons."""
    language: str = languages.DEFAULT
    """The key of the language the visitor chose when the run started. It holds for the whole run."""
    parts: dict[str, str] = field(default_factory=dict)
    """The language that carries out each part of the demo this run has used, by the part's name."""

    def __post_init__(self) -> None:
        """Make the queue that button presses arrive in."""
        self._inbox: asyncio.Queue[str] = asyncio.Queue()

    def say(self, text: str, kind: str = "info") -> None:
        """Add one line to the narration.

        Args:
            text: What to say.
            kind: How to show it: ``info``, ``step``, ``ok``, ``warn``, ``error`` or ``point`` (the takeaway).
        """
        self.lines.append({"t": time.time(), "kind": kind, "text": text})

    def offer(self, *actions: tuple[str, str]) -> None:
        """Show buttons on the run until one is pressed.

        Args:
            *actions: The id and the label of each button.
        """
        self.actions = [{"id": action, "label": label} for action, label in actions]

    def show_table(self, columns: list[str], rows: list[list[Any]]) -> None:
        """Show a small table under the narration, replacing the one before.

        Args:
            columns: The headings.
            rows: The cells, row by row.
        """
        self.table = {"columns": columns, "rows": rows}

    def draw(self, **values: float) -> None:
        """Add a point to each line of the chart, at this moment.

        Args:
            **values: The new values, by the line's name. A name's first letter is written large, ``_`` is a space.
        """
        seconds = round(time.time() - self.started, 1)
        self.chart = self.chart or {"panels": []}
        for name, value in values.items():
            title = name.replace("_", " ").capitalize()
            panel = next((one for one in self.chart["panels"] if one["title"] == title), None)
            if panel is None:
                panel = {"title": title, "points": []}
                self.chart["panels"].append(panel)
            panel["points"].append([seconds, value])

    async def wait_for_action(self, timeout: float) -> str | None:
        """Wait for a person to press one of the buttons.

        Args:
            timeout: How long to wait, in seconds.

        Returns:
            The button's id, or None when nobody pressed one in time.
        """
        try:
            return await asyncio.wait_for(self._inbox.get(), timeout)
        except TimeoutError:
            return None

    def press(self, action: str) -> None:
        """Deliver a button press from the dashboard.

        Args:
            action: The button's id.

        Raises:
            ValueError: The run does not offer that button now.
        """
        if action not in {offered["id"] for offered in self.actions}:
            raise ValueError(f"action {action!r} is not offered now")
        self.actions = []
        self._inbox.put_nowait(action)

    def as_dict(self) -> dict[str, Any]:
        """Convert to plain data for JSON."""
        return {key: value for key, value in asdict(self).items() if not key.startswith("_")}


class Stage:
    """The cluster, the workers and the steps the scripts share: start things, follow them, crash them."""

    def __init__(self, client: Client, pool: WorkerPool) -> None:
        """Keep what all demonstrations share.

        Args:
            client: The connection to Temporal.
            pool: The worker processes on this computer.
        """
        self.client = client
        self.pool = pool
        self.company = Company(pool)
        self.scale_results: list[dict[str, Any]] = []
        self.pod_results: list[list[Any]] = []
        self.rush_results: list[list[Any]] = []
        self.fair_results: list[list[Any]] = []
        self.limit_results: list[list[Any]] = []

    def workers_ready(self, run: Run, kind: str = "orders", at_least: int = 1, language: str | None = None) -> None:
        """Make sure enough workers of this kind run in the run's language, saying so if any had to start.

        Args:
            run: The run to narrate on the page.
            kind: The kind of worker.
            at_least: How many have to run.
            language: The key of another language than the run's, for workers that serve a program which is there
                once: the agent's shop starts its orders on Python's task queue.
        """
        written = languages.LANGUAGES[languages.known(language)] if language else languages.of(kind)
        started = self.pool.ensure(kind, at_least, language) if language else self.pool.ensure(kind, at_least)
        if started:
            what = f"{started} {kind} worker{'s' if started > 1 else ''}"
            where = ""
            if kind in written.beside:
                where = f": {written.title} runs the workflow, {languages.FIRST.title} its steps"
            elif written is not languages.FIRST:
                where = f" in {written.title}"
            run.say(f"Started {what}{where}.")

    async def start_order(self, run: Run, order: Order) -> None:
        """Start an order and put it on the screen.

        Args:
            run: The run to narrate on the page.
            order: The order to start.
        """
        await start_order(self.client, order)
        run.workflow_id = order.order_id
        run.say(
            f"Started {order.order_id} for ${order.amount:,.2f}. Temporal recorded it; a worker does the work.", "step"
        )

    async def follow(self, run: Run, workflow_id: str) -> observe.WorkflowView:
        """Narrate a workflow's history as it grows, and retries of the step in progress, until it closes.

        While the service does not answer (one demonstration stops its History service) this keeps asking instead of
        failing.

        Args:
            run: The run to narrate on the page.
            workflow_id: The workflow's id.

        Returns:
            The workflow as it was when it closed.
        """
        seen = 0
        attempts: dict[str, int] = {}
        labels: dict[int, str] = {}
        while True:
            try:
                view = await asyncio.wait_for(observe.workflow_view(self.client, workflow_id, with_queries=False), 5)
            except (RPCError, TimeoutError):
                await asyncio.sleep(1)
                continue
            for event in (event for event in view.events if event.id > seen):
                if event.type in ("ActivityTaskScheduled", "TimerStarted", "StartChildWorkflowExecutionInitiated"):
                    labels[event.id] = event.summary or event.detail
                narrate(run, event, labels.get(event.ref, ""))
            seen = view.event_count
            for node in view.nodes:
                if node.state == "retrying" and node.attempt > attempts.get(node.label, 1):
                    attempts[node.label] = node.attempt
                    run.say(f"{node.label}: attempt {node.attempt}. {node.detail}", "warn")
            if view.status != "running":
                run.result = view.result
                return view
            await asyncio.sleep(POLL_SECONDS)

    async def await_running(self, workflow_id: str, step: str, timeout: float = 30) -> str:
        """Wait until a step whose label contains ``step``, in any case, runs on a worker; return the worker's name.

        Args:
            workflow_id: The workflow's id.
            step: Part of the step's label.
            timeout: How long to wait, in seconds.

        Returns:
            The name of the worker that runs it.
        """
        deadline = time.monotonic() + timeout
        wanted = step.lower()
        while time.monotonic() < deadline:
            view = await observe.workflow_view(self.client, workflow_id, with_queries=False)
            for node in view.nodes:
                if node.state == "running" and node.worker and wanted in node.label.lower():
                    return node.worker
            await asyncio.sleep(0.2)
        raise TimeoutError(f"{step} did not start within {timeout:g} s: is a worker running?")

    async def crash_worker_running(self, workflow_id: str, step: str, kind: str, timeout: float = 30) -> WorkerProcess:
        """Kill the worker that is in the middle of a step, and make sure another is there to take over.

        Args:
            workflow_id: The workflow's id.
            step: Part of the step's label.
            kind: The kind of worker that runs it.
            timeout: How long to wait for the step to start, in seconds.

        Returns:
            The worker that was killed: one of the language that runs this kind's steps for the run.
        """
        name = await self.await_running(workflow_id, step, timeout)
        # The steps of a kind are run by the workers of one language, and only one of those can be the victim.
        written = languages.steps(kind).key
        alike = [worker for worker in self.pool.live() if worker.kind == kind and worker.language == written]
        victim = next((worker for worker in alike if worker.name == name), None)
        if victim is None:
            raise LookupError(f"the step runs on {name}, which is not a process on this computer")
        await asyncio.sleep(1)
        self.pool.crash(victim.pid)
        if not any(worker.pid != victim.pid for worker in alike):
            self.pool.start(kind, language=written)
        return victim


def shorten(text: str, limit: int) -> str:
    """Cut a text that is too long for a line, and end it with an ellipsis.

    Args:
        text: The text.
        limit: The most characters to keep.

    Returns:
        The text, at most that long.
    """
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _received(event: timeline.Event) -> str:
    """Describe an update in words: a person's decision, or a change by its name."""
    if event.detail == "decide":
        return f"Decision received: {event.data}"
    return f"Update received: {event.detail} {event.data or ''}".rstrip()


def narrate(run: Run, event: timeline.Event, step: str) -> None:
    """Describe one history event in a sentence.

    Args:
        run: The run to narrate on the page.
        event: The event.
        step: The label of the step or timer it belongs to.
    """
    label = event.summary or step or event.detail
    result = event.data.get("text") if isinstance(event.data, dict) and "text" in event.data else event.data
    lines = {
        "ActivityTaskCompleted": (f"Done: {label}", "ok"),
        "ActivityTaskFailed": (f"Failed: {label}. {event.detail.partition(': ')[2]}", "warn"),
        "ActivityTaskTimedOut": (f"Attempt lost: {label}", "warn"),
        "TimerStarted": (
            f"Waiting: {label} ({event.detail}). The timer is kept by Temporal, not a worker.",
            "step",
        ),
        "TimerFired": ("Timer fired.", "info"),
        "WorkflowExecutionSignaled": (f"Signal received: {event.detail}", "ok"),
        "WorkflowExecutionUpdateAccepted": (_received(event), "ok"),
        "WorkflowExecutionCompleted": (
            f"Completed. Result: {shorten(json.dumps(result, ensure_ascii=False), 400)}",
            "ok",
        ),
        "WorkflowExecutionFailed": (f"Failed: {event.detail}", "error"),
        "WorkflowExecutionTerminated": (f"Terminated: {event.detail}", "error"),
    }
    if event.type == "ActivityTaskScheduled":
        run.say(f"Next step: {label}", "step")
    elif event.type == "TimerStarted" and label.startswith(timeline.DECISION_PREFIX):
        question = label.removeprefix(timeline.DECISION_PREFIX).removeprefix("Branch: ")
        run.say(f"Waiting for a person, up to {event.detail}: {question} The process view has the buttons.", "step")
    elif event.type in lines:
        run.say(*lines[event.type])
