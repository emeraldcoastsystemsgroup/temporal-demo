"""The Live code page's desk: it starts runs, watches them twice a second, and replaces workers when code changes.

There is one desk for each program of the page: see ``stories``. Temporal's history keeps only the last attempt of a
step, and nothing about worker processes. The desk watches while a run goes on, so the page can also show each failed
try, which worker was alive when, and when customers got errors.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Awaitable, Callable
from dataclasses import asdict, dataclass, field
from typing import Any

from temporalio.api.enums.v1 import PendingActivityState
from temporalio.client import Client, WorkflowExecutionDescription, WorkflowHandle, WorkflowQueryFailedError
from temporalio.service import RPCError, RPCStatusCode

from blocks.where import QUERY as CODE_LINE
from tour.shared import workflow_url

from . import observe, source
from .live_chart import NO_MATCH, Attempt, Row, Segment, Stuck, as_dicts, exchanges, figures, rows, stuck_times
from .stories import Story
from .timeline import Event, Node, summarise, timeline
from .workers import NAME_PREFIX, WorkerPool, WorkerProcess

ROUND_SECONDS = 0.5
"""How often the desk looks. Every retry waits a second or more, so no attempt goes by unseen."""

IDLE_AFTER_SECONDS = 20
"""The desk stops looking when no page has asked for this long."""

CODE_CHANGED = "Code changed"
"""The moment when new code was saved."""

REPAIR_SECONDS = 8
"""How long a run may take to go on after its code was changed, before the page says that it is still stuck."""

MOST_WORKERS = 4
RUNS_LISTED = 5
"""How many of the last runs the page compares."""


@dataclass
class WorkerSpan:
    """One worker process, from its start to its end. ``how`` says why it ended or is leaving."""

    name: str
    process: WorkerProcess
    began: float
    ended: float | None = None
    how: str = ""


@dataclass
class Moment:
    """Something that happened around a run: a worker killed, the code changed, the carrier or the model off."""

    at: float
    text: str


@dataclass
class Record:
    """One run, with what was seen of it while it went on."""

    id: str
    title: str
    attempts: dict[str, dict[int, Attempt]] = field(default_factory=dict)
    line: int | None = None
    next_try: float = 0.0
    """When Temporal tries the open step again, if it failed."""
    is_changed: bool = False
    """Whether the program's steps are no longer the ones that this run has taken."""
    view: dict[str, Any] = field(default_factory=dict)

    @property
    def closed(self) -> bool:
        """Whether the run has ended, so that nothing about it can change."""
        return bool(self.view) and self.view["status"] != "running"


class LiveDesk:
    """Everything behind one program of the Live code page."""

    def __init__(self, client: Client, pool: WorkerPool, story: Story) -> None:
        """Start with no runs and no workers.

        Args:
            client: The connection to Temporal.
            pool: The worker processes.
            story: The program, and what is special about it.
        """
        self._client, self._pool, self.story = client, pool, story
        self._path = path = story.program.path
        self._records: dict[str, Record] = {}
        self._spans: list[WorkerSpan] = []
        self._moments: list[Moment] = []
        self._asked = 0.0
        self._opened = False
        self._was_off = story.switch.is_off
        self._health: list[Segment] = []
        """When customers were served, and when they got errors."""
        self._looked = 0.0
        self._changed_at = path.stat().st_mtime_ns
        self.source = source.read(path)
        self._running = self.source.digest
        """The version of the code that the workers were started with."""
        self._trouble = ""
        """The last thing a worker said before it stopped by itself, until the code changes."""

    # -------------------------------------------------------------------------------------------- the page's buttons

    async def start(self, choice: str) -> str:
        """Start a run.

        Args:
            choice: Which of the story's buttons was pressed.

        Returns:
            The run's id, which is also its workflow id.
        """
        run_id, title = await self.story.start(choice)
        await self._look_at_customers()
        self._records[run_id] = Record(run_id, title)
        return run_id

    def start_worker(self) -> str:
        """Start one more worker with the code as it is now.

        Returns:
            The worker's name.

        Raises:
            ValueError: There are enough workers, or the code has a syntax error.
        """
        if len(self._staying()) >= MOST_WORKERS:
            raise ValueError(f"{MOST_WORKERS} workers are enough for this page")
        if self.source.problem:
            raise ValueError("the code has a syntax error: repair it first")
        taken = {span.name for span in self._spans if span.ended is None or span.ended > self._newest_start()}
        kind = self.story.program.queue
        name = next(name for number in range(1, 1000) if (name := f"{NAME_PREFIX[kind]}{number}") not in taken)
        self._spans.append(WorkerSpan(name, self._pool.start(kind, name), time.time()))
        self._trouble = ""
        self._running = self.source.digest
        return name

    def kill_worker(self) -> str:
        """Kill a worker without warning: the one that holds the newest run's step, if any does.

        Returns:
            The worker's name.

        Raises:
            ValueError: No worker runs.
        """
        staying = self._staying()
        if not staying:
            raise ValueError("no worker is running")
        busy = {attempt.worker for attempt in self._open_attempts()}
        span = next((span for span in staying if span.name in busy), staying[0])
        self._pool.crash(span.process.pid)
        span.ended, span.how = time.time(), "killed"
        self._moments.append(Moment(span.ended, f"{span.name} killed"))
        return span.name

    def change_code(self, bug: bool) -> None:
        """Write the bug into the workflow's file, or take it out. The next look starts workers with the new code.

        Args:
            bug: Whether the code should have the bug.
        """
        if bug:
            source.add_bug(self._path)
        else:
            source.remove_bug(self._path)

    # -------------------------------------------------------------------------------------------- what the page shows

    async def view(self, run_id: str = "", have: str = "") -> dict[str, Any]:
        """Describe the page.

        Args:
            run_id: The run to show. Without one it is the newest.
            have: The version of the code that the page has already, which is then not sent again.

        Returns:
            The code, the run, the workers and the last runs.
        """
        self._asked = time.time()
        if not self._opened:
            self._opened = True
            await self._remember()
            if not self._staying() and not self.source.problem:
                self.start_worker()
        record = self._records.get(run_id) or next(reversed(self._records.values()), None)
        if record and not record.view:
            await self._look_at_or_forget(record)
            record = record if record.view else None
        story = self.story
        return {
            "now": time.time(),
            "story": {
                "name": story.program.name,
                "noun": story.noun,
                "subtitle": story.subtitle,
                "buttons": [{"choice": choice, "label": label} for choice, label in story.buttons],
            },
            "code": self._code() if have != self.source.digest else None,
            "run": self._dressed(record) if record else None,
            "runs": [
                {"id": one.id, "title": one.title, **{key: one.view[key] for key in ("status", "outcome", "figures")}}
                for one in reversed(self._records.values())
                if one.view
            ][:RUNS_LISTED],
            "workers": [
                {"name": span.name, "pid": span.process.pid, "leaving": bool(span.how)}
                for span in self._spans
                if span.ended is None
            ],
            "switch": {"name": story.switch.name, "off": self._was_off},
            "has_bug": self.source.has_bug,
        }

    def _code(self) -> dict[str, Any]:
        """Describe the source file."""
        return {
            "digest": self.source.digest,
            "path": str(self._path),
            "file": f"{self._path.parent.name}/{self._path.name}",
            "first": self.source.first,
            "folds": self.source.folds,
            "lines": self.source.lines,
            "problem": self.source.problem,
        }

    def _dressed(self, record: Record) -> dict[str, Any]:
        """Add what happened around a run to its own view: workers, moments, customers, and what others know."""
        view = record.view
        began, ended = view["began"], view["ended"] or time.time()
        spans = [span for span in self._spans if span.began < ended and (span.ended or ended) > began]
        health = [
            Segment(max(one.began, began), min(one.ended or ended, ended), one.state)
            for one in self._health
            if one.began < ended and (one.ended or ended) > began
        ]
        failed = sum((one.ended or ended) - one.began for one in health if one.state == "failed")
        return {
            **view,
            "id": record.id,
            "title": record.title,
            "note": self.story.note(record.id, failed),
            "health": [asdict(one) for one in health],
            "workers": [
                {"name": span.name, "began": span.began, "ended": span.ended, "how": span.how} for span in spans
            ],
            "moments": [asdict(moment) for moment in self._moments if began <= moment.at <= ended],
        }

    # -------------------------------------------------------------------------------------------- watching

    async def watch(self) -> None:
        """Look again and again while somebody has the page open. Runs until it is cancelled."""
        await asyncio.gather(self._again(self.look), self._again(self._look_at_customers))

    async def _again(self, look: Callable[[], Awaitable[None]]) -> None:
        """Repeat one kind of look. Each has its own rhythm, so that a slow answer to one does not hold up the other."""
        while True:
            if time.time() - self._asked < IDLE_AFTER_SECONDS:
                with contextlib.suppress(RPCError, OSError):  # the cluster or the file is away: look again later
                    await look()
            await asyncio.sleep(ROUND_SECONDS)

    async def look(self) -> None:
        """Take one look at the workers, the switch, the code, and every run that is still open."""
        self._look_at_workers()
        self._look_at_switch()
        self._look_at_code()
        for record in list(self._records.values()):
            if not record.closed:
                await self._look_at_or_forget(record)

    def _look_at_workers(self) -> None:
        """Write down the end of workers that are gone."""
        for span in self._spans:
            if span.ended is None and not span.process.alive:
                span.ended = time.time()
                if not span.how:
                    span.how = "stopped by itself"
                    said = [line["text"] for line in self._pool.console if line["worker"] == span.name]
                    self._trouble = str(said[-2] if len(said) > 1 else "see the console")  # the last is "exited"

    def _look_at_switch(self) -> None:
        """Write down when the story's outside system is switched off or on."""
        switch = self.story.switch
        if switch.is_off != self._was_off:
            self._was_off = switch.is_off
            self._moments.append(Moment(time.time(), f"{switch.name.capitalize()} {'off' if self._was_off else 'on'}"))

    async def _look_at_customers(self) -> None:
        """Write down whether customers are served. A new stretch begins when that changes."""
        served = await self.story.serves()
        now = time.time()
        state = {True: "done", False: "failed", None: ""}[served]
        last = self._health[-1] if self._health else None
        if last and last.ended is None and now - self._looked > 3 * ROUND_SECONDS + 1:
            last.ended = self._looked  # nobody looked for a while, so nobody knows
        if last and last.ended is None:
            if last.state == state:
                self._looked = now
                return
            last.ended = now
        self._looked = now
        if state:
            self._health.append(Segment(now, None, state))

    def _look_at_code(self) -> None:
        """Read the source file when it was saved, and replace the workers when the new code can run."""
        saved = self._path.stat().st_mtime_ns
        if saved != self._changed_at:
            self._changed_at, self.source = saved, source.read(self._path)
        if self.source.digest == self._running or self.source.problem:
            return
        self._running = self.source.digest
        self._moments.append(Moment(time.time(), CODE_CHANGED))
        if self._trouble:  # the last version could not start: try this one
            self._trouble = ""
            self.start_worker()
        for span in self._staying():
            if span.began < self._moments[-1].at:
                self._pool.stop(span.process.pid)
                span.how = "had the old code"
                self.start_worker()

    async def _look_at_or_forget(self, record: Record) -> None:
        """Look at a run, and forget it when somebody has deleted it: the other runs must not wait for it."""
        try:
            await self._look_at(record)
        except RPCError as error:
            if error.status != RPCStatusCode.NOT_FOUND:
                raise
            self._records.pop(record.id, None)

    async def _look_at(self, record: Record) -> None:
        """Ask Temporal about one run and make its view."""
        handle = self._client.get_workflow_handle(record.id)
        description = await handle.describe()
        self._note_attempts(record, description)
        raw = [event async for event in handle.fetch_history_events()]
        names: dict[int, str] = {}
        events: list[Event] = [summarise(event, names) for event in raw]
        stuck = stuck_times(raw, self._path.name)
        running = bool(description.status) and description.status.name == "RUNNING"  # type: ignore[union-attr]
        answering = running and bool(self._staying()) and not (stuck and stuck[-1].ended is None)
        awaiting = await self._question(record, handle) if answering else None
        nodes = timeline(events, raw, observe.pending_steps(description), awaiting)
        killed = {span.name: span.ended for span in self._spans if span.how == "killed" and span.ended}
        chart = rows(nodes, record.attempts, stuck, killed, self.source)
        if running:
            record.line = await self._line(handle, chart, stuck, answering) or record.line
        record.view = self._view(record, description, nodes, chart, stuck)
        record.view["advice"] = self.story.advice(exchanges(raw))

    async def _question(self, record: Record, handle: WorkflowHandle[Any, Any]) -> Any:
        """Ask a run what it wants to know from a person. A worker that replays it finds out if its program changed."""
        try:
            question = await asyncio.wait_for(handle.query("awaiting"), 2)
        except WorkflowQueryFailedError as error:
            record.is_changed = "Nondeterminism" in str(error)
            return None
        except (TimeoutError, RPCError):  # no worker answered in time: nothing new is known
            return None
        record.is_changed = False
        return question

    def _note_attempts(self, record: Record, description: WorkflowExecutionDescription) -> None:
        """Write down the attempts of the steps in progress: Temporal forgets each one when the next begins."""
        for step in description.raw_description.pending_activities:
            tries = record.attempts.setdefault(step.activity_id, {})
            finished = step.last_attempt_complete_time.ToMicroseconds() / 1e6
            began = step.last_started_time.ToMicroseconds() / 1e6 or finished  # a try that failed at once has no start
            started = step.state == PendingActivityState.PENDING_ACTIVITY_STATE_STARTED
            last = step.attempt if started else step.attempt - 1
            record.next_try = 0.0 if started else step.next_attempt_schedule_time.ToMicroseconds() / 1e6
            if last < 1 or not began:
                continue
            worker = step.last_worker_identity.split("@")[0]
            attempt = tries.setdefault(last, Attempt(last, began, worker=worker))
            if not started:
                attempt.ended = max(finished, began)
                attempt.error = step.last_failure.message or "lost"

    async def _line(
        self, handle: WorkflowHandle[Any, Any], chart: list[Row], stuck: list[Stuck], answering: bool
    ) -> int | None:
        """Find the line a run stands on: where its code failed, what its worker says, or its open step's line."""
        if stuck and stuck[-1].ended is None:
            return stuck[-1].line
        if answering and (line := await observe.ask(handle, CODE_LINE)):
            return int(line)
        still_open = [row.lines for row in chart if row.ended is None and row.lines]
        return still_open[-1][0] if still_open else None

    def _view(
        self,
        record: Record,
        description: WorkflowExecutionDescription,
        nodes: list[Node],
        chart: list[Row],
        stuck: list[Stuck],
    ) -> dict[str, Any]:
        """Put a run's view together."""
        status = description.status.name.lower() if description.status else "unknown"
        began = description.start_time.timestamp()
        ended = description.close_time.timestamp() if description.close_time else None
        end = next((node for node in nodes if node.kind == "end"), None)
        question = next((node for node in nodes if node.options), None)
        state, sentence = self._say(record, status, chart, stuck, end)
        return {
            "status": status,
            "url": f"{workflow_url(self._client.namespace, record.id)}/{description.run_id}/timeline",
            "began": began,
            "ended": ended,
            "state": state,
            "sentence": sentence,
            "outcome": str((end.data or end.detail) if end and end.state == "done" else status),
            "line": self.source.statement(record.line) if record.line and status == "running" else None,
            "rows": as_dicts(chart),
            "figures": figures(chart, began, ended or time.time()),
            "options": question.options if question else [],
        }

    def _say(
        self, record: Record, status: str, chart: list[Row], stuck: list[Stuck], end: Node | None
    ) -> tuple[str, str]:
        """Say in one sentence where a run is, and name the state it is in."""
        if status != "running":
            said = str((end and end.data) or status)
            return ("done" if status == "completed" else "failed"), f"{said[0].upper()}{said[1:]}."
        row = next((row for row in reversed(chart) if row.ended is None), None)
        where = f"line {record.line}" if record.line else "its next line"
        if stuck and stuck[-1].ended is None:
            return "stuck", self._say_stuck(stuck[-1], where)
        if record.is_changed and self._staying():
            return "stuck", f"Stuck: {NO_MATCH}. Nothing is lost. Put the old steps back and save."
        if row and row.segments[-1].state == "person":
            alone = "" if self._staying() else " No worker is running, and waiting does not need one."
            return "person", f"{row.label}{alone}"
        if not self._staying():
            why = f"The worker does not start: {self._trouble}" if self._trouble else "No worker is running"
            return "nobody", f"{why}. Temporal holds the {self.story.noun} on {where} until one is back."
        if row and row.segments[-1].state == "gap":
            left = record.next_try - time.time()
            when = f"in {left:.0f} s" if left >= 1 else "by itself"
            return "retrying", f"{row.label}: {row.error or row.segments[-1].text}. Temporal tries again {when}."
        return "working", f"Running {where}: {row.label}." if row else f"Moving on from {where}."

    def _say_stuck(self, bug: Stuck, where: str) -> str:
        """Say what a stuck run needs: a repair, a moment, or another look."""
        changes = [moment.at for moment in self._moments if moment.text == CODE_CHANGED and moment.at > bug.began]
        if not changes or self.source.has_bug:
            repair = "Put the old steps back" if bug.message == NO_MATCH else "Repair the code"
            return f"Stuck on {where}: {bug.message}. Nothing is lost. {repair} and save."
        if time.time() - changes[-1] < REPAIR_SECONDS:
            return "The code was changed. Temporal is about to try again."
        return "Still stuck: the changed code fails too. The Temporal Web UI shows the error."

    # -------------------------------------------------------------------------------------------- small helpers

    def _staying(self) -> list[WorkerSpan]:
        """List the workers that run and were not asked to leave."""
        return [span for span in self._spans if span.ended is None and not span.how]

    def _open_attempts(self) -> list[Attempt]:
        """List the attempts in progress, the newest run's first."""
        return [
            attempt
            for record in reversed(self._records.values())
            if not record.closed
            for tries in record.attempts.values()
            for attempt in tries.values()
            if attempt.ended is None
        ]

    def _newest_start(self) -> float:
        """When the newest run began. Worker names used since then stay taken, so a chart never has one twice."""
        newest = next(reversed(self._records.values()), None)
        return float(newest.view["began"]) if newest and newest.view else time.time()

    async def _remember(self) -> None:
        """Find the last runs that Temporal still has, from before this page was started."""
        query = f"WorkflowType = '{self.story.program.workflow}'"
        found = [item async for item in self._client.list_workflows(query, limit=RUNS_LISTED)]
        for item in reversed(found):
            if item.id not in self._records:
                with contextlib.suppress(RPCError):  # it was deleted a moment ago
                    description = await self._client.get_workflow_handle(item.id).describe()
                    record = Record(item.id, await description.static_summary() or "")
                    await self._look_at(record)
                    self._records[item.id] = record
