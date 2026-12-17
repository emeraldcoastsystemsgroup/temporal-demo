"""Put a run on a time axis: every attempt of every step, every wait, and what it all added up to.

Pure functions over what was observed. Times are Unix seconds. An open end is None: it is still going on.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import re
from dataclasses import asdict, dataclass, field
from datetime import datetime
from typing import Any

from temporalio.api.enums.v1 import WorkflowTaskFailedCause
from temporalio.api.history.v1 import HistoryEvent

from .source import PERSON, SLEEP, Source, Span
from .timeline import Node, decode_one

NOTICEABLE = 0.15
"""Shorter gaps than this many seconds are Temporal's own work between two steps, and are not drawn."""

CODE_FAILURES = (
    WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE,
    WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_NON_DETERMINISTIC_ERROR,
)
"""Why Temporal says that the workflow's own code failed."""

NO_MATCH = "the new code does not match the steps already taken"
"""What is said instead of the SDK's own words when a replay did not go the way the history says (TMPRL1100)."""


@dataclass
class Attempt:
    """One try at a step."""

    number: int
    began: float
    ended: float | None = None
    worker: str = ""
    error: str = ""


@dataclass
class Stuck:
    """A time during which the workflow's own code could not go on."""

    began: float
    ended: float | None
    message: str
    line: int | None = None


@dataclass
class Segment:
    """One piece of a row. ``state`` is done, running, failed, gap, person, wait or stuck."""

    began: float
    ended: float | None
    state: str
    text: str = ""


@dataclass
class Row:
    """One line of the chart: a step, a wait, a person's decision, or a bug."""

    label: str
    state: str
    segments: list[Segment] = field(default_factory=list)
    tries: int = 1
    lines: Span | None = None
    error: str = ""
    """Why the last try failed, while the step is not done."""

    @property
    def began(self) -> float:
        """When the row starts."""
        return self.segments[0].began

    @property
    def ended(self) -> float | None:
        """When the row ends, or None while it goes on."""
        return self.segments[-1].ended


def seconds(iso: str | None) -> float | None:
    """Convert an ISO time.

    Args:
        iso: The time, or None.

    Returns:
        The time in Unix seconds, or None.
    """
    return datetime.fromisoformat(iso).timestamp() if iso else None


def stuck_times(events: list[HistoryEvent], file_name: str) -> list[Stuck]:
    """Find when the workflow's code was failing.

    Temporal writes down the first failure and then keeps trying, so the next decision that succeeds is the end.

    Args:
        events: The workflow's history.
        file_name: The workflow's source file. Its line is looked for in the error's stack trace.

    Returns:
        The times, oldest first.
    """
    found: list[Stuck] = []
    for event in events:
        at = event.event_time.ToMicroseconds() / 1e6
        if event.HasField("workflow_task_failed_event_attributes"):
            failed = event.workflow_task_failed_event_attributes
            if failed.cause in CODE_FAILURES and not (found and found[-1].ended is None):
                where = re.findall(rf'{re.escape(file_name)}", line (\d+)', failed.failure.stack_trace)
                differs = failed.cause == CODE_FAILURES[1] or "Nondeterminism" in failed.failure.message
                message = NO_MATCH if differs else failed.failure.message
                found.append(Stuck(at, None, message, int(where[-1]) if where else None))
        elif event.HasField("workflow_task_completed_event_attributes") and found and found[-1].ended is None:
            found[-1].ended = at
    return found


@dataclass
class Exchange:
    """What a step was given and what it answered."""

    given: list[Any]
    answer: Any = None
    at: float = 0.0
    """When it answered, in Unix seconds. Until then this is zero."""


def exchanges(events: list[HistoryEvent]) -> dict[str, Exchange]:
    """Read what the steps were given and what they answered, from the history.

    Args:
        events: The workflow's history.

    Returns:
        The last call of each activity, by its name.
    """
    found: dict[str, Exchange] = {}
    names: dict[int, str] = {}
    for event in events:
        if event.HasField("activity_task_scheduled_event_attributes"):
            asked = event.activity_task_scheduled_event_attributes
            names[event.event_id] = asked.activity_type.name
            found[asked.activity_type.name] = Exchange([decode_one(one) for one in asked.input.payloads])
        elif event.HasField("activity_task_completed_event_attributes"):
            done = event.activity_task_completed_event_attributes
            exchange = found[names[done.scheduled_event_id]]
            exchange.answer = next((decode_one(one) for one in done.result.payloads), None)
            exchange.at = event.event_time.ToMicroseconds() / 1e6
    return found


# ------------------------------------------------------------------------------------------------ rows


def _tries(node: Node, seen: dict[int, Attempt], killed: dict[str, float]) -> list[Attempt]:
    """List a step's attempts: what was seen while it ran, with the history's word for the last one."""
    tries = {number: Attempt(**vars(attempt)) for number, attempt in seen.items()}
    if (began := seconds(node.began)) is not None:
        error = "" if node.state == "done" else node.detail or node.state
        tries[node.attempt] = Attempt(node.attempt, began, seconds(node.ended), node.worker, error)
    for attempt in tries.values():
        death = killed.get(attempt.worker)
        if death and attempt.began <= death and (attempt.ended is None or attempt.ended > death):
            attempt.ended, attempt.error = death, "the worker was killed"
    return [tries[number] for number in sorted(tries)]


def _step_segments(node: Node, tries: list[Attempt], scheduled: float) -> list[Segment]:
    """Draw a step: its attempts, and the gaps in front of and between them."""
    segments: list[Segment] = []
    at = scheduled
    for attempt in tries:
        if attempt.began - at > NOTICEABLE:
            why = "waiting for a worker" if not segments else "waiting to try again"
            segments.append(Segment(at, attempt.began, "gap", why))
        state = "failed" if attempt.error else "done" if attempt.ended else "running"
        text = f"Try {attempt.number} on {attempt.worker}" + (f": {attempt.error}" if attempt.error else "")
        segments.append(Segment(attempt.began, attempt.ended, state, text))
        at = attempt.ended or at
    ended = seconds(node.ended)
    if not tries or (ended is None and tries[-1].ended is not None):
        segments.append(Segment(at, ended, "gap", "waiting to try again" if tries else "waiting for a worker"))
    return segments


def rows(
    nodes: list[Node],
    seen: dict[str, dict[int, Attempt]],
    stuck: list[Stuck],
    killed: dict[str, float],
    source: Source,
) -> list[Row]:
    """Make the chart's rows.

    Args:
        nodes: The run's steps, waits and decisions, from ``timeline``.
        seen: The attempts that were observed, by step id and number.
        stuck: When the workflow's code was failing.
        killed: When workers were killed, by name.
        source: The workflow's source, to find the line of each step.

    Returns:
        The rows, in the order they began.
    """
    found: list[Row] = []
    used: dict[str, int] = {}
    for node in nodes:
        began = seconds(node.started)
        if began is None or node.kind in ("start", "input", "end"):
            continue
        if node.step:
            tries = _tries(node, seen.get(node.step_id, {}), killed)
            row = Row(node.label, node.state, _step_segments(node, tries, began), node.attempt)
            row.error = next((one.error for one in reversed(tries) if one.error), "") if row.ended is None else ""
        else:
            state = "person" if node.kind == "decision" else "wait"
            row = Row(node.label, node.state, [Segment(began, seconds(node.ended), state, node.detail)])
        name = node.step or {"decision": PERSON, "wait": SLEEP}.get(node.kind, "")
        spans = source.steps.get(name, [])
        if spans:
            row.lines = spans[min(used.get(name, 0), len(spans) - 1)]
            used[name] = used.get(name, 0) + 1
        found.append(row)
    for time in stuck:
        segment = Segment(time.began, time.ended, "stuck", time.message)
        label = "Code does not match" if time.message == NO_MATCH else "Bug in the code"
        found.append(Row(label, "stuck" if time.ended is None else "repaired", [segment]))
    return sorted(found, key=lambda row: row.began)


# ------------------------------------------------------------------------------------------------ sums


def _covered(times: list[tuple[float, float]]) -> float:
    """Add up times. What two of them share, such as steps that run side by side, counts once."""
    total, until = 0.0, 0.0
    for began, ended in sorted(times):
        total += max(0.0, ended - max(began, until))
        until = max(until, ended)
    return total


def figures(chart: list[Row], began: float, ended: float) -> dict[str, float]:
    """Add up where the time went.

    Args:
        chart: The rows.
        began: When the run began.
        ended: When it ended, or now.

    Returns:
        The seconds in all, at work, waiting for a person, waiting for a timer, and the rest: failures, retries and
        gaps. ``tries`` is the number of attempts beyond the first ones.
    """
    segments = [segment for row in chart for segment in row.segments]
    total = max(0.0, ended - began)
    work, person, timer = (
        _covered([(one.began, one.ended or ended) for one in segments if one.state in states])
        for states in (("done", "running"), ("person",), ("wait",))
    )
    return {
        "total": total,
        "work": min(work, total),
        "person": min(person, total),
        "timer": min(timer, total),
        "rest": max(0.0, total - work - person - timer),
        "tries": sum(row.tries - 1 for row in chart),
    }


def as_dicts(chart: list[Row]) -> list[dict[str, Any]]:
    """Convert the rows to plain data for JSON.

    Args:
        chart: The rows.

    Returns:
        One dictionary for each row.
    """
    return [asdict(row) for row in chart]
