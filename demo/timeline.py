"""Turn any workflow's event history into a short list of nodes one generic screen can draw.

``summarise()`` shortens each history event; ``timeline()`` folds the events into steps, loops, branches, waits,
decisions, child processes and the outcome. Both are pure functions over the history. They rely on two conventions,
both optional:

* a step's summary (``blocks.policy.step_options(..., summary=...)``) labels it, and its first word may say what kind
  of step it is (``STEP_KINDS``);
* a workflow built on ``blocks.human.HumanTask`` answers the ``awaiting`` query, and its decision timer's summary
  starts with ``deadline for:``, which turns that wait into a decision node with buttons.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import base64
import json
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC
from typing import Any

from google.protobuf.timestamp_pb2 import Timestamp
from temporalio.api.common.v1 import Payload
from temporalio.api.enums.v1 import EventType
from temporalio.api.history.v1 import HistoryEvent

from blocks.codec import ENCODING

DECISION_PREFIX = "deadline for: "
"""How ``HumanTask`` labels the timer of a decision; see the module docstring."""

STEP_KINDS = {"Loop:": "loop", "Branch:": "branch", "Agentic turn ": "turn", "Post ": "post"}
"""How a step's summary starts when it says what kind of step it is. The last two are followed by a number."""


def _kind(label: str) -> str:
    """Find the kind of step that a summary describes."""
    for start, kind in STEP_KINDS.items():
        rest = label.removeprefix(start)
        if rest != label and (start.endswith(":") or rest[:1].isdigit()):
            return kind
    return "step"


CHILDREN_SHOWN = 12
"""Above this many child processes, the timeline shows one line that counts them."""

END_EVENTS = {
    "WorkflowExecutionCompleted": ("Completed", "done"),
    "WorkflowExecutionFailed": ("Failed", "failed"),
    "WorkflowExecutionTerminated": ("Terminated", "failed"),
    "WorkflowExecutionCanceled": ("Canceled", "canceled"),
    "WorkflowExecutionTimedOut": ("Timed out", "timed_out"),
    "WorkflowExecutionContinuedAsNew": ("Continued as new", "done"),
}
"""The events that close a workflow: the outcome's label and its node state."""

CHILD_ENDS = {
    "ChildWorkflowExecutionCompleted": "done",
    "ChildWorkflowExecutionFailed": "failed",
    "ChildWorkflowExecutionCanceled": "canceled",
    "ChildWorkflowExecutionTimedOut": "timed_out",
    "ChildWorkflowExecutionTerminated": "failed",
}

STEP_ENDS = {
    "ActivityTaskCompleted": "done",
    "ActivityTaskFailed": "failed",
    "ActivityTaskTimedOut": "timed_out",
    "ActivityTaskCanceled": "canceled",
}


@dataclass
class Event:
    """One event of a workflow's history, summarised for people."""

    id: int
    time: str | None
    type: str
    detail: str = ""
    summary: str = ""
    data: Any = None
    ref: int = 0
    """The event this one belongs to: the step's scheduled event, the timer's or the child's started event."""
    attempt: int = 0
    worker: str = ""
    link: str = ""
    """The child workflow's id, for events about a child."""


@dataclass
class Node:
    """One box on the watch screen.

    ``kind`` is start, step, loop, branch, turn, post, wait, decision, input, child or end. ``state`` is done,
    running, retrying, waiting, failed, canceled or timed_out. ``link`` is the workflow a child node opens.
    For a step, ``step`` is the activity's name, ``step_id`` the id Temporal gave it, and ``began`` when the attempt
    that is counted last was picked up by a worker.
    """

    kind: str
    label: str
    state: str
    detail: str = ""
    attempt: int = 1
    worker: str = ""
    started: str | None = None
    ended: str | None = None
    data: Any = None
    link: str = ""
    options: list[str] = field(default_factory=list)
    step: str = ""
    step_id: str = ""
    began: str | None = None


# ------------------------------------------------------------------------------------------------ payloads

Opener = Callable[[Payload], Payload]
"""Decrypts a payload, or returns it as it is."""


def timestamp(value: Timestamp | None) -> str | None:
    """Convert a protobuf Timestamp.

    Args:
        value: The time, or None.

    Returns:
        The time as an ISO string, or None when it is unset.
    """
    if value is None or (value.seconds == 0 and value.nanos == 0):
        return None
    return value.ToDatetime(tzinfo=UTC).isoformat()


def is_encrypted(payload: Payload) -> bool:
    """Check whether a payload can only be read with a key.

    Args:
        payload: The payload.

    Returns:
        True when it is encrypted.
    """
    return payload.metadata.get("encoding", b"") == ENCODING


def decode_one(payload: Payload) -> Any:
    """Decode one payload; one that is encrypted or not JSON is described rather than shown.

    Args:
        payload: The payload.

    Returns:
        The value, or a description of it.
    """
    encoding = payload.metadata.get("encoding", b"").decode()
    if encoding == "binary/null":
        return None
    if encoding.startswith("json"):
        return json.loads(payload.data)
    if is_encrypted(payload):
        return f"encrypted, {len(payload.data)} bytes: {base64.b64encode(payload.data[:42]).decode()}…"
    return f"<{encoding or 'binary'} payload, {len(payload.data)} bytes>"


def decode(payloads: Any, opener: Opener | None = None) -> Any:
    """Decode payloads to Python values.

    Args:
        payloads: The payloads, as a history event holds them.
        opener: Decrypts a payload. Without one, encrypted values are described, not shown.

    Returns:
        One value, a list of several, or None when there is none.
    """
    values = [decode_one(opener(payload) if opener else payload) for payload in getattr(payloads, "payloads", [])]
    if not values:
        return None
    return values[0] if len(values) == 1 else values


# ------------------------------------------------------------------------------------------------ events


def _type_name(event: HistoryEvent) -> str:
    """Name an event's type as the Web UI does.

    Args:
        event: The event.

    Returns:
        The name, such as ``ActivityTaskScheduled``.
    """
    raw = EventType.Name(event.event_type).removeprefix("EVENT_TYPE_")
    return "".join(part.capitalize() for part in raw.split("_"))


def summarise(event: HistoryEvent, names: dict[int, str], opener: Opener | None = None) -> Event:
    """Turn one history event into an Event with a short detail and the summary it was given, if any.

    ``names`` maps the events that start something to what they started, filled in as they go by, so later events
    can say which step or child they belong to. ``opener`` decrypts payloads, for a reader who has the key.

    Args:
        event: The event.
        names: The steps seen so far, by the number of the event that scheduled them. New ones are added.
        opener: Decrypts a payload. Without one, encrypted values are described, not shown.

    Returns:
        The event, ready for the page.
    """
    item = Event(id=event.event_id, time=timestamp(event.event_time), type=_type_name(event))
    if event.HasField("user_metadata") and event.user_metadata.HasField("summary"):
        summary = opener(event.user_metadata.summary) if opener else event.user_metadata.summary
        item.summary = "" if is_encrypted(summary) else str(decode_one(summary))
    attributes = event.WhichOneof("attributes")
    if attributes:
        _fill(item, getattr(event, attributes), names, opener)
    return item


def _fill(item: Event, attributes: Any, names: dict[int, str], opener: Opener | None) -> None:
    """Copy the useful attributes of one event into ``item``."""
    kind = item.type
    if kind.startswith("ActivityTask"):
        _fill_step(item, attributes, names, opener)
    elif "ChildWorkflowExecution" in kind:
        _fill_child(item, attributes, names, opener)
    elif kind == "TimerStarted":
        item.detail = f"{attributes.start_to_fire_timeout.ToTimedelta().total_seconds():g} s"
    elif kind in ("TimerFired", "TimerCanceled"):
        item.ref = attributes.started_event_id
    elif kind == "WorkflowExecutionSignaled":
        item.detail, item.data = attributes.signal_name, decode(attributes.input, opener)
    elif kind == "WorkflowExecutionUpdateAccepted":
        item.detail = attributes.accepted_request.input.name
        item.data = decode(attributes.accepted_request.input.args, opener)
    elif kind == "WorkflowExecutionUpdateCompleted":
        done = attributes.outcome.HasField("success")
        item.data = decode(attributes.outcome.success, opener) if done else attributes.outcome.failure.message
    elif kind == "WorkflowExecutionStarted":
        item.detail, item.data = attributes.workflow_type.name, decode(attributes.input, opener)
    elif kind == "WorkflowExecutionCompleted":
        item.data = decode(attributes.result, opener)
    elif kind in END_EVENTS:
        item.detail = getattr(getattr(attributes, "failure", None), "message", "") or getattr(attributes, "reason", "")


def _fill_step(item: Event, attributes: Any, names: dict[int, str], opener: Opener | None) -> None:
    """Fill in the events of one activity."""
    if item.type == "ActivityTaskScheduled":
        names[item.id] = item.detail = attributes.activity_type.name
        return
    item.ref = attributes.scheduled_event_id
    item.detail = names.get(attributes.scheduled_event_id, "?")
    if item.type == "ActivityTaskStarted":
        item.attempt, item.worker = attributes.attempt, attributes.identity
    elif item.type == "ActivityTaskCompleted":
        item.data = decode(attributes.result, opener)
    elif hasattr(attributes, "failure"):
        item.detail += f": {attributes.failure.message}"


def _fill_child(item: Event, attributes: Any, names: dict[int, str], opener: Opener | None) -> None:
    """Fill in the events of one child workflow."""
    if item.type == "StartChildWorkflowExecutionInitiated":
        item.link = attributes.workflow_id
        names[item.id] = item.detail = attributes.workflow_type.name
        return
    item.ref = attributes.initiated_event_id
    item.detail = names.get(attributes.initiated_event_id, "?")
    if item.type == "ChildWorkflowExecutionCompleted":
        item.data = decode(attributes.result, opener)
    elif item.type == "ChildWorkflowExecutionFailed":
        item.detail += f": {attributes.failure.message}"


# ------------------------------------------------------------------------------------------------ nodes


def _step_node(event: Event, live: dict[str, Any] | None) -> Node:
    """Make a node for a scheduled step, with its live state if it is still in progress."""
    label = event.summary or event.detail
    node = Node(_kind(label), label, "waiting", started=event.time, step=event.detail)
    if live:
        node.attempt, node.worker = live["attempt"], live["worker"].split("@")[0]
        if live["attempt"] > 1 or live["last_failure"]:
            node.state = "retrying"
        elif live["state"] == "started":
            node.state = "running"
        if live["last_failure"]:
            node.detail = f"last error: {live['last_failure']}"
    return node


def _timer_node(event: Event) -> Node:
    """Make a node for a timer: a decision's deadline (from ``HumanTask``) or a plain wait."""
    if event.summary.startswith(DECISION_PREFIX):
        question = event.summary.removeprefix(DECISION_PREFIX)
        return Node("decision", question, "waiting", f"limit {event.detail}", started=event.time)
    return Node("wait", event.summary or f"Wait {event.detail}", "waiting", f"timer {event.detail}", started=event.time)


def _input_node(event: Event) -> Node:
    """Make a node for something that arrived from outside."""
    if event.type == "WorkflowExecutionSignaled":
        return Node("input", f"Signal: {event.detail}", "done", started=event.time)
    if event.detail == "decide":
        return Node("input", f"Decision: {event.data}", "done", started=event.time)
    return Node("input", f"Update: {event.detail}", "done", started=event.time, data=event.data)


def _open(event: Event, live: dict[str, Any] | None) -> Node | None:
    """Make the node that an event opens, if it opens one."""
    match event.type:
        case "WorkflowExecutionStarted":
            return Node("start", f"Started {event.detail}", "done", started=event.time, data=event.data)
        case "ActivityTaskScheduled":
            return _step_node(event, live)
        case "TimerStarted":
            return _timer_node(event)
        case "StartChildWorkflowExecutionInitiated":
            return Node("child", event.summary or event.detail, "waiting", started=event.time, link=event.link)
        case "WorkflowExecutionSignaled" | "WorkflowExecutionUpdateAccepted":
            return _input_node(event)
        case kind if kind in END_EVENTS:
            label, state = END_EVENTS[kind]
            return Node("end", label, state, detail=event.detail, started=event.time, data=event.data)
    return None


def _advance(node: Node, event: Event) -> None:
    """Apply a later event of the same step, timer or child to its node."""
    kind = event.type
    if kind == "ActivityTaskStarted":
        node.attempt, node.worker, node.began = event.attempt, event.worker.split("@")[0], event.time
    elif kind == "ChildWorkflowExecutionStarted":
        node.state = "running"
    elif state := STEP_ENDS.get(kind) or CHILD_ENDS.get(kind):
        node.state, node.ended, node.data = state, event.time, event.data
    elif kind in ("TimerFired", "TimerCanceled"):
        node.ended = event.time
        fired = kind == "TimerFired"
        if node.kind == "decision":  # a decision cancels its own deadline
            node.state = "timed_out" if fired else "done"
        else:
            node.state = "done" if fired else "canceled"


def _count_children(nodes: list[Node]) -> list[Node]:
    """Replace a crowd of child nodes with one that counts them."""
    children = [node for node in nodes if node.kind == "child"]
    if len(children) <= CHILDREN_SHOWN:
        return nodes
    counts = Counter(child.state for child in children)
    still_open = counts["waiting"] + counts["running"]
    crowd = Node(
        "child",
        f"{len(children)} child processes ({children[0].label})",
        "running" if still_open else "done",
        ", ".join(f"{count} {state}" for state, count in counts.items()),
        started=children[0].started,
        ended=None if still_open else max(child.ended or "" for child in children),
    )
    first = nodes.index(children[0])
    return [*nodes[:first], crowd, *(node for node in nodes[first:] if node.kind != "child")]


def timeline(
    events: list[Event], raw: list[HistoryEvent], pending: dict[str, dict[str, Any]], awaiting: dict[str, Any] | None
) -> list[Node]:
    """Fold a workflow's history into the nodes the watch screen draws, in the order they happened.

    Args:
        events: The events, from ``summarise``.
        raw: The same events as Temporal returned them.
        pending: The steps in progress, by activity id.
        awaiting: The question that waits for a person, if any.

    Returns:
        The nodes, in order.
    """
    activity_ids = {
        event.event_id: event.activity_task_scheduled_event_attributes.activity_id
        for event in raw
        if event.event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED
    }
    nodes: list[Node] = []
    opened_by: dict[int, Node] = {}
    for event in events:
        if known := opened_by.get(event.ref):
            _advance(known, event)
        elif node := _open(event, pending.get(activity_ids.get(event.id, ""))):
            node.step_id = activity_ids.get(event.id, "")
            opened_by[event.id] = node
            nodes.append(node)
    if awaiting:
        for node in reversed(nodes):
            if node.kind == "decision" and node.state == "waiting":
                node.label, node.options = awaiting["question"], list(awaiting["options"])
                break
    return _count_children(nodes)
