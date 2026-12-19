"""Read back what Temporal stored while the agent answered a post: each model call, each tool, each wait for a person.

A post is one workflow, ``PostWorkflow``, so its history is all about it. Each ``call_model`` activity has the model's
answer and how long it took, each tool's activity what came back, and the next model call's input the tools' results
as the model got them, a person's refusal included. The context itself is kept in ``blobs.py``; the history has the
reference, and ``turns`` reads it back.

Every value is read through the client's converter, its codec included, so an encrypted history reads the same.

A finished post cannot change any more, so it is read once and kept.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from typing import Any

from temporalio.api.common.v1 import Payload
from temporalio.api.history.v1 import HistoryEvent
from temporalio.client import Client

from . import blobs
from .actions import ANSWER, action_of, plain
from .shared import ModelCall, ModelReply, ModelRequest, Post, ToolCall, ToolRequest, ToolUse

PERSON = "deadline for: "
"""How ``blocks.human.HumanTask`` labels the timer of a person's decision."""

MODEL = "call_model"
"""The activity of one model call. Every other activity of a post is a tool."""

MOST_KEPT = 200
"""How many finished posts are kept in memory."""

CLOSED = (
    "workflow_execution_completed_event_attributes",
    "workflow_execution_failed_event_attributes",
    "workflow_execution_canceled_event_attributes",
    "workflow_execution_terminated_event_attributes",
    "workflow_execution_timed_out_event_attributes",
    "workflow_execution_continued_as_new_event_attributes",
)
"""The events that end a workflow."""


@dataclass
class Activity:
    """One activity of a post: a model call or a tool. Times are Unix seconds."""

    label: str
    name: str
    scheduled: float
    started: float | None = None
    ended: float | None = None
    attempts: int = 1
    asked: ModelRequest | ToolRequest | None = None
    """Its input."""
    reply: ModelReply | None = None
    """What a model call answered."""
    used: ToolUse | None = None
    """What a tool gave."""
    failure: str = ""
    """Why it failed, when it did."""


@dataclass
class Wait:
    """A time during which a person had to decide."""

    began: float
    ended: float | None = None


@dataclass
class PostRecord:
    """Everything Temporal has about one post."""

    workflow_id: str
    number: int
    text: str = ""
    began: float = 0.0
    ended: float | None = None
    activities: list[Activity] = field(default_factory=list)
    waits: list[Wait] = field(default_factory=list)
    model: str = ""
    status: str = "running"
    """running, completed, failed, canceled, terminated or timed_out."""

    @property
    def calls(self) -> list[ModelCall]:
        """Every call of the model that finished, in order."""
        return [activity.reply.call for activity in self.activities if activity.reply and activity.reply.call]

    @property
    def tools(self) -> list[ToolUse]:
        """Every tool the model used, as the model got its result, a person's refusal included, in order.

        The results that a later model call was given are the ones it read. A tool after the last model call has its
        own activity's result.
        """
        asked = [activity.asked for activity in self.activities if isinstance(activity.asked, ModelRequest)]
        given = [result for request in asked for result in request.results]
        last = max((place for place, activity in enumerate(self.activities) if activity.name == MODEL), default=-1)
        after = [activity.used for activity in self.activities[last + 1 :] if activity.used]
        return given + after


@dataclass
class Said:
    """What a model answered to one input: text, tools it wants to use, or both."""

    text: str = ""
    tools: list[ToolCall] = field(default_factory=list)

    @property
    def action(self) -> str:
        """What it chose to do."""
        return " and ".join(action_of(*plain(tool.name, tool.arguments)) for tool in self.tools) or ANSWER

    @property
    def shown(self) -> str:
        """The choice in one line."""
        return "; ".join(plain(tool.name, tool.arguments)[1] for tool in self.tools) or self.text

    @property
    def full(self) -> str:
        """The choice with all it was given, to compare or to judge."""
        return "\n".join(f"{tool.name} {_sorted(tool.arguments)}" for tool in self.tools) or self.text


@dataclass
class Turn:
    """One call of the model as it was: its whole input, and what the model chose."""

    number: int
    request: dict[str, Any]
    said: Said
    call: ModelCall | None = None


async def read_post(client: Client, workflow_id: str, number: int) -> PostRecord:
    """Read one post from its workflow's history.

    Args:
        client: The connection to Temporal.
        workflow_id: The post's workflow, ``post-<chat>-<number>``.
        number: The post's number.

    Returns:
        The post. One that is still being answered has an open end.
    """
    if kept := _kept.get((workflow_id, number)):
        return kept
    reader = _Reader(client, PostRecord(workflow_id, number))
    async for event in client.get_workflow_handle(workflow_id).fetch_history_events():
        await reader.take(event)
    if reader.post.ended:
        while len(_kept) >= MOST_KEPT:
            _kept.pop(next(iter(_kept)))
        _kept[workflow_id, number] = reader.post
    return reader.post


def turns(post: PostRecord) -> list[Turn]:
    """List the model calls of a post, each with the exact request it sent, read back from ``blobs.py``.

    Args:
        post: The post.

    Returns:
        The turns, oldest first. A call whose request is no longer kept is left out.
    """
    found: list[Turn] = []
    for activity in post.activities:
        reply = activity.reply
        if not reply or not reply.sent:
            continue
        try:
            request = blobs.get_json(reply.sent)
        except (blobs.BlobError, ValueError):
            continue
        tools = [ToolCall(tool.name, blobs.whole(tool.arguments, tool.full), tool.id) for tool in reply.tools]
        found.append(Turn(len(found) + 1, request, Said(reply.text, tools), reply.call))
    return found


def as_step(activity: Activity) -> dict[str, Any]:
    """Convert an activity to plain data for the pages: how it went, and what it returned.

    Args:
        activity: The activity.

    Returns:
        The activity. A model call has its answer, the tools it asks for and its tokens; a tool its result.
    """
    facts: dict[str, Any] = {
        "label": activity.label,
        "activity": activity.name,
        "attempts": activity.attempts,
        "done": activity.ended is not None,
        "failure": activity.failure,
    }
    if reply := activity.reply:
        call = reply.call
        facts |= {
            "kind": "model",
            "response": reply.text,
            "thinking": reply.thinking,
            "tools": [
                dict(zip(("name", "input"), plain(tool.name, tool.arguments), strict=True)) for tool in reply.tools
            ],
            "model": call.model if call else "",
            "tokens_in": call.tokens_in if call else 0,
            "tokens_out": call.tokens_out if call else 0,
        }
    elif used := activity.used:
        facts |= {"kind": "tool", **asdict(used)}
    else:
        facts["kind"] = "model" if activity.name == MODEL else "tool"
    return facts


_kept: dict[tuple[str, int], PostRecord] = {}
"""Finished posts, by workflow and number."""


class _Reader:
    """Folds a post's history into one ``PostRecord``."""

    def __init__(self, client: Client, post: PostRecord) -> None:
        """Start with an empty post.

        Args:
            client: Knows how Temporal's payloads were written.
            post: The post to fill in.
        """
        self._client, self.post = client, post
        self._scheduled: dict[int, Activity] = {}
        self._waits: dict[int, Wait] = {}

    async def take(self, event: HistoryEvent) -> None:
        """Take the next event.

        Args:
            event: The event.
        """
        at = event.event_time.ToMicroseconds() / 1e6
        if event.HasField("workflow_execution_started_event_attributes"):
            started = event.workflow_execution_started_event_attributes
            post: Post = await self._read(started.input.payloads[0], Post)
            self.post.text, self.post.model, self.post.began = post.text, post.model, at
        elif event.HasField("activity_task_scheduled_event_attributes"):
            scheduled = event.activity_task_scheduled_event_attributes
            name = scheduled.activity_type.name
            kind = ModelRequest if name == MODEL else ToolRequest
            activity = Activity(await self._summary(event), name, at)
            activity.asked = await self._read(scheduled.input.payloads[0], kind)
            self._scheduled[event.event_id] = activity
            self.post.activities.append(activity)
        elif event.HasField("timer_started_event_attributes"):
            if (await self._summary(event)).startswith(PERSON):
                self._waits[event.event_id] = Wait(at)
                self.post.waits.append(self._waits[event.event_id])
        elif event.HasField("timer_fired_event_attributes"):
            self._decided(event.timer_fired_event_attributes.started_event_id, at)
        elif event.HasField("timer_canceled_event_attributes"):
            self._decided(event.timer_canceled_event_attributes.started_event_id, at)
        elif (closed := event.WhichOneof("attributes")) in CLOSED:
            self._end(str(closed), at)
        else:
            await self._follow(event, at)

    def _end(self, closed: str, at: float) -> None:
        """End the post, with whatever was open in it."""
        self.post.ended = at
        self.post.status = closed.removeprefix("workflow_execution_").removesuffix("_event_attributes")
        for activity in self.post.activities:
            activity.ended = activity.ended or at
        for wait in self.post.waits:
            wait.ended = wait.ended or at

    async def _follow(self, event: HistoryEvent, at: float) -> None:
        """Follow an activity to its end."""
        if event.HasField("activity_task_started_event_attributes"):
            started = event.activity_task_started_event_attributes
            if activity := self._scheduled.get(started.scheduled_event_id):
                activity.started, activity.attempts = at, started.attempt
        elif event.HasField("activity_task_completed_event_attributes"):
            completed = event.activity_task_completed_event_attributes
            if activity := self._scheduled.get(completed.scheduled_event_id):
                activity.ended = at
                if activity.name == MODEL:
                    activity.reply = await self._read(completed.result.payloads[0], ModelReply)
                else:
                    activity.used = await self._read(completed.result.payloads[0], ToolUse)
        elif event.HasField("activity_task_failed_event_attributes"):
            failed = event.activity_task_failed_event_attributes
            if activity := self._scheduled.get(failed.scheduled_event_id):
                activity.ended = at
                activity.failure = failed.failure.message
        elif event.HasField("activity_task_timed_out_event_attributes"):
            timed_out = event.activity_task_timed_out_event_attributes
            if activity := self._scheduled.get(timed_out.scheduled_event_id):
                activity.ended = at
                activity.failure = timed_out.failure.message or "it timed out"
        elif event.HasField("activity_task_canceled_event_attributes"):
            canceled = event.activity_task_canceled_event_attributes
            if activity := self._scheduled.get(canceled.scheduled_event_id):
                activity.ended = at
                activity.failure = "cancelled"

    def _decided(self, started_event_id: int, at: float) -> None:
        """End a wait for a person."""
        if wait := self._waits.get(started_event_id):
            wait.ended = at

    async def _summary(self, event: HistoryEvent) -> str:
        """Read the label that the workflow gave a step or a timer."""
        if not event.user_metadata.summary.data:
            return ""
        return str(await self._read(event.user_metadata.summary, str) or "")

    async def _read(self, payload: Payload, kind: type) -> Any:
        """Decode a stored value as the client's converter wrote it: through its codec first, if it has one.

        Args:
            payload: The value, as Temporal stores it.
            kind: The type it had.

        Returns:
            The value.
        """
        [value] = await self._client.data_converter.decode([payload], [kind])
        return value


def _sorted(arguments: str) -> str:
    """Write a tool's arguments so that two calls that mean the same are the same text."""
    try:
        given = json.loads(arguments)
    except ValueError:
        return arguments
    return json.dumps(given, sort_keys=True)


__all__ = [
    "Activity",
    "PostRecord",
    "Said",
    "ToolCall",
    "Turn",
    "Wait",
    "as_step",
    "read_post",
    "turns",
]
