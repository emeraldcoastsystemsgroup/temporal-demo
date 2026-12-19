"""Read back what Temporal stored while the agent answered a post: each step, each wait, and each turn's input.

Nothing here asks the harness. A finished post cannot change any more, so it is read once and kept.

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

from .actions import ANSWER, action_of, plain
from .shared import Ask, ModelCall, Outcome, Post, Step, ToolUse

PERSON = "deadline for: "
"""How ``blocks.human.HumanTask`` labels the timer of a person's decision."""

STOP = "stop_agent"
"""The activity that follows when a person stops a post (``activities.stop_agent``). It answers nothing."""

MOST_KEPT = 200
"""How many finished posts are kept in memory."""


@dataclass
class Activity:
    """One activity of a post: one turn from inside, the whole post from outside. Times are Unix seconds."""

    label: str
    name: str
    scheduled: float
    started: float | None = None
    ended: float | None = None
    attempts: int = 1
    outcome: Outcome | None = None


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
    harness: str = ""

    @property
    def calls(self) -> list[ModelCall]:
        """Every call of the model, once. The step before a person's decision and the one after it report the same."""
        outcomes = [activity.outcome for activity in self.activities if activity.outcome]
        return list({call.began: call for outcome in outcomes for call in outcome.calls}.values())

    @property
    def tools(self) -> list[ToolUse]:
        """Every tool the model used, once, as the last step that reports it has it."""
        outcomes = [activity.outcome for activity in self.activities if activity.outcome]
        used = [tool for outcome in outcomes for tool in outcome.tools if outcome.status != "asks"]
        waiting = outcomes[-1].tools if outcomes and outcomes[-1].status == "asks" else []
        return used + waiting


@dataclass
class ToolCall:
    """A tool the model asked for, with everything it was given."""

    name: str
    arguments: str

    @property
    def action(self) -> str:
        """The action this call stands for."""
        return action_of(*plain(self.name, self.arguments))

    @property
    def shown(self) -> str:
        """Its input as the pages show it: the command, the file's name, or all of it."""
        return plain(self.name, self.arguments)[1]


@dataclass
class Said:
    """What a model answered to one input: text, tools it wants to use, or both."""

    text: str = ""
    tools: list[ToolCall] = field(default_factory=list)

    @property
    def action(self) -> str:
        """What it chose to do."""
        return " and ".join(tool.action for tool in self.tools) or ANSWER

    @property
    def shown(self) -> str:
        """The choice in one line."""
        return "; ".join(tool.shown for tool in self.tools) or self.text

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
        workflow_id: The workflow's id: the post's own from inside, the conversation's from outside.
        number: The post's number. From outside, the workflow holds several.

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
    """Take a post apart into the turns it was made of, each with the exact input the model had.

    Every turn's context is the one before it with something added, so the last one holds them all: cut it off before
    each of the model's own messages. That is why a whole post needs only one stored context.

    Args:
        post: The post.

    Returns:
        The turns, oldest first. Without a stored context there are none.
    """
    outcomes = [activity.outcome for activity in post.activities if activity.outcome and activity.outcome.context]
    if not outcomes:
        return []
    last = json.loads(outcomes[-1].context)
    messages = last["messages"]
    asked = max((place for place, message in enumerate(messages) if message["role"] == "user"), default=-1)
    answered = [place for place in range(asked + 1, len(messages)) if messages[place]["role"] == "assistant"]
    said = [_said(messages[place]) for place in answered]
    if outcomes[-1].status == "done":
        answered.append(len(messages))
        said.append(Said(outcomes[-1].response))
    calls = post.calls if len(post.calls) == len(said) else [None] * len(said)
    return [
        Turn(number, {**last, "messages": messages[:place]}, choice, call)
        for number, (place, choice, call) in enumerate(zip(answered, said, calls, strict=True), start=1)
    ]


def as_step(activity: Activity) -> dict[str, Any]:
    """Convert an activity to plain data for the pages: how it went, and everything it returned.

    Args:
        activity: The activity.

    Returns:
        The activity.
    """
    facts = {"label": activity.label, "activity": activity.name, "attempts": activity.attempts}
    return facts | (asdict(activity.outcome) if activity.outcome else {})


_kept: dict[tuple[str, int], PostRecord] = {}
"""Finished posts, by workflow and number."""


class _Reader:
    """Folds a history's events into one post, leaving out the events of the conversation's other posts."""

    def __init__(self, client: Client, post: PostRecord) -> None:
        """Start with an empty post.

        Args:
            client: Knows how Temporal's payloads were written.
            post: The post to fill in.
        """
        self._client, self.post = client, post
        self._current = 0  # the post that the events are about now
        self._scheduled: dict[int, Activity] = {}
        self._waits: dict[int, Wait] = {}

    async def take(self, event: HistoryEvent) -> None:
        """Take the next event.

        Args:
            event: The event.
        """
        at = event.event_time.ToMicroseconds() / 1e6
        if event.HasField("workflow_execution_started_event_attributes"):
            first = event.workflow_execution_started_event_attributes
            if first.workflow_type.name == "PostWorkflow":
                self._begin(await self._read(first.input.payloads[0], Post), at)
        elif event.HasField("activity_task_scheduled_event_attributes"):
            await self._schedule(event, at)
        elif event.HasField("timer_started_event_attributes"):
            if self._current == self.post.number and (await self._summary(event)).startswith(PERSON):
                self._waits[event.event_id] = Wait(at)
                self.post.waits.append(self._waits[event.event_id])
        elif event.HasField("timer_fired_event_attributes"):
            self._decided(event.timer_fired_event_attributes.started_event_id, at)
        elif event.HasField("timer_canceled_event_attributes"):
            self._decided(event.timer_canceled_event_attributes.started_event_id, at)
        else:
            await self._follow(event, at)

    def _begin(self, post: Post, at: float) -> None:
        """Note which post the events are about from here on."""
        self._current = post.number
        if post.number == self.post.number:
            self.post.text, self.post.harness, self.post.began = post.text, post.harness, self.post.began or at

    async def _schedule(self, event: HistoryEvent, at: float) -> None:
        """Add an activity. From outside, the first one of a post is also the post's beginning."""
        scheduled = event.activity_task_scheduled_event_attributes
        if scheduled.activity_type.name == STOP:
            self._stop(await self._read(scheduled.input.payloads[0], Post), at)
            return
        step: Step = await self._read(scheduled.input.payloads[0], Step)
        self._begin(step.post, at)
        if step.post.number == self.post.number:
            activity = Activity(await self._summary(event), scheduled.activity_type.name, at)
            self._scheduled[event.event_id] = activity
            self.post.activities.append(activity)

    def _stop(self, post: Post, at: float) -> None:
        """End a post that a person stopped, with whatever was open in it."""
        if post.number == self.post.number:
            self.post.ended = at
            for activity in self.post.activities:
                activity.ended = activity.ended or at
            for wait in self.post.waits:
                wait.ended = wait.ended or at

    async def _follow(self, event: HistoryEvent, at: float) -> None:
        """Follow an activity to its end, and the post to its."""
        if event.HasField("activity_task_started_event_attributes"):
            started = event.activity_task_started_event_attributes
            if activity := self._scheduled.get(started.scheduled_event_id):
                activity.started, activity.attempts = at, started.attempt
        elif event.HasField("activity_task_completed_event_attributes"):
            completed = event.activity_task_completed_event_attributes
            if activity := self._scheduled.get(completed.scheduled_event_id):
                activity.ended = at
                activity.outcome = await self._read(completed.result.payloads[0], Outcome)
                if activity.outcome and activity.outcome.status == "done":
                    self.post.ended = at
        elif event.HasField("activity_task_failed_event_attributes"):
            failed = event.activity_task_failed_event_attributes
            if activity := self._scheduled.get(failed.scheduled_event_id):
                activity.ended = self.post.ended = at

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


def _said(message: dict[str, Any]) -> Said:
    """Read the model's own message, as the next request repeats it."""
    content = message.get("content") or ""
    if isinstance(content, list):
        content = "\n".join(part.get("text", "") for part in content)
    calls = [call["function"] for call in message.get("tool_calls") or []]
    return Said(content.strip(), [ToolCall(call["name"], call["arguments"]) for call in calls])


def _sorted(arguments: str) -> str:
    """Write a tool's arguments so that two calls that mean the same are the same text. The description is left out."""
    try:
        given = json.loads(arguments)
    except ValueError:
        return arguments
    if isinstance(given, dict):
        given.pop("description", None)
    return json.dumps(given, sort_keys=True)


__all__ = ["Activity", "Ask", "PostRecord", "Said", "ToolCall", "Turn", "Wait", "as_step", "read_post", "turns"]
