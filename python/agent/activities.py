"""The two activities: one agentic turn (from inside), and one whole post (from outside). A third stops a post.

Both ask the harness for a piece of work, wait while it is done, and return what the model was sent and what it
wrote. The harness is a separate process, so a worker that dies here loses nothing: the next attempt asks for the
same piece of work by name, and joins it or gets its result.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

import httpx
from temporalio import activity
from temporalio.converter import DataConverter
from temporalio.exceptions import ApplicationError

from blocks.work import heartbeats

from .actions import plain
from .client import Harness, connect_to
from .shared import INSIDE, Ask, ModelCall, Outcome, Post, Step, ToolUse

MAX_TOOL_TEXT = 4000
"""How much of a tool's input and output an ``Outcome`` carries. The next turn's context has all of it."""

MOST_STORED = 2 * 1024 * 1024
"""The largest value Temporal stores: an activity's result above it is refused, and trying again does not shrink it.

It is the Temporal Service's default limit for one value (https://docs.temporal.io/self-hosted-guide/defaults).
"""


@activity.defn
async def agentic_turn(step: Step) -> Outcome:
    """Carry out one turn of the agent: one model call and the tools it asked for.

    Args:
        step: The post, the turn's number and a person's answers.

    Returns:
        What the turn gave, and whether the agent wants another one.
    """
    return await _ask_harness(step, f"{step.post.id}, turn {step.turn}")


@activity.defn
async def answer_post(step: Step) -> Outcome:
    """Let the agent answer a whole post, with as many turns as it needs.

    Args:
        step: The post, and a person's answers.

    Returns:
        The agent's answer, or the question it has for a person.
    """
    return await _ask_harness(step, step.post.id)


@activity.defn
async def stop_agent(post: Post) -> None:
    """Tell the harness to leave a post alone: a person stopped it, perhaps while Temporal waited to try again.

    Args:
        post: The post that is not wanted any more.
    """
    async with connect_to(post.harness) as harness:
        await harness.stop(post)


ALL: list[Callable[..., Any]] = [agentic_turn, answer_post, stop_agent]
"""Every activity a worker on the agent task queue must register."""


async def _ask_harness(step: Step, name: str) -> Outcome:
    """Give one piece of work to the harness and wait for the outcome.

    Args:
        step: The post, the turn's number and a person's answers.
        name: The work's name. The harness does each name once.

    Returns:
        What the harness did.

    Raises:
        ApplicationError: The harness does not answer, or the model did not; Temporal tries again. Or the harness
            gave up, or the record is too large to store; then trying again would not help.
    """
    info = activity.info()
    _say(f"{name}{f'  (attempt {info.attempt})' if info.attempt > 1 else ''}")
    async with connect_to(step.post.harness) as harness, heartbeats():
        try:
            await harness.open(step.post)
            report = await harness.run(step.post, name, step.answers)
        except asyncio.CancelledError:
            await _stop_if_cancelled(harness, step.post)
            raise
        except httpx.TransportError as error:  # it is starting, or it died: the retry finds it again
            raise ApplicationError(f"the harness does not answer ({error})", type="HarnessDown") from None
        if report["status"] == "failed":  # the model did not answer; Temporal decides when to try again
            raise ApplicationError(report["error"], type="ModelUnavailable")
        if report["status"] == "ended":  # the harness gave up: trying the same thing again would not help
            raise ApplicationError(f"the harness stopped: {report['error']}", type="HarnessEnded", non_retryable=True)
        written = await harness.written(step.post.session, step.post.message_id)
        outcome = fits(_outcome(report, written[-1:] if step.post.view == INSIDE else written))
    _say(f"{name}: {outcome.status}, {outcome.model_calls} model call{'' if outcome.model_calls == 1 else 's'}")
    return outcome


def fits(outcome: Outcome) -> Outcome:
    """Make sure that Temporal can store a turn's record. The context it holds only grows, so one can get too big.

    Args:
        outcome: What the turn gave.

    Returns:
        The same outcome.

    Raises:
        ApplicationError: It is larger than Temporal stores. Trying again would not make it smaller.
    """
    (payload,) = DataConverter.default.payload_converter.to_payloads([outcome])
    if (size := payload.ByteSize()) >= MOST_STORED:
        raise ApplicationError(
            f"this turn's record is {size / 1_048_576:.1f} MB, and Temporal stores at most 2 MB in one value. "
            "Start a new conversation, or choose a model with a smaller context.",
            type="TooLargeToStore",
            non_retryable=True,
        )
    return outcome


async def _stop_if_cancelled(harness: Harness, post: Post) -> None:
    """Stop the agent when the workflow was cancelled or ended, but not when only this worker is shutting down."""
    details = activity.cancellation_details()
    if details and (details.cancel_requested or details.not_found):
        await harness.stop(post)


def _outcome(report: dict[str, Any], messages: list[dict[str, Any]]) -> Outcome:
    """Combine the hooks' report and the model's own messages into the one record Temporal stores."""
    parts = [part for message in messages for part in message["content"]]
    calls = [model_call(message, report["sent"]) for message in messages]
    return Outcome(
        status=report["status"],
        context=report["context"],
        response="\n".join(part["text"] for part in messages[-1]["content"] if part["type"] == "text").strip()
        if messages
        else "",
        tools=[tool_use(part) for part in parts if part["type"] == "tool"],
        asks=[Ask(ask["id"], " ".join(ask["resources"]) or ask["action"]) for ask in report["asks"]],
        model_calls=len(messages),
        tokens_in=sum(call.tokens_in for call in calls),
        tokens_out=sum(call.tokens_out for call in calls),
        calls=calls,
    )


def model_call(message: dict[str, Any], sent: list[int]) -> ModelCall:
    """Read how long one call of the model took from the harness's record of it.

    Args:
        message: The model's message.
        sent: When each request left the harness, in milliseconds since 1970. One that failed was sent again.

    Returns:
        The call. While it goes on, its times are the ones so far.
    """
    times, tokens = message["time"], message.get("tokens") or {}
    first = times.get("firstToken") or times.get("completed") or times["created"]
    began = max((moment for moment in sent if times["created"] <= moment <= first), default=times["created"])
    return ModelCall(
        model=(message.get("model") or {}).get("id", ""),
        began=began / 1000,
        first=(first - began) / 1000,
        seconds=(max(first, times.get("streamed") or first) - began) / 1000,
        tokens_in=tokens.get("input", 0) + tokens.get("cache", {}).get("read", 0),
        tokens_out=tokens.get("output", 0) + tokens.get("reasoning", 0),
    )


def tool_use(part: dict[str, Any]) -> ToolUse:
    """Read one tool the model used from the harness's record of it.

    Args:
        part: The tool's entry in the model's message.

    Returns:
        The tool, its input, its output and the time it took.
    """
    state, times = part["state"], part.get("time") or {}
    name, shown = plain(part["name"], state.get("input") or {})
    content = state.get("content") or []
    output = "\n".join(item.get("text", "") for item in content if isinstance(item, dict))
    if error := state.get("error"):
        output = f"{output}\n{error.get('message', '')}".strip()
    return ToolUse(
        name,
        shown[:MAX_TOOL_TEXT],
        output[:MAX_TOOL_TEXT],
        state["status"] != "error",
        began=times.get("ran", 0) / 1000,
        seconds=(times["completed"] - times["ran"]) / 1000 if "completed" in times and "ran" in times else 0.0,
    )


def _say(text: str) -> None:
    """Print one line on the worker's console, with the workflow and the attempt.

    Args:
        text: What to print.
    """
    print(text, flush=True)
