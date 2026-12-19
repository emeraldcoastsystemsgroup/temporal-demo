"""Demonstrations on the agent: the same question from inside and from outside, while things break.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from typing import Any

from agent.client import OpenCode
from agent.install import OPENCODE
from agent.shared import INSIDE, MODEL_DOWN, OUTSIDE, STATE_DIR, Post, conversation_id
from agent.start import new_chat, post_inside, post_outside

from .. import chat_store, languages, observe
from .base import Run, Stage

STOCK_QUESTION = "Ask the warehouse how many laptops are in stock, then tell me in one sentence."
"""Takes two agentic turns, and the first one lasts a few seconds: time enough to break something."""


async def _ask(stage: Stage, run: Run, view: str, text: str) -> tuple[str, str]:
    """Post to the agent in one view; returns the conversation and the id of the workflow that answers."""
    if not OPENCODE.exists():
        raise LookupError("the agent harness is not installed; run: python -m agent.install")
    stage.workers_ready(run, "harness")
    async with OpenCode() as harness:
        await harness.ready()
    stage.workers_ready(run, "agent", at_least=2)
    # The harness's shop tool starts its orders itself, on Python's task queue, whatever language the agent's worker is.
    stage.workers_ready(run, "orders", language=languages.DEFAULT)
    chat = new_chat()
    if view == INSIDE:
        workflow_id = (await post_inside(stage.client, Post(chat, 1, text))).id
        run.say(f"From inside: the post is the workflow {workflow_id}, and each agentic turn is an activity.", "step")
    else:
        await post_outside(stage.client, chat, text)
        workflow_id = conversation_id(chat)
        run.say(f"From outside: the conversation is the workflow {workflow_id}, and the post is one activity.", "step")
    run.workflow_id = workflow_id
    return chat, workflow_id


async def _answered(stage: Stage, view: str, chat: str) -> dict[str, Any]:
    """Wait until the agent has answered; returns the last line of the conversation."""
    while True:
        conversation = await chat_store.conversation(stage.client, view, chat)
        if conversation and not conversation["busy"]:
            entry: dict[str, Any] = conversation["log"][-1]
            return entry
        await asyncio.sleep(0.5)


async def _crash_once(stage: Stage, run: Run, view: str) -> list[Any]:
    """Ask, kill the worker in the middle of the first turn, wait for the answer; returns a row for the table."""
    chat, workflow_id = await _ask(stage, run, view, STOCK_QUESTION)
    victim = await stage.crash_worker_running(workflow_id, "", "agent")
    run.say(f"Killed worker {victim.name} (process {victim.pid}) while the agent was at work.", "error")
    entry = await _answered(stage, view, chat)
    steps = await chat_store.steps(stage.client, workflow_id, 1)
    run.say(f"Answered: {entry['text']}", "ok" if entry["kind"] == "assistant" else "error")
    process = await observe.workflow_view(stage.client, workflow_id, with_queries=False)
    retried = [step["label"] for step in steps if step["attempts"] > 1]
    return [
        "From inside" if view == INSIDE else "From outside",
        len(steps),
        ", ".join(retried) or "none",
        sum(step.get("model_calls", 0) for step in steps),
        process.event_count,
    ]


async def agent_crash(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Ask the same question and crash the worker in both views, and show what Temporal recorded of each.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    columns = ["View", "Activities", "Tried again", "Model calls", "History events"]
    rows = [await _crash_once(stage, run, INSIDE)]
    run.show_table(columns, rows)
    rows.append(await _crash_once(stage, run, OUTSIDE))
    run.show_table(columns, rows)
    run.say(
        "The harness is a process of its own, so it worked on, and the next worker joined it. No model call was "
        "repeated in either view. From inside Temporal has a record of every turn; from outside, one of the post.",
        "point",
    )


async def agent_outage(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Switch the model off, and watch Temporal retry the turn until it is back.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    STATE_DIR.mkdir(exist_ok=True)
    MODEL_DOWN.touch()
    run.say("The model now answers 503 Service Unavailable.", "warn")
    try:
        _, workflow_id = await _ask(stage, run, INSIDE, "In one sentence, what is a saga in distributed systems?")
        follower = asyncio.create_task(stage.follow(run, workflow_id))
        run.offer(("fix-model", "Bring the model back"))
        run.say("Retries wait 1, 2, 4, 8, then 10 s. Bring the model back when ready.")
        if await run.wait_for_action(timeout=180) is None:
            run.say("Three minutes passed; bringing the model back.")
    finally:
        MODEL_DOWN.unlink(missing_ok=True)
    run.say("The model is back. The next attempt goes through.", "ok")
    await follower
    run.say(
        "From inside, Temporal holds the harness at that turn and retries it for as long as it takes. From outside "
        "the harness retries by itself inside one activity, as its own settings say, and when it gives up the post "
        "ends with an error.",
        "point",
    )
