"""Demonstrations on the agent: a worker crashes in the middle of a post, and the model goes down.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from typing import Any

from temporalio.service import RPCError, RPCStatusCode

from agent.shared import MODEL_DOWN, STATE_DIR, post_id
from agent.start import new_chat, post

from .. import chat_store, languages, observe
from .base import Run, Stage

STOCK_QUESTION = "Ask the warehouse how many laptops are in stock, then tell me in one sentence."
"""Takes two model calls and one tool between them, which lasts a few seconds: time enough to break something."""


async def _ask(stage: Stage, run: Run, text: str) -> tuple[str, str]:
    """Post to the agent; returns the conversation and the id of the post's workflow."""
    stage.workers_ready(run, "agent", at_least=2)
    stage.workers_ready(run, "agent-privileged")
    # The shop starts its orders itself, on Python's task queue, whatever language the agent's worker is.
    stage.workers_ready(run, "orders", language=languages.DEFAULT)
    chat = new_chat()
    number = await post(stage.client, chat, text)
    workflow_id = post_id(chat, number)
    await _started(stage, workflow_id)
    run.say(f"The post is the workflow {workflow_id}: each model call and each tool is an activity.", "step")
    run.workflow_id = workflow_id
    return chat, workflow_id


async def _started(stage: Stage, workflow_id: str) -> None:
    """Wait until the conversation has started the post's own workflow: the update returns before it does.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        workflow_id: The post's workflow.

    Raises:
        TimeoutError: The conversation did not start it within 30 seconds.
    """
    for _ in range(300):
        try:
            await stage.client.get_workflow_handle(workflow_id).describe()
            return
        except RPCError as error:
            if error.status != RPCStatusCode.NOT_FOUND:
                raise
        await asyncio.sleep(0.1)
    raise TimeoutError(f"{workflow_id} was not started within 30 s: is an agent worker running?")


async def _answered(stage: Stage, chat: str) -> dict[str, Any]:
    """Wait until the agent has answered; returns the last line of the conversation."""
    while True:
        conversation = await chat_store.conversation(stage.client, chat)
        if conversation and not conversation["busy"]:
            entry: dict[str, Any] = conversation["log"][-1]
            return entry
        await asyncio.sleep(0.5)


async def agent_crash(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Ask a question whose tool takes a few seconds, kill the worker that runs it, and show what Temporal recorded.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    chat, workflow_id = await _ask(stage, run, STOCK_QUESTION)
    # The tool starts after the model's first answer, which a model on another computer may take a while to give.
    victim = await stage.crash_worker_running(workflow_id, "Tool:", "agent", timeout=180)
    run.say(f"Killed worker {victim.name} (process {victim.pid}) while the agent was at work.", "error")
    entry = await _answered(stage, chat)
    steps = await chat_store.steps(stage.client, chat, 1)
    run.say(f"Answered: {entry['text']}", "ok" if entry["kind"] == "assistant" else "error")
    process = await observe.workflow_view(stage.client, workflow_id, with_queries=False)
    retried = [step["label"] for step in steps if step["attempts"] > 1]
    columns = ["Activities", "Tried again", "Model calls", "History events"]
    model_calls = sum(step["kind"] == "model" for step in steps)
    run.show_table(columns, [[len(steps), ", ".join(retried) or "none", model_calls, process.event_count]])
    run.say(
        "The step that was cut off ran again on another worker. Every model call that had finished stayed in the "
        "history, so none of them was made, or paid for, again.",
        "point",
    )


async def agent_outage(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Switch the model off, and watch Temporal retry the model call until it is back.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    STATE_DIR.mkdir(exist_ok=True)
    MODEL_DOWN.touch()
    run.say("The model now answers 503 Service Unavailable.", "warn")
    try:
        _, workflow_id = await _ask(stage, run, "In one sentence, what is a saga in distributed systems?")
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
        "The model call is an activity, so Temporal's retry policy holds the post at that call and tries it again for "
        "as long as it takes. The conversation waits; nothing is lost and nothing is asked twice.",
        "point",
    )
