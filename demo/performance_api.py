"""The Performance page's API: where an answer's time went, what the model chooses, and how other models compare.

GET  /api/performance/models                    the models, the default one, and the monthly check
POST /api/performance/models/default            {"model"}: make a model the default for new conversations
POST /api/performance/models/check              check all models now
POST /api/performance/models/schedule           {"on": true | false}: switch the monthly check on or off
GET  /api/performance/actions                   the actions the model chose over the newest posts, and their outcomes
POST /api/performance/comparisons               {"view", "chat", "number", "model", "times"}: run a post's inputs again
GET  /api/performance/{view}/{chat}/{number}    one post on a time axis, what would make it faster, and its comparison

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import time
from dataclasses import asdict
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Body, HTTPException, Request
from temporalio.client import Client, WorkflowExecutionStatus, WorkflowFailureError
from temporalio.service import RPCError

from agent import harnesses, models, tune
from agent.analysis import ENOUGH, Summary, count_actions, findings, patterns
from agent.compare import CompareWorkflow, Comparison, Report
from agent.history import read_post, turns
from agent.shared import INSIDE, OPENCODE_ID, TASK_QUEUE, Post
from tour.shared import workflow_url

from . import chat_store, performance
from .chat_api import described, workflow_of

router = APIRouter(prefix="/api/performance")

JsonBody = Annotated[dict[str, Any], Body()]
View = Literal["inside", "outside"]

TIMES = (1, 5, 20)
"""How often a comparison may give each model the same input."""

POSTS_COUNTED = 100
"""From how many of the newest posts the actions are counted."""


def _client(request: Request) -> Client:
    """Find the connection to Temporal.

    Args:
        request: The web request.
    """
    return request.app.state.scenarios.stage.client  # type: ignore[no-any-return]


def _need_worker(request: Request) -> None:
    """Make sure that a worker can run a comparison.

    Args:
        request: The web request.
    """
    request.app.state.pool.ensure_library()
    request.app.state.pool.ensure("agent", 1)


# ------------------------------------------------------------------------------------------------ the models


@router.get("/models")
async def all_models(request: Request) -> dict[str, Any]:
    """Return the models, which one is the default and why, and how the monthly check stands.

    Args:
        request: The web request.
    """
    client = _client(request)
    newest = [found async for found in client.list_workflows("WorkflowType = 'CheckModelsWorkflow'", limit=1)]
    last: dict[str, Any] | None = None
    if newest:
        check = newest[0]
        running = check.status == WorkflowExecutionStatus.RUNNING
        last = {"id": check.id, "at": check.start_time.isoformat(), "running": running, "why": []}
        last["url"] = _url(client, check.id)
        if check.status == WorkflowExecutionStatus.COMPLETED:
            handle = client.get_workflow_handle_for(tune.CheckModelsWorkflow.run, check.id, run_id=check.run_id)
            last |= asdict(await handle.result())
    return {
        "models": [described(model) for model in models.offered()],
        "checked": [model.id for model in models.checked()],
        "default": models.default(),
        "schedule": await tune.state(client),
        "last": last,
        "enough": ENOUGH,
    }


@router.post("/models/default")
async def set_default(body: JsonBody) -> dict[str, Any]:
    """Make a model the default for new conversations, because a person says so.

    Args:
        body: The ``model``'s id.

    Returns:
        The choice.
    """
    try:
        return models.choose(str(body.get("model", "")), "You chose it here.", time.time())
    except LookupError as error:
        raise HTTPException(404, str(error)) from error


@router.post("/models/check")
async def check_models(request: Request) -> dict[str, str]:
    """Compare all models on the newest turns now.

    Args:
        request: The web request.

    Returns:
        The check's workflow.
    """
    _need_worker(request)
    return {"id": await tune.check_now(_client(request))}


@router.post("/models/schedule")
async def switch_schedule(request: Request, body: JsonBody) -> dict[str, Any]:
    """Switch the monthly check on or off.

    Args:
        request: The web request.
        body: ``on`` is true or false.

    Returns:
        How the monthly check stands now.
    """
    await tune.switch(_client(request), bool(body.get("on")))
    return await tune.state(_client(request))


# ------------------------------------------------------------------------------------------------ the actions


@router.get("/actions")
async def actions(request: Request) -> dict[str, Any]:
    """Count what the model chose over the newest posts, how it ended, and what follows what.

    Args:
        request: The web request.
    """
    client = _client(request)
    posts = []
    for view, chat, number in await chat_store.posts(client, POSTS_COUNTED):
        posts.append(await read_post(client, workflow_of(view, chat, number), number))
    finished = [post for post in posts if post.ended]
    table = performance.actions_table(count_actions(finished), patterns(finished))
    return {"posts": len(finished), **table}


# ------------------------------------------------------------------------------------------------ comparisons


@router.post("/comparisons")
async def compare(request: Request, body: JsonBody) -> dict[str, str]:
    """Give every input of a post to another model, and to the default one, and compare what they choose.

    Args:
        request: The web request.
        body: The ``view``, the ``chat``, the post's ``number``, the ``model`` to try, and how many ``times``.

    Returns:
        The comparison's workflow.
    """
    view, chat, number = str(body.get("view", INSIDE)), str(body.get("chat", "")), int(body.get("number", 0))
    times = int(body.get("times", 1))
    if times not in TIMES:
        raise HTTPException(400, f"an input can be given {', '.join(map(str, TIMES))} times")
    if number < 1 or not chat.isalnum():
        raise HTTPException(400, "say which conversation and which post")
    try:
        model = models.find(str(body.get("model", "")))
    except LookupError as error:
        raise HTTPException(404, str(error)) from error
    _need_worker(request)
    handle = await _client(request).start_workflow(
        CompareWorkflow.run,
        Comparison(model.id, workflow_of(view, chat, number), number, times=times),
        id=f"{_comparison(view, chat, number)}{time.strftime('%H%M%S')}",
        task_queue=TASK_QUEUE,
    )
    return {"id": handle.id}


def _comparison(view: str, chat: str, number: int) -> str:
    """How the ids of a post's comparisons start."""
    return f"compare-{view}-{chat}-{number}-"


async def _last_comparison(client: Client, view: str, chat: str, number: int) -> dict[str, Any] | None:
    """Read the newest comparison of a post, also while it goes on."""
    query = f"WorkflowType = 'CompareWorkflow' AND WorkflowId STARTS_WITH '{_comparison(view, chat, number)}'"
    async for found in client.list_workflows(query, limit=1):
        handle = client.get_workflow_handle_for(CompareWorkflow.run, found.id)
        running = found.status == WorkflowExecutionStatus.RUNNING
        facts = {"id": found.id, "running": running, "url": _url(client, found.id)}
        try:
            report = await (handle.query(CompareWorkflow.report) if running else handle.result())
        except (RPCError, WorkflowFailureError) as error:
            return {**facts, "error": str(getattr(error, "cause", None) or error)}
        return {**facts, **asdict(report), "summaries": [_with_cost(entry, report) for entry in report.summaries]}
    return None


def _with_cost(entry: Summary, report: Report) -> dict[str, Any]:
    """Add what one turn costs on average to a model's sums, or None when nobody knows the model's price."""
    price = next((model.price for model in models.offered() if model.id == entry.model), None)
    tries = [one for turn in report.turns for one in turn.tries if one.model == entry.model and not one.error]
    cost = None
    if price and tries:
        cost = sum(one.tokens_in * price[0] + one.tokens_out * price[1] for one in tries) / len(tries) / 1e6
    return {**asdict(entry), "cost": cost}


def _url(client: Client, workflow_id: str) -> str:
    """Where Temporal's Web UI shows a workflow."""
    return workflow_url(client.namespace, workflow_id)


# ------------------------------------------------------------------------------------------------ one post


@router.get("/{view}/{chat}/{number}")
async def one_post(request: Request, view: View, chat: str, number: int) -> dict[str, Any]:
    """Return where one post's time went, what would make it faster, and how another model did on it.

    Args:
        request: The web request.
        view: ``inside`` or ``outside``: where Temporal goes round the agent.
        chat: The conversation's id.
        number: The post's number. Zero for the newest.
    """
    if not chat.isalnum():
        raise HTTPException(404, "there is no such conversation")
    client, now = _client(request), time.time()
    count = await chat_store.count_posts(client, view, chat)
    number = number or count
    try:
        post = await read_post(client, workflow_of(view, chat, number), number)
    except RPCError as error:
        raise HTTPException(404, f"there is no conversation {chat}") from error
    steps = turns(post)
    names = {model.id: model.name for model in models.offered()}
    return {
        "now": now,
        "posts": count,
        "number": number,
        "text": post.text,
        "harness": harnesses.find(post.harness or OPENCODE_ID).label,
        "run": performance.picture(post, now, names) if post.began else None,
        "turns": len(steps),
        "findings": findings(post, steps, now) if post.ended else [],
        "url": _url(client, Post(chat, number, "").id if view == INSIDE else post.workflow_id),
        "comparison": await _last_comparison(client, view, chat, number),
    }
