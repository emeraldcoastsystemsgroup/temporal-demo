"""The agent chat page's API: post to the agent, read what Temporal stored, break things.

GET  /api/chat                                  the models, sample posts, whether the model is switched off
GET  /api/chat/conversations                    every conversation that Temporal still has, newest first
POST /api/chat/posts                            {"text", "chat"?, "model"?}: post
GET  /api/chat/{chat}                           the conversation as a person sees it, read from Temporal
GET  /api/chat/{chat}/live                      the newest post's turns: each model call and its tools, from its history
GET  /api/chat/{chat}/context                   the request the model was sent last
GET  /api/chat/{chat}/files                     the files in the conversation's workspace
GET  /api/chat/{chat}/files/{name}              one of them, as text
GET  /api/chat/{chat}/posts/{number}            what Temporal stored for one post, step by step
GET  /api/chat/{chat}/posts/{number}/{step}/context   a model call's request, or all of a tool's output
POST /api/chat/{chat}/stop                      stop the answer that is on its way
POST /api/chat/{chat}/crash                     kill the worker that is running this conversation's current step
POST /api/chat/model                            {"down": true | false}: switch the model off or on

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from typing import Annotated, Any
from urllib.parse import urlsplit

from fastapi import APIRouter, Body, HTTPException, Request
from fastapi.responses import PlainTextResponse
from temporalio.client import Client, WorkflowUpdateFailedError
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError

from agent import blobs, models, sandbox, shared, toolbox
from agent.actions import plain
from agent.history import MODEL, Activity, PostRecord, read_post
from agent.shared import MODEL_DOWN, STATE_DIR, ModelRequest, ToolRequest, conversation_id, post_id
from agent.start import new_chat, post
from agent.workflows import ConversationWorkflow

from . import chat_store, languages, observe
from .workers import WorkerPool

router = APIRouter(prefix="/api/chat")

JsonBody = Annotated[dict[str, Any], Body()]

SAMPLES = [
    "Write a Python program that prints the first ten primes, run it, and tell me the last one",
    "Are laptops and headsets in stock?",
    "Order 2 laptops for $2,400",
    "What are the newest orders, and is anything waiting for a decision?",
    "Explain durable execution to a CFO in two sentences",
]
"""Posts offered as buttons on an empty conversation."""

MOST_LISTED = 300
"""How many workflows the list of conversations is made from."""

MOST_FILES = 200
"""How many files of a workspace the page lists."""

MOST_SHOWN = 200_000
"""How many bytes of a file the page shows."""

PROCESSES_READY = {"agent": 2, "agent-privileged": 1, "orders": 1, "purchases": 1}
"""What a conversation needs: two agent workers so one can be lost, the privileged one for the tools that change
something, and the workers orders run on."""

SHOP = {"orders", "purchases"}
"""The kinds of worker that serve the agent's shop. The shop starts its orders and purchase requests itself, on Python's
task queues, so these are Python's whatever language the agent's own workers are."""

AGENTS = ("agent", "agent-privileged")
"""The kinds of worker that run the agent's steps."""


def _client(request: Request) -> Client:
    """Find the connection to Temporal.

    Args:
        request: The web request.
    """
    return request.app.state.scenarios.stage.client  # type: ignore[no-any-return]


def _pool(request: Request) -> WorkerPool:
    """Find the worker processes.

    Args:
        request: The web request.
    """
    return request.app.state.pool  # type: ignore[no-any-return]


def _checked(chat: str) -> str:
    """Refuse a conversation's id that is not one: it becomes part of a folder's name.

    Args:
        chat: The id.

    Returns:
        The same id.

    Raises:
        HTTPException: It is not a conversation's id.
    """
    if not chat.isalnum():
        raise HTTPException(400, "that is not a conversation's id")
    return chat


@router.get("")
async def settings() -> dict[str, Any]:
    """Return what the page needs before the first post; ``sandbox`` says why the chat cannot run, if it cannot."""
    return {
        "models": [described(model) for model in await models.serving(models.offered())],
        "default": models.default()["model"],
        "model_down": MODEL_DOWN.exists(),
        "samples": SAMPLES,
        "sandbox": sandbox.problem(),
    }


def described(model: models.Model) -> dict[str, Any]:
    """Describe a model for a page's list.

    Args:
        model: The model.

    Returns:
        Its id, its names, who provides it, the most tokens it can read, its server, whether that is up, and the
        dollars for a million tokens read and written, if they are known.
    """
    return {
        "id": model.id,
        "name": model.name,
        "label": model.label,
        "provider": "This computer" if model.provider.local else model.provider.label,
        "reads": model.reads,
        "server": urlsplit(model.where).netloc,
        "up": model.up,
        "price": model.price,
    }


@router.get("/conversations")
async def conversations(request: Request) -> list[dict[str, Any]]:
    """List the conversations that can be opened again.

    Args:
        request: The web request.

    Returns:
        Each conversation's id, title, beginning and state, newest first.
    """
    return await chat_store.conversations(_client(request), MOST_LISTED)


@router.post("/posts")
async def new_post(request: Request, body: JsonBody) -> dict[str, Any]:
    """Post to the agent: an update of the conversation's workflow, which starts it if it is not running.

    Args:
        request: The web request.
        body: The ``text`` and, after the first post, the ``chat``. ``model`` names the one that should answer, which
            may be another than answered before.

    Returns:
        The conversation, the post's number and its workflow.
    """
    client, pool = _client(request), _pool(request)
    text, chat = str(body.get("text", "")).strip(), _checked(str(body.get("chat") or "") or new_chat())
    if not text:
        raise HTTPException(400, "write something first")
    try:
        model = models.find(str(body.get("model") or "")).id
    except LookupError as error:
        raise HTTPException(400, str(error)) from error
    for kind, count in PROCESSES_READY.items():
        pool.ensure(kind, count, languages.DEFAULT if kind in SHOP else None)
    try:
        number = await post(client, chat, text, model)
    except WorkflowUpdateFailedError as error:
        raise HTTPException(409, observe.refusal(error)) from error
    except WorkflowAlreadyStartedError as error:
        raise HTTPException(409, "this conversation has ended; start a new one") from error
    return {"chat": chat, "number": number, "workflow_id": post_id(chat, number)}


@router.get("/{chat}")
async def conversation(request: Request, chat: str) -> dict[str, Any]:
    """Read a conversation from its workflow.

    Args:
        request: The web request.
        chat: The conversation's id.

    Returns:
        The posts and answers, and whether an answer is on its way.
    """
    _pool(request).ensure("agent", PROCESSES_READY["agent"])  # a worker answers the query
    found = await chat_store.conversation(_client(request), _checked(chat))
    if found is None:
        raise HTTPException(404, f"there is no conversation {chat}")
    return {"chat": chat, "workflow_id": conversation_id(chat), **found}


async def _newest(client: Client, chat: str) -> PostRecord | None:
    """Read the newest post of a conversation, or None when it has none."""
    number = await chat_store.count_posts(client, chat)
    if not number:
        return None
    try:
        return await read_post(client, post_id(chat, number), number)
    except RPCError:  # its workflow has not started yet
        return None


@router.get("/{chat}/live")
async def live(request: Request, chat: str) -> dict[str, Any]:
    """Return the turns of the newest post as its history has them: each model call, and the tools it asked for.

    Args:
        request: The web request.
        chat: The conversation's id.

    Returns:
        The turns, oldest first, with how far each tool is.
    """
    found = await _newest(_client(request), _checked(chat))
    return {"number": found.number if found else 0, "turns": live_turns(found) if found else []}


def live_turns(found: PostRecord) -> list[dict[str, Any]]:
    """Describe a post turn by turn, for the page.

    A tool's result is the one the next model call was given, or its own activity's while the post goes on.

    Args:
        found: The post.

    Returns:
        One entry for each model call: what it thought and said, the tools it asked for and their state, and what it
        cost.
    """
    groups: list[tuple[Activity, list[Activity]]] = []
    for activity in found.activities:
        if activity.name == MODEL:
            groups.append((activity, []))
        elif groups:
            groups[-1][1].append(activity)
    turns = []
    for place, (asking, tools) in enumerate(groups):
        reply, later = asking.reply, groups[place + 1][0].asked if place + 1 < len(groups) else None
        given = {result.id: result for result in later.results} if isinstance(later, ModelRequest) else {}
        mine = {tool.asked.call.id: tool for tool in tools if isinstance(tool.asked, ToolRequest)}
        asking_now = bool(found.waits) and found.waits[-1].ended is None and found.ended is None
        entries = []
        for call in reply.tools if reply else []:
            name, shown = plain(call.name, call.arguments)
            entry = {"id": call.id, "name": name, "input": shown, "output": "", "state": "waiting"}
            ran = mine.get(call.id)
            if result := given.get(call.id) or (ran.used if ran else None):
                entry |= {"output": result.output, "state": "completed" if result.ok else "error"}
            elif ran and ran.ended is None:
                entry["state"] = "running"
            elif asking_now and toolbox.privileged(call):
                entry["state"], asking_now = "asks", False
            entries.append(entry)
        cost = reply.call if reply else None
        turns.append(
            {
                "id": f"turn-{place + 1}",
                "thinking": reply.thinking if reply else "",
                "text": reply.text if reply else "",
                "tools": entries,
                "done": reply is not None,
                "error": asking.failure,
                "attempts": asking.attempts,
                "model": cost.model if cost else found.model,
                "tokens_in": cost.tokens_in if cost else 0,
                "tokens_out": cost.tokens_out if cost else 0,
            }
        )
    return turns


@router.get("/{chat}/context")
async def loaded_context(request: Request, chat: str) -> dict[str, str]:
    """Return the request the model was sent last: the instructions, the tools on offer and every message.

    Args:
        request: The web request.
        chat: The conversation's id.

    Returns:
        The request as JSON text, exactly as it was sent, and where it was read: ``blobs`` beside Temporal's history.
    """
    client = _client(request)
    number = await chat_store.count_posts(client, _checked(chat))
    for place in range(number, 0, -1):
        try:
            found = await read_post(client, post_id(chat, place), place)
        except RPCError:
            continue
        for reply in reversed([activity.reply for activity in found.activities if activity.reply]):
            if reply.sent:
                try:
                    return {"source": "blobs", "text": blobs.get(reply.sent).decode()}
                except blobs.BlobError:
                    continue
    return {"source": "", "text": ""}


@router.get("/{chat}/files")
async def files(chat: str) -> dict[str, Any]:
    """List the files the agent has made in the conversation's workspace.

    Args:
        chat: The conversation's id.

    Returns:
        Where the workspace is on this computer, and the name and size of each file.
    """
    workspace = shared.workspace(_checked(chat))
    found = [path for path in sorted(workspace.rglob("*")) if path.is_file() and not path.is_symlink()]
    entries = [{"name": str(path.relative_to(workspace)), "size": path.stat().st_size} for path in found[:MOST_FILES]]
    return {"workspace": str(workspace), "files": entries}


@router.get("/{chat}/files/{name:path}")
async def file(chat: str, name: str) -> PlainTextResponse:
    """Return one file of the workspace, always as plain text: the agent wrote it, so the browser must not run it.

    Args:
        chat: The conversation's id.
        name: The file's name in the workspace.

    Returns:
        The beginning of the file.
    """
    workspace = shared.workspace(_checked(chat)).resolve()
    path = (workspace / name).resolve()  # follows links, so one that leads out of the workspace is refused
    if not path.is_relative_to(workspace) or not path.is_file():
        raise HTTPException(404, f"there is no file {name} in this workspace")
    with path.open("rb") as content:
        text = content.read(MOST_SHOWN).decode(errors="replace")
    return PlainTextResponse(text, headers={"X-Content-Type-Options": "nosniff"})


@router.get("/{chat}/posts/{number}")
async def stored(request: Request, chat: str, number: int) -> dict[str, Any]:
    """Return what Temporal stored for one post. The contexts are long, so each is fetched on its own.

    Args:
        request: The web request.
        chat: The conversation's id.
        number: The post's number.

    Returns:
        The post's activities, with what each one returned.
    """
    try:
        steps = await chat_store.steps(_client(request), _checked(chat), number)
    except RPCError as error:
        raise HTTPException(404, str(error)) from error
    return {"workflow_id": post_id(chat, number), "steps": steps}


@router.get("/{chat}/posts/{number}/{step}/context")
async def stored_context(request: Request, chat: str, number: int, step: int) -> PlainTextResponse:
    """Return all of one step: the request a model call sent, or everything a tool printed.

    Args:
        request: The web request.
        chat: The conversation's id.
        number: The post's number.
        step: The activity's place in the post, from 0.

    Returns:
        The text, unchanged.
    """
    found = await read_post(_client(request), post_id(_checked(chat), number), number)
    if not 0 <= step < len(found.activities):
        raise HTTPException(404, "there is no such step")
    activity = found.activities[step]
    try:
        if activity.reply and activity.reply.sent:
            return PlainTextResponse(blobs.get(activity.reply.sent).decode())
        if activity.used:
            return PlainTextResponse(blobs.whole(activity.used.output, activity.used.full))
    except blobs.BlobError as error:
        raise HTTPException(404, str(error)) from error
    return PlainTextResponse("")


@router.post("/{chat}/crash")
async def crash_worker(request: Request, chat: str) -> dict[str, Any]:
    """Kill the worker that is running this conversation's current step, and start a replacement.

    Args:
        request: The web request.
        chat: The conversation's id.

    Returns:
        The worker that was killed.
    """
    client, pool = _client(request), _pool(request)
    number = await chat_store.count_posts(client, _checked(chat))
    if not number:
        raise HTTPException(404, f"there is no conversation {chat}")
    process = await observe.workflow_view(client, post_id(chat, number), with_queries=False)
    busy = {node.worker for node in process.nodes if node.state in ("running", "retrying") and node.worker}
    victim = next((worker for worker in pool.live() if worker.kind in AGENTS and worker.name in busy), None)
    if victim is None:
        raise HTTPException(409, "no worker is busy with this conversation now; try again while the agent works")
    pool.crash(victim.pid)
    pool.ensure(victim.kind, PROCESSES_READY[victim.kind])
    return {"name": victim.name, "pid": victim.pid, "kind": victim.kind}


@router.post("/{chat}/stop")
async def stop(request: Request, chat: str) -> dict[str, int]:
    """Stop the answer that is on its way: the post's workflow is cancelled. The conversation takes the next post.

    Args:
        request: The web request.
        chat: The conversation's id.

    Returns:
        The number of the post that was stopped.
    """
    try:
        number = (
            await _client(request)
            .get_workflow_handle(conversation_id(_checked(chat)))
            .execute_update(ConversationWorkflow.stop)
        )
    except WorkflowUpdateFailedError as error:
        raise HTTPException(409, observe.refusal(error)) from error
    except RPCError as error:
        raise HTTPException(404, f"there is no conversation {chat}") from error
    return {"number": number}


@router.post("/model")
async def model_switch(body: JsonBody) -> dict[str, bool]:
    """Make the model answer 503, or bring it back.

    Args:
        body: ``down`` is true or false.

    Returns:
        Whether the model is down now.
    """
    STATE_DIR.mkdir(exist_ok=True)
    if body.get("down"):
        MODEL_DOWN.touch()
    else:
        MODEL_DOWN.unlink(missing_ok=True)
    return {"model_down": MODEL_DOWN.exists()}
