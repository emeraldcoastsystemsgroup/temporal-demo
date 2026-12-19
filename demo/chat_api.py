"""The agent chat page's API: post to the agent, read what Temporal stored, watch the harness, break things.

GET  /api/chat                                the models and harnesses, sample posts, whether the model is switched off
GET  /api/chat/conversations                  every conversation that Temporal still has, newest first
POST /api/chat/posts                          {"view", "text", "chat"?, "model"?, "harness"?}: post
GET  /api/chat/{view}/{chat}                  the conversation as a person sees it, read from Temporal
GET  /api/chat/{view}/{chat}/live?harness=    what the model is writing now, read from the harness
GET  /api/chat/{view}/{chat}/context?harness= the context that is loaded now, read from the harness
GET  /api/chat/{view}/{chat}/files            the files in the conversation's workspace
GET  /api/chat/{view}/{chat}/files/{name}     one of them, as text
GET  /api/chat/{view}/{chat}/posts/{number}   what Temporal stored for one post, step by step
GET  /api/chat/{view}/{chat}/posts/{number}/{step}/context   the stored text of one step's context
POST /api/chat/{view}/{chat}/stop             stop the answer that is on its way
POST /api/chat/{view}/{chat}/crash            kill the worker that is running this conversation's current step
POST /api/chat/harness/crash                  kill the harness, with its sandbox, and start it again
POST /api/chat/model                          {"down": true | false}: switch the model off or on

``view`` is inside or outside: see ``python/agent/shared.py``.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import contextlib
from typing import Annotated, Any, Literal
from urllib.parse import urlsplit

import httpx
from fastapi import APIRouter, Body, HTTPException, Request
from fastapi.responses import PlainTextResponse
from temporalio.client import Client, WorkflowUpdateFailedError
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError

from agent import harnesses, models, sandbox
from agent.activities import model_call, tool_use
from agent.client import connect_to
from agent.shared import INSIDE, MODEL_DOWN, STATE_DIR, Entry, Post, conversation_id, handed_over
from agent.start import new_chat, post_inside, post_outside
from agent.workflows import ConversationWorkflow

from . import chat_store, languages, observe
from .workers import WorkerPool

router = APIRouter(prefix="/api/chat")

JsonBody = Annotated[dict[str, Any], Body()]
View = Literal["inside", "outside"]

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

PROCESSES_READY = {"harness": 1, "agent": 2, "orders": 1, "purchases": 1}
"""What a conversation needs: the harness, two agent workers so one can be lost, and the workers orders run on."""

SHOP = {"orders", "purchases"}
"""The kinds of worker that serve the agent's shop. The shop starts its orders and purchase requests itself, on Python's
task queues, so these are Python's whatever language the agent's own workers are."""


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


def _session(view: str, chat: str) -> str:
    """Name a conversation in the harness.

    Args:
        view: ``inside`` or ``outside``: where Temporal goes round the agent.
        chat: The conversation's id.
    """
    return Post(chat, 1, "", view).session


@router.get("")
async def settings(request: Request) -> dict[str, Any]:
    """Return what the page needs before the first post; ``sandbox`` says why the chat cannot run, if it cannot.

    Args:
        request: The web request.
    """
    _pool(request).ensure_library()
    return {
        "models": [described(model) for model in await models.serving(models.offered())],
        "default": models.default()["model"],
        "model_down": MODEL_DOWN.exists(),
        "harnesses": [_as_option(harness) for harness in harnesses.HARNESSES],
        "harness": _chosen_harness(),
        "samples": SAMPLES,
        "sandbox": sandbox.problem(),
    }


def _as_option(harness: harnesses.Harness) -> dict[str, Any]:
    """Describe a harness for the page's list.

    Args:
        harness: The harness.

    Returns:
        Its id, its name, whether it is on this computer, and how to install it.
    """
    installed = harness.program is not None
    return {"id": harness.id, "name": harness.label, "installed": installed, "get": harness.get}


def _chosen_harness() -> str:
    """Name the harness of new conversations: the one that ``.env`` names, if it is here, else any that is."""
    here = [harness.id for harness in harnesses.installed()]
    try:
        named = harnesses.find("").id
    except LookupError:
        named = ""
    return named if named in here else next(iter(here), "")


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
        Each conversation's view, id, title, beginning and state, newest first.
    """
    return await chat_store.conversations(_client(request), MOST_LISTED)


@router.post("/posts")
async def post(request: Request, body: JsonBody) -> dict[str, Any]:
    """Post to the agent: from inside this starts a workflow, from outside it is an update of the conversation's.

    Args:
        request: The web request.
        body: The ``view``, the ``text`` and, after the first post, the ``chat``. ``model`` names the one that should
            answer, and ``harness`` the harness; both may be others than answered before.

    Returns:
        The conversation and the post's number.
    """
    client, pool = _client(request), _pool(request)
    view, text, chat = str(body.get("view", INSIDE)), str(body.get("text", "")).strip(), str(body.get("chat") or "")
    if not text:
        raise HTTPException(400, "write something first")
    if chat and not chat.isalnum():  # it becomes part of the workspace's name
        raise HTTPException(400, "that is not a conversation's id")
    try:
        model = models.find(str(body.get("model") or "")).id
        harness = harnesses.find(str(body.get("harness") or _chosen_harness()))
    except LookupError as error:
        raise HTTPException(400, str(error)) from error
    if harness.program is None:
        raise HTTPException(409, f"{harness.label} is not installed: {harness.get}")
    pool.ensure_library()
    started = {
        kind: pool.ensure(kind, count, languages.DEFAULT if kind in SHOP else None)
        for kind, count in PROCESSES_READY.items()
    }
    if started["harness"]:
        async with connect_to(harness.id) as connection:
            await connection.ready()
    try:
        if view == INSIDE:
            so_far = await chat_store.conversation(client, view, chat) if chat else None
            if so_far and so_far["busy"]:
                raise HTTPException(409, "the agent is still answering the last post")
            chat = chat or new_chat()
            number = (so_far["posts"] if so_far else 0) + 1
            missed = handed_over([Entry(**entry) for entry in so_far["log"]] if so_far else [], harness.id)
            what = Post(chat, number, text, model=model, harness=harness.id, before=missed)
            await post_inside(client, what)
        else:
            chat = chat or new_chat()
            number = await post_outside(client, chat, text, model, harness.id)
    except WorkflowUpdateFailedError as error:
        raise HTTPException(409, observe.refusal(error)) from error
    except WorkflowAlreadyStartedError as error:
        raise HTTPException(409, "this conversation has ended, or this post was already sent") from error
    return {"view": view, "chat": chat, "number": number, "workflow_id": workflow_of(view, chat, number)}


def workflow_of(view: str, chat: str, number: int) -> str:
    """Name the workflow that answers a post: its own from inside, the conversation's from outside.

    Args:
        view: ``inside`` or ``outside``: where Temporal goes round the agent.
        chat: The conversation's id.
        number: The post's number.

    Returns:
        The workflow's id.
    """
    return Post(chat, number, "").id if view == INSIDE else conversation_id(chat)


@router.get("/{view}/{chat}")
async def conversation(request: Request, view: View, chat: str) -> dict[str, Any]:
    """Read a conversation from the workflows that hold it.

    Args:
        request: The web request.
        view: ``inside`` or ``outside``: where Temporal goes round the agent.
        chat: The conversation's id.

    Returns:
        The posts and answers, and whether an answer is on its way.
    """
    for kind in ("harness", "agent"):  # a worker answers the query; the harness may have been crashed on purpose
        _pool(request).ensure(kind, PROCESSES_READY[kind])
    found = await chat_store.conversation(_client(request), view, chat)
    if found is None:
        raise HTTPException(404, f"there is no conversation {chat}")
    return {"view": view, "chat": chat, "workflow_id": workflow_of(view, chat, found["posts"]), **found}


@router.get("/{view}/{chat}/live")
async def live(view: View, chat: str, harness: str = "") -> dict[str, Any]:
    """Return the turns of the newest post as the harness has them now. None of this is stored.

    Args:
        view: ``inside`` or ``outside``: where Temporal goes round the agent.
        chat: The conversation's id.
        harness: The harness that answers the newest post.

    Returns:
        The turns, unfinished text included.
    """
    try:
        async with connect_to(harness) as connection:
            turns = await connection.written(_session(view, chat))
            waiting = await connection.waiting_tools(_session(view, chat))
    except httpx.HTTPError:
        return {"running": False, "turns": []}
    return {"running": True, "turns": [_turn(message, waiting) for message in turns]}


@router.get("/{view}/{chat}/context")
async def loaded_context(request: Request, view: View, chat: str, harness: str = "") -> dict[str, str]:
    """Return the text the model was sent last, or is about to be sent.

    After a restart the harness has none; then it is the last one Temporal stored.

    Args:
        request: The web request.
        view: ``inside`` or ``outside``: where Temporal goes round the agent.
        chat: The conversation's id.
        harness: The harness that answers the newest post.

    Returns:
        The text, and whether it came from the harness or from Temporal.
    """
    with contextlib.suppress(httpx.HTTPError):
        async with connect_to(harness) as connection:
            if text := await connection.loaded(_session(view, chat)):
                return {"source": "harness", "text": text}
    client = _client(request)
    found = await chat_store.conversation(client, view, chat)
    for number in range(found["posts"] if found else 0, 0, -1):
        for step in reversed(await chat_store.steps(client, workflow_of(view, chat, number), number)):
            if text := step.get("context", ""):
                return {"source": "temporal", "text": text}
    return {"source": "", "text": ""}


@router.get("/{view}/{chat}/files")
async def files(view: View, chat: str) -> dict[str, Any]:
    """List the files the agent has made in the conversation's workspace.

    Args:
        view: ``inside`` or ``outside``: where Temporal goes round the agent.
        chat: The conversation's id.

    Returns:
        Where the workspace is on this computer, and the name and size of each file.
    """
    workspace = Post(chat, 1, "", view).workspace
    found = [path for path in sorted(workspace.rglob("*")) if path.is_file() and not path.is_symlink()]
    entries = [{"name": str(path.relative_to(workspace)), "size": path.stat().st_size} for path in found[:MOST_FILES]]
    return {"workspace": str(workspace), "files": entries}


@router.get("/{view}/{chat}/files/{name:path}")
async def file(view: View, chat: str, name: str) -> PlainTextResponse:
    """Return one file of the workspace, always as plain text: the agent wrote it, so the browser must not run it.

    Args:
        view: ``inside`` or ``outside``: where Temporal goes round the agent.
        chat: The conversation's id.
        name: The file's name in the workspace.

    Returns:
        The beginning of the file.
    """
    workspace = Post(chat, 1, "", view).workspace.resolve()
    path = (workspace / name).resolve()  # follows links, so one that leads out of the workspace is refused
    if not path.is_relative_to(workspace) or not path.is_file():
        raise HTTPException(404, f"there is no file {name} in this workspace")
    with path.open("rb") as content:
        text = content.read(MOST_SHOWN).decode(errors="replace")
    return PlainTextResponse(text, headers={"X-Content-Type-Options": "nosniff"})


def _turn(message: dict[str, Any], waiting: set[str]) -> dict[str, Any]:
    """One turn, for the page."""
    parts = message["content"]
    call = model_call(message, [])
    return {
        "id": message["id"],
        "thinking": "".join(part["text"] for part in parts if part["type"] == "reasoning"),
        "text": "".join(part["text"] for part in parts if part["type"] == "text").strip(),
        "tools": [_tool(part, waiting) for part in parts if part["type"] == "tool"],
        "done": "completed" in message["time"],
        "error": (message.get("error") or {}).get("message", ""),
        "model": call.model,
        "tokens_in": call.tokens_in,
        "tokens_out": call.tokens_out,
    }


def _tool(part: dict[str, Any], waiting: set[str]) -> dict[str, Any]:
    """One tool the model is using, and how far it is."""
    state = "asks" if part["id"] in waiting else part["state"]["status"]
    return {"id": part["id"], **vars(tool_use(part)), "state": state}


@router.get("/{view}/{chat}/posts/{number}")
async def stored(request: Request, view: View, chat: str, number: int) -> dict[str, Any]:
    """Return what Temporal stored for one post. The contexts are long, so each is fetched on its own.

    Args:
        request: The web request.
        view: ``inside`` or ``outside``: where Temporal goes round the agent.
        chat: The conversation's id.
        number: The post's number.

    Returns:
        The post's activities, with what each one returned.
    """
    workflow_id = workflow_of(view, chat, number)
    try:
        steps = await chat_store.steps(_client(request), workflow_id, number)
    except RPCError as error:
        raise HTTPException(404, str(error)) from error
    for step in steps:
        step["context_size"] = len(step.pop("context", ""))
    return {"workflow_id": workflow_id, "steps": steps}


@router.get("/{view}/{chat}/posts/{number}/{step}/context")
async def stored_context(request: Request, view: View, chat: str, number: int, step: int) -> PlainTextResponse:
    """Return what the model was sent in one step, exactly as Temporal stored it.

    Args:
        request: The web request.
        view: ``inside`` or ``outside``: where Temporal goes round the agent.
        chat: The conversation's id.
        number: The post's number.
        step: The activity's place in the post, from 0.

    Returns:
        The text, unchanged.
    """
    steps = await chat_store.steps(_client(request), workflow_of(view, chat, number), number)
    if not 0 <= step < len(steps):
        raise HTTPException(404, "there is no such step")
    return PlainTextResponse(steps[step].get("context", ""))


@router.post("/{view}/{chat}/crash")
async def crash_worker(request: Request, view: View, chat: str) -> dict[str, Any]:
    """Kill the worker that is running this conversation's current step, and start a replacement.

    Args:
        request: The web request.
        view: ``inside`` or ``outside``: where Temporal goes round the agent.
        chat: The conversation's id.

    Returns:
        The worker that was killed.
    """
    client, pool = _client(request), _pool(request)
    found = await chat_store.conversation(client, view, chat)
    if found is None:
        raise HTTPException(404, f"there is no conversation {chat}")
    process = await observe.workflow_view(client, workflow_of(view, chat, found["posts"]), with_queries=False)
    busy = {node.worker for node in process.nodes if node.state in ("running", "retrying") and node.worker}
    victim = next((worker for worker in pool.live() if worker.kind == "agent" and worker.name in busy), None)
    if victim is None:
        raise HTTPException(409, "no worker is busy with this conversation now; try again while the agent works")
    pool.crash(victim.pid)
    pool.ensure("agent", PROCESSES_READY["agent"])
    return {"name": victim.name, "pid": victim.pid}


@router.post("/{view}/{chat}/stop")
async def stop(request: Request, view: View, chat: str) -> dict[str, int]:
    """Stop the answer that is on its way. The conversation stays, and takes the next post.

    Args:
        request: The web request.
        view: ``inside`` or ``outside``: where Temporal goes round the agent.
        chat: The conversation's id.

    Returns:
        The number of the post that was stopped.
    """
    client = _client(request)
    found = await chat_store.conversation(client, view, chat)
    if found is None:
        raise HTTPException(404, f"there is no conversation {chat}")
    if not found["busy"]:
        raise HTTPException(409, "there is nothing to stop: the agent has answered")
    number = found["posts"]
    if view == INSIDE:  # the post is a workflow of its own
        await client.get_workflow_handle(workflow_of(view, chat, number)).cancel()
        return {"number": number}
    try:
        await client.get_workflow_handle(conversation_id(chat)).execute_update(ConversationWorkflow.stop)
    except WorkflowUpdateFailedError as error:
        raise HTTPException(409, observe.refusal(error)) from error
    return {"number": number}


@router.post("/harness/crash")
async def crash_harness(request: Request) -> dict[str, Any]:
    """Kill the harness, with everything running in its sandbox, and start it again.

    Args:
        request: The web request.

    Returns:
        The process that was killed.
    """
    pool = _pool(request)
    victim = next((worker for worker in pool.live() if worker.kind == "harness"), None)
    if victim is None:
        raise HTTPException(409, "the harness is not running; it starts with the first post")
    pool.crash(victim.pid)
    pool.ensure("harness", PROCESSES_READY["harness"])
    return {"name": victim.name, "pid": victim.pid}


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
