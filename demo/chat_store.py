"""Read conversations with the agent back from Temporal: which there are, what was said, what each step stored.

Everything here comes from workflow histories. The harness is not asked, and may be gone.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import itertools
from collections import defaultdict
from typing import Any

from temporalio.api.common.v1 import Payload
from temporalio.client import Client, WorkflowExecution, WorkflowExecutionStatus, WorkflowFailureError, WorkflowHandle
from temporalio.exceptions import CancelledError
from temporalio.service import RPCError, RPCStatusCode

from agent.history import STOP, as_step, read_post
from agent.shared import INSIDE, OUTSIDE, STOPPED, STOPPED_TEXT, Post, Reply, Step, conversation_id
from agent.start import TITLE, title_memo
from agent.workflows import ConversationWorkflow

_answered: dict[str, list[dict[str, Any]]] = {}
"""Posts that are finished, by workflow id. They cannot change any more, so they are read once."""

CONVERSATIONS = "WorkflowType IN ('PostWorkflow', 'ConversationWorkflow')"
"""The workflows that hold conversations, as a search the Temporal Service answers."""

_titles: dict[str, str] = {}
"""Titles that had to be read from a history, by workflow id."""


async def conversations(client: Client, limit: int) -> list[dict[str, Any]]:
    """List the conversations Temporal still has, with one search.

    From inside, the workflows of a conversation's posts belong together, and their ids say so.

    Args:
        client: The connection to Temporal.
        limit: The most workflows to look at, newest first.

    Returns:
        Each conversation's view, id, title, beginning and state, newest first.
    """
    parts: dict[tuple[str, str], list[WorkflowExecution]] = defaultdict(list)
    async for execution in client.list_workflows(CONVERSATIONS, limit=limit):
        kind, chat = execution.id.split("-")[:2]
        parts[INSIDE if kind == "post" else OUTSIDE, chat].append(execution)
    found = []
    for (view, chat), executions in parts.items():
        # They come newest first, so of two that began in the same millisecond the later one in the list is older.
        first = min(reversed(executions), key=lambda execution: execution.start_time)
        running = any(execution.status == WorkflowExecutionStatus.RUNNING for execution in executions)
        found.append(
            {
                "view": view,
                "chat": chat,
                "title": await _title(client, first),
                "started": first.start_time.isoformat(),
                "open": running or view == INSIDE,  # from inside, another post is always another workflow
            }
        )
    return sorted(found, key=lambda entry: str(entry["started"]), reverse=True)


async def _title(client: Client, first: WorkflowExecution) -> str:
    """Read a conversation's title from its memo or, if it was started without one, the first post in its history."""
    if title := (await first.memo()).get(TITLE):
        return str(title)
    if first.id not in _titles:
        _titles[first.id] = title_memo(await _first_text(client, first))[TITLE]
    return _titles[first.id]


async def _first_text(client: Client, first: WorkflowExecution) -> str:
    """Read the first thing the person wrote: the input of a post's workflow, or a conversation's first update."""
    handle = client.get_workflow_handle(first.id, run_id=first.run_id)
    if first.workflow_type == "PostWorkflow":
        return (await _post_of(client, handle)).text
    async for event in handle.fetch_history_events():
        if event.HasField("workflow_execution_update_accepted_event_attributes"):
            request = event.workflow_execution_update_accepted_event_attributes.accepted_request
            return str(await _read(client, request.input.args.payloads[0], str))
    return "Nothing was posted"


async def conversation(client: Client, view: str, chat: str) -> dict[str, Any] | None:
    """Read a conversation as a person sees it.

    Args:
        client: The connection to Temporal.
        view: ``inside`` or ``outside``: where Temporal goes round the agent.
        chat: The conversation's id.

    Returns:
        The posts and answers, or None when there is no such conversation.
    """
    return await (_from_inside if view == INSIDE else _from_outside)(client, chat)


async def _from_inside(client: Client, chat: str) -> dict[str, Any] | None:
    """From inside, every post is a workflow: read them one after another until there are no more."""
    log: list[dict[str, Any]] = []
    for number in itertools.count(1):
        entries = await _read_post(client, Post(chat, number, "").id)
        if entries is None:
            posts = number - 1
            return {"posts": posts, "busy": log[-1]["kind"] == "user", "open": True, "log": log} if posts else None
        log += entries
    raise AssertionError("unreachable")


async def _read_post(client: Client, workflow_id: str) -> list[dict[str, Any]] | None:
    """Read a post and, once there is one, its response."""
    if workflow_id in _answered:
        return _answered[workflow_id]
    handle = client.get_workflow_handle(workflow_id, result_type=Reply)
    if (status := await _status(handle)) is None:
        return None
    post: Post = await _post_of(client, handle)
    who = {"post": post.number, "model": post.model, "harness": post.harness}
    entries: list[dict[str, Any]] = [{"kind": "user", "text": post.text, **who}]
    if status == WorkflowExecutionStatus.RUNNING:
        return entries
    try:
        answer = (await handle.result()).text
        entries.append({"kind": "assistant", "text": answer, **who})
    except WorkflowFailureError as failure:
        if isinstance(failure.cause, CancelledError):
            entries.append({"kind": STOPPED, "text": STOPPED_TEXT, **who})
        else:
            reason = getattr(failure.cause, "cause", None) or failure.cause
            entries.append({"kind": "error", "text": str(reason), **who})
    _answered[workflow_id] = entries
    return entries


async def _post_of(client: Client, handle: WorkflowHandle[Any, Any]) -> Post:
    """Read the input a post's workflow was started with: the first event of its history."""
    async for event in handle.fetch_history_events():
        payload = event.workflow_execution_started_event_attributes.input.payloads[0]
        post: Post = await _read(client, payload, Post)
        return post
    raise LookupError(f"{handle.id} has no history")


async def _from_outside(client: Client, chat: str) -> dict[str, Any] | None:
    """From outside, the conversation is one workflow, and it keeps the log itself."""
    handle = client.get_workflow_handle(conversation_id(chat))
    if (status := await _status(handle)) is None:
        return None
    return {"open": status == WorkflowExecutionStatus.RUNNING, **await handle.query(ConversationWorkflow.state)}


async def _status(handle: WorkflowHandle[Any, Any]) -> WorkflowExecutionStatus | None:
    """Ask whether a workflow is there, and how it stands.

    Args:
        handle: The workflow's handle.

    Returns:
        Its status, or None when there is no such workflow.
    """
    try:
        return (await handle.describe()).status
    except RPCError as error:
        if error.status == RPCStatusCode.NOT_FOUND:
            return None
        raise


async def steps(client: Client, workflow_id: str, number: int) -> list[dict[str, Any]]:
    """Read what Temporal stored for one post.

    Args:
        client: The connection to Temporal.
        workflow_id: The workflow's id.
        number: The post's number. From outside, the conversation's workflow holds several.

    Returns:
        One entry for each activity, with the result it recorded.
    """
    return [as_step(activity) for activity in (await read_post(client, workflow_id, number)).activities]


async def count_posts(client: Client, view: str, chat: str) -> int:
    """Count a conversation's posts, without asking a worker.

    Args:
        client: The connection to Temporal.
        view: ``inside`` or ``outside``: where Temporal goes round the agent.
        chat: The conversation's id.

    Returns:
        The number of posts, zero when there is no such conversation.
    """
    if view == INSIDE:
        return (await client.count_workflows(f"WorkflowId STARTS_WITH 'post-{chat}-'")).count
    newest = 0
    try:
        async for event in client.get_workflow_handle(conversation_id(chat)).fetch_history_events():
            scheduled = event.activity_task_scheduled_event_attributes
            if scheduled.activity_type.name not in ("", STOP):
                step = await _read(client, scheduled.input.payloads[0], Step)
                newest = max(newest, step.post.number)
    except RPCError as error:
        if error.status != RPCStatusCode.NOT_FOUND:
            raise
    return newest


async def posts(client: Client, limit: int) -> list[tuple[str, str, int]]:
    """List the newest posts.

    Args:
        client: The connection to Temporal.
        limit: The most posts to list.

    Returns:
        The view, the conversation and the number of each.
    """
    found: list[tuple[str, str, int]] = []
    async for execution in client.list_workflows(CONVERSATIONS, limit=limit):
        kind, chat, *number = execution.id.split("-")
        if kind == "post":
            found.append((INSIDE, chat, int(number[0])))
        else:
            found += [(OUTSIDE, chat, place) for place in range(await count_posts(client, OUTSIDE, chat), 0, -1)]
    return found[:limit]


async def _read(client: Client, payload: Payload, kind: type) -> Any:
    """Decode a stored value as the client's converter wrote it: through its codec first, if it has one.

    Args:
        client: The connection to Temporal.
        payload: The value, as Temporal stores it.
        kind: The type it had.

    Returns:
        The value.
    """
    [value] = await client.data_converter.decode([payload], [kind])
    return value
