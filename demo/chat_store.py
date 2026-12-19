"""Read conversations with the agent back from Temporal: which there are, what was said, what each step stored.

A conversation is one workflow, ``chat-<chat>``, which keeps the log; each post is a child workflow,
``post-<chat>-<number>``, whose history has every model call and every tool.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from collections import defaultdict
from typing import Any

from temporalio.api.common.v1 import Payload
from temporalio.client import Client, WorkflowExecution, WorkflowExecutionStatus, WorkflowHandle
from temporalio.service import RPCError, RPCStatusCode

from agent.history import as_step, read_post
from agent.shared import Conversation, conversation_id, post_id
from agent.start import TITLE, title_memo
from agent.workflows import ConversationWorkflow

CONVERSATIONS = "WorkflowType = 'ConversationWorkflow'"
"""The workflows that hold conversations, as a search the Temporal Service answers."""

POSTS = "WorkflowType = 'PostWorkflow'"
"""The workflows of the posts."""

_titles: dict[str, str] = {}
"""Titles that had to be read from a history, by workflow id."""


async def conversations(client: Client, limit: int) -> list[dict[str, Any]]:
    """List the conversations Temporal still has, with one search.

    A conversation that started afresh (continue-as-new) has several runs under one id; they are one conversation.

    Args:
        client: The connection to Temporal.
        limit: The most workflows to look at, newest first.

    Returns:
        Each conversation's id, title, beginning and state, newest first.
    """
    runs: dict[str, list[WorkflowExecution]] = defaultdict(list)
    async for execution in client.list_workflows(CONVERSATIONS, limit=limit):
        runs[execution.id.removeprefix("chat-")].append(execution)
    found = []
    for chat, executions in runs.items():
        # They come newest first, so of two that began in the same millisecond the later one in the list is older.
        first = min(reversed(executions), key=lambda execution: execution.start_time)
        found.append(
            {
                "chat": chat,
                "title": await _title(client, first),
                "started": first.start_time.isoformat(),
                "open": any(execution.status == WorkflowExecutionStatus.RUNNING for execution in executions),
            }
        )
    return sorted(found, key=lambda entry: str(entry["started"]), reverse=True)


async def _title(client: Client, first: WorkflowExecution) -> str:
    """Read a conversation's title from its memo or, if it was started without one, its first post."""
    if title := (await first.memo()).get(TITLE):
        return str(title)
    if first.id not in _titles:
        _titles[first.id] = title_memo(await _first_text(client, first))[TITLE]
    return _titles[first.id]


async def _first_text(client: Client, first: WorkflowExecution) -> str:
    """Read the first thing the person wrote: the conversation's first update."""
    handle = client.get_workflow_handle(first.id, run_id=first.run_id)
    async for event in handle.fetch_history_events():
        if event.HasField("workflow_execution_update_accepted_event_attributes"):
            request = event.workflow_execution_update_accepted_event_attributes.accepted_request
            return str(await _read(client, request.input.args.payloads[0], str))
    return "Nothing was posted"


async def conversation(client: Client, chat: str) -> dict[str, Any] | None:
    """Read a conversation as a person sees it. A worker answers: the log is the workflow's own state.

    Args:
        client: The connection to Temporal.
        chat: The conversation's id.

    Returns:
        The posts and answers, whether an answer is on its way and whether the conversation is still open, or None
        when there is no such conversation.
    """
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


async def steps(client: Client, chat: str, number: int) -> list[dict[str, Any]]:
    """Read what Temporal stored for one post: one entry for each model call and each tool.

    Args:
        client: The connection to Temporal.
        chat: The conversation's id.
        number: The post's number.

    Returns:
        One entry for each activity, with the result it recorded.
    """
    return [as_step(activity) for activity in (await read_post(client, post_id(chat, number), number)).activities]


async def count_posts(client: Client, chat: str) -> int:
    """Count a conversation's posts from its newest run's history, without asking a worker.

    Args:
        client: The connection to Temporal.
        chat: The conversation's id.

    Returns:
        The number of posts, zero when there is no such conversation.
    """
    newest = 0
    try:
        async for event in client.get_workflow_handle(conversation_id(chat)).fetch_history_events():
            if event.HasField("workflow_execution_started_event_attributes"):
                payload = event.workflow_execution_started_event_attributes.input.payloads[0]
                newest = (await _read(client, payload, Conversation)).posts
            elif event.HasField("workflow_execution_update_accepted_event_attributes"):
                accepted = event.workflow_execution_update_accepted_event_attributes.accepted_request
                newest += accepted.input.name == "post"
    except RPCError as error:
        if error.status != RPCStatusCode.NOT_FOUND:
            raise
    return newest


async def posts(client: Client, limit: int) -> list[tuple[str, int]]:
    """List the newest posts.

    Args:
        client: The connection to Temporal.
        limit: The most posts to list.

    Returns:
        The conversation and the number of each.
    """
    found: list[tuple[str, int]] = []
    async for execution in client.list_workflows(POSTS, limit=limit):
        chat, _, number = execution.id.removeprefix("post-").rpartition("-")
        found.append((chat, int(number)))
    return found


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
