"""What the agent's workflows, activities, worker and the chat page share: names, settings and message types.

The workflow runs the agentic loop itself:

=======================  =================================================================
``ConversationWorkflow``  the conversation, ``chat-<chat>``. Each post is a child workflow
``PostWorkflow``          one post, ``post-<chat>-<number>``: ask the model, run the tools it
                          asks for, ask again, until it answers
``call_model``            an activity: one request to the model
``run_tool``              an activity: one ordinary tool, in the conversation's sandbox
``shop_order``,           activities on a task queue of their own, ``agent-privileged``, after
``shop_decide``           a person agreed
=======================  =================================================================

Large values do not travel in the history: the model's context and long tool output are kept in ``blobs.py``, and
only a ``BlobRef`` and a short preview are passed.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

TASK_QUEUE = "agent"
"""The task queue of the agent's workflows, its model calls and its ordinary tools."""

PRIVILEGED_QUEUE = "agent-privileged"
"""The task queue of the tools that change something in the order system. Only its own worker serves it."""

STATE_DIR = Path(os.environ.get("AGENT_STATE") or Path(__file__).parent / "state")
"""The agent's files: the workspaces, the stored values and the switch below. Not part of any workflow's state."""

MODEL_DOWN = STATE_DIR / "model-down"
"""While this file exists, calls to the model are answered with a 503, so you can watch them being retried."""

WORKSPACES = STATE_DIR / "work"
"""The agent's workspaces: one folder for each conversation. The sandbox sees it as ``/work``."""

STOPPED, STOPPED_TEXT = "stopped", "You stopped this answer."
"""How a conversation shows a post that a person stopped."""

DECLINED = "The person declined this. Do not try it again."
"""What the model is told when a person says no, or nobody answers in time."""

MAX_TURNS = 25
"""A post is stopped after this many calls of the model. A model can go round in circles; a budget ends that."""

APPROVAL_SECONDS = 600
"""How long a person has to answer before the agent's request is declined."""

PREVIEW = 4000
"""The most characters of a tool's output, or of a tool call's arguments, that travel in the history. The rest is
kept in ``blobs.py``, and the history holds a reference to it."""


def privileged_queue(queue: str) -> str:
    """Name the privileged task queue that goes with the agent's task queue.

    ``agent`` has ``agent-privileged``, and another language's ``agent-java`` has ``agent-privileged-java``.

    Args:
        queue: The task queue of the agent's ordinary steps.

    Returns:
        The task queue of its privileged steps.
    """
    if queue.startswith(TASK_QUEUE):
        return PRIVILEGED_QUEUE + queue.removeprefix(TASK_QUEUE)
    return f"{queue}-privileged"


@dataclass
class BlobRef:
    """Where a large value is kept: its SHA-256 in hex, the key epoch it is sealed with, and the conversation."""

    cid: str
    key_epoch: int = 0
    """0: in the clear, as the agent's own values are. ``handles`` seals under epoch n, the key named ``epoch-n``."""
    scope: str = ""
    """The conversation the value belongs to. Each conversation's values are in a folder of their own."""


@dataclass
class Post:
    """One message from a person: the input of the ``PostWorkflow`` that answers it."""

    chat: str
    """The conversation, for example 1216101500."""
    number: int
    text: str
    model: str = ""
    """The model that answers it. Empty for the default."""
    context: BlobRef | None = None
    """The conversation so far, as the model reads it: every message before this post. None for the first post."""

    @property
    def id(self) -> str:
        """post-1216101500-2 is the second post of its conversation, and the id of its workflow."""
        return post_id(self.chat, self.number)

    @property
    def workspace(self) -> Path:
        """The folder the agent works in: the conversation's own, so its files never mix with another's."""
        return workspace(self.chat)


@dataclass
class ToolCall:
    """A tool the model asked for. The arguments are JSON, as the model wrote them."""

    name: str
    arguments: str
    id: str = ""
    """The model's id for the call. The tool's result answers it under the same id."""
    full: BlobRef | None = None
    """All of the arguments, when they are longer than ``PREVIEW``. Then ``arguments`` is their beginning."""


@dataclass
class ToolUse:
    """A tool the model used, what came back, and how long it took: the result of a tool's activity."""

    name: str
    """The tool's name, as ``actions.plain`` says it."""
    input: str
    """What it was given, in a few words: the command, or the file's name."""
    output: str
    """What came back, at most ``PREVIEW`` characters of it."""
    ok: bool
    began: float = 0.0
    """When it began, in Unix seconds."""
    seconds: float = 0.0
    """How long it took, the time a person needed to allow it included."""
    id: str = ""
    """The id of the model's call that it answers."""
    full: BlobRef | None = None
    """All of the output, when it is longer than ``PREVIEW``."""


@dataclass
class ToolRequest:
    """The input of a tool's activity: the conversation it works in, and the call."""

    chat: str
    call: ToolCall


@dataclass
class ModelCall:
    """One call of the model, and how long it took. Temporal stores it, so the times can be compared later."""

    model: str
    began: float
    """When the request left the worker, in Unix seconds."""
    first: float
    """Seconds until the first word. Until then the model reads the context."""
    seconds: float
    """Seconds until the last one."""
    tokens_in: int = 0
    tokens_out: int = 0


@dataclass
class ModelRequest:
    """The input of ``call_model``: where the conversation is, and what is new since the model's last answer."""

    chat: str
    number: int
    """The post's number."""
    turn: int
    """The call's number in the post, from 1."""
    model: str = ""
    context: BlobRef | None = None
    """Every message so far. None before the first post's first call."""
    asked: str = ""
    """What the person wrote, in a post's first call. Empty in the calls after it."""
    results: list[ToolUse] = field(default_factory=list)
    """What the tools gave that the model asked for in its last answer."""


@dataclass
class ModelReply:
    """The result of ``call_model``: what the model answered, and where its context now is."""

    text: str
    tools: list[ToolCall] = field(default_factory=list)
    """The tools it asks for. None when it has answered the person."""
    thinking: str = ""
    """What it thought before it answered, at most ``PREVIEW`` characters of it."""
    sent: BlobRef | None = None
    """The request exactly as it was sent: the instructions, the tools on offer and every message."""
    context: BlobRef | None = None
    """Every message after this call: the ones it was sent, and its own answer."""
    call: ModelCall | None = None


@dataclass
class Reply:
    """The result of a post: the response, what it took, and the conversation as the next post continues it."""

    text: str
    turns: int
    tokens_in: int = 0
    tokens_out: int = 0
    context: BlobRef | None = None


@dataclass
class Entry:
    """One line of a conversation as a person sees it. ``kind`` is user, assistant, error or stopped."""

    kind: str
    text: str
    post: int
    model: str = ""


@dataclass
class Conversation:
    """What the conversation's workflow remembers, and hands to its next run."""

    chat: str
    posts: int = 0
    log: list[Entry] = field(default_factory=list)
    idle_timeout_seconds: int = 86_400
    context: BlobRef | None = None
    """Every message the model has read so far, for the next post."""


def conversation_id(chat: str) -> str:
    """Name the workflow of a conversation.

    Args:
        chat: The conversation's id.

    Returns:
        The workflow's id.
    """
    return f"chat-{chat}"


def post_id(chat: str, number: int) -> str:
    """Name the workflow of one post.

    Args:
        chat: The conversation's id.
        number: The post's number, from 1.

    Returns:
        The workflow's id.
    """
    return f"post-{chat}-{number}"


def workspace(chat: str) -> Path:
    """Find a conversation's workspace. Tests move it, so it is looked up each time.

    Args:
        chat: The conversation's id.

    Returns:
        The folder.
    """
    return WORKSPACES / chat
