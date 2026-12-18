"""What the agent's workflows, activities, harness and the chat page share: names, settings and message types.

The same harness is wrapped in two ways:

=============  ======================  ==============================================
view           the workflow is         the activity is
=============  ======================  ==============================================
from inside    one post                one agentic turn: a model call and its tools
from outside   the whole conversation  one post, from the question to the response
=============  ======================  ==============================================

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import os
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path

TASK_QUEUE = "agent"
"""The task queue both views run on."""

INSIDE, OUTSIDE = "inside", "outside"
"""The two views."""

STATE_DIR = Path(os.environ.get("AGENT_STATE") or Path(__file__).parent / "state")
"""The harness's files, and the switch below. Not part of any workflow's state."""

MODEL_DOWN = STATE_DIR / "model-down"
"""While this file exists, calls to the model are answered with a 503, so you can watch them being retried."""

WORKSPACES = STATE_DIR / "work"
"""The agent's workspaces: one folder for each conversation. The sandbox sees them as ``/work``."""

HARNESS_SOCKET = STATE_DIR / "run" / "harness.sock"
"""The harness's API. A socket file, so only this computer's user can reach it."""

GATEWAY_SOCKET = STATE_DIR / "run" / "gateway.sock"
"""The way out of the harness's sandbox: the model and the order system."""

RUNNER_SOCKET = STATE_DIR / "runner.sock"
"""Where the harnesses that are programs are started from (``runner.py``). No sandbox sees it."""

STOPPED, STOPPED_TEXT = "stopped", "You stopped this answer."
"""How a conversation shows a post that a person stopped."""

SAID = {"user", "assistant"}
"""The lines of a conversation that somebody said. The others tell what became of a post."""

OPENCODE_ID = "opencode"
"""The harness that comes with this project. It answers every post that names no other one."""

FORGETFUL = frozenset({"cline"})
"""Harnesses that start every post afresh, and get the whole conversation so far as text."""

MOST_HANDED_OVER = 20_000
"""How many characters of a conversation one harness hands over to another. The newest count."""

DECLINED = "The person declined this. Do not try it again."
"""What the agent is told when a person says no."""

MAX_TURNS = 25
"""A post is stopped after this many agentic turns. A model can go round in circles; a budget ends that."""

APPROVAL_SECONDS = 600
"""How long a person has to answer before the agent's request is declined."""


@dataclass
class Post:
    """One message from a person, and the input of the workflow that answers it."""

    chat: str
    """The conversation, for example 1216101500."""
    number: int
    text: str
    view: str = INSIDE
    model: str = ""
    """The model that answers it. Empty for the harness's default."""
    harness: str = ""
    """The harness that answers it. Empty for the one that comes with the project."""
    before: str = ""
    """What was said before that this harness does not know, as ``handed_over`` writes it."""

    @property
    def prompt(self) -> str:
        """What the harness gets: the text, after anything it has missed."""
        return f"{self.before}{self.text}"

    @property
    def id(self) -> str:
        """post-1216101500-2 is the second post of its conversation. From inside, this is the workflow's id."""
        return f"post-{self.chat}-{self.number}"

    @property
    def session(self) -> str:
        """The harness's own id for the conversation. The harness keeps the conversation's memory."""
        return f"ses_{self.view}_{self.chat}"

    @property
    def workspace(self) -> Path:
        """The folder the agent works in: the conversation's own, so its files never mix with another's."""
        return WORKSPACES / f"{self.view}-{self.chat}"

    @property
    def message_id(self) -> str:
        """The harness's id for this message. Sending the same id again does not add the message again."""
        return f"msg_{self.view}_{self.chat}_{self.number}"


@dataclass
class Ask:
    """Something the agent may only do if a person agrees."""

    id: str
    what: str


@dataclass
class Answer:
    """What the person decided about an ``Ask``."""

    id: str
    approved: bool


@dataclass
class Step:
    """The input of either activity. ``turn`` is used from inside only."""

    post: Post
    turn: int = 1
    answers: list[Answer] = field(default_factory=list)


@dataclass
class ToolUse:
    """A tool the model used in a turn, what came back, and how long it took."""

    name: str
    input: str
    output: str
    ok: bool
    began: float = 0.0
    """When it began, in Unix seconds. Zero when the harness did not say."""
    seconds: float = 0.0
    """How long it took, the time a person needed to allow it included."""


@dataclass
class ModelCall:
    """One call of the model, and how long it took. Temporal stores it, so the times can be compared later."""

    model: str
    began: float
    """When the request left the harness, in Unix seconds."""
    first: float
    """Seconds until the first word. Until then the model reads the context."""
    seconds: float
    """Seconds until the last one."""
    tokens_in: int = 0
    tokens_out: int = 0


@dataclass
class Outcome:
    """What either activity returns, and Temporal stores.

    ``context`` is what the model was sent, as the text of the request, unchanged. It is stored and shown; nothing
    reads it back into the agent.
    """

    status: str
    """more: the agent wants another turn. done: it has answered. asks: a person must decide first."""
    context: str = ""
    response: str = ""
    tools: list[ToolUse] = field(default_factory=list)
    asks: list[Ask] = field(default_factory=list)
    model_calls: int = 0
    tokens_in: int = 0
    tokens_out: int = 0
    calls: list[ModelCall] = field(default_factory=list)
    """Each call of the model by itself. The numbers above are their sums."""


@dataclass
class Reply:
    """The result of a post: the response, and what it took."""

    text: str
    turns: int
    tokens_in: int = 0
    tokens_out: int = 0


@dataclass
class Entry:
    """One line of a conversation as a person sees it. ``kind`` is user, assistant or error."""

    kind: str
    text: str
    post: int
    model: str = ""
    harness: str = ""


@dataclass
class Conversation:
    """What the conversation's workflow remembers, and hands to its next run. The harness remembers the rest."""

    chat: str
    posts: int = 0
    log: list[Entry] = field(default_factory=list)
    idle_timeout_seconds: int = 86_400


def conversation_id(chat: str) -> str:
    """Name the workflow of a conversation seen from outside.

    Args:
        chat: The conversation's id.

    Returns:
        The workflow's id.
    """
    return f"chat-{chat}"


def handed_over(log: Sequence[Entry], harness: str) -> str:
    """Write down what a harness has missed of a conversation, for a post that it answers next.

    Each harness remembers its own posts. When another one goes on with the conversation, it has to be told the rest.

    Args:
        log: The conversation so far.
        harness: The harness that goes on.

    Returns:
        What comes before the next post's text. Nothing when the harness was there all along.
    """
    spoke = [place for place, entry in enumerate(log) if (entry.harness or OPENCODE_ID) == (harness or OPENCODE_ID)]
    known = [] if harness in FORGETFUL else spoke
    missed = [entry for entry in log[known[-1] + 1 if known else 0 :] if entry.kind in SAID]
    if not missed:
        return ""
    lines = [f"{'The person' if entry.kind == 'user' else 'The assistant'}: {entry.text}" for entry in missed]
    said = "\n\n".join(lines)[-MOST_HANDED_OVER:]
    return f"## The conversation so far\n\n{said}\n\n## The person's next message\n\n"
