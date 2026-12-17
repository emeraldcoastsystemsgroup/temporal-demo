"""What n8n, the workflow and the activities pass to each other.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

TASK_QUEUE = "n8n"


@dataclass
class Request:
    """The web request that started a run, so it can be sent again."""

    method: str
    path: str
    body: Any = None


@dataclass
class Start:
    """One run of an n8n workflow: the request, and the name of its first node."""

    request: Request
    node: str


@dataclass
class Finished:
    """One node that ran: what it gave, or the error it ended with. ``next`` is the node that follows, if any."""

    node: str
    output: Any = None
    error: dict[str, str] | None = None
    next: str | None = None


@dataclass
class Again:
    """A run to send to n8n again, with what is recorded of it."""

    request: Request
    finished: list[Finished] = field(default_factory=list)
