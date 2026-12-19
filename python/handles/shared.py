"""What the handles workflow, its activity, its worker and its starter share.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import os
import re
from pathlib import Path

from agent.shared import BlobRef as BlobRef  # the handle, as the agent's store writes it

TASK_QUEUE = "handles"
"""The beginning of every agent's task queue: agent a's worker polls ``handles-a``."""

WORKFLOW = "HandleWorkflow"
"""The workflow's name, the same in every language."""

AGENTS = ("a", "b")
"""The demo's two agents. Any name that ``AGENT`` allows is one."""

AGENT = re.compile(r"\A[a-z][a-z0-9]{0,39}\Z")
"""What an agent may be called: it is part of a folder's name, a task queue's and an environment variable's."""

STATE_DIR = Path(os.environ.get("HANDLES_STATE") or Path(__file__).parent / "state")
"""The sealed values (``blobs/<agent>/``) and the demo's key files (``keys/<agent>.key``). Java reads the same."""


def task_queue(agent: str) -> str:
    """Name the task queue of one agent's worker: ``handles-a``.

    Args:
        agent: The agent.

    Returns:
        The task queue.
    """
    return f"{TASK_QUEUE}-{agent}"


def workflow_id(task: BlobRef) -> str:
    """Name the run that works on a handle: ``handles-a-<the first 12 of its name>``.

    Args:
        task: The handle.

    Returns:
        The workflow's id.
    """
    return f"{TASK_QUEUE}-{task.scope}-{task.cid[:12]}"


def report(text: str) -> str:
    """Do the activity's small piece of work on the plaintext: count its words and name the longest.

    Args:
        text: The plaintext.

    Returns:
        The report, for example ``4 words, the longest: pancakes``.
    """
    words = text.split()
    longest = max(words, key=len) if words else ""
    return f"{len(words)} words, the longest: {longest}"
