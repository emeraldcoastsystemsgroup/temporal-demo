"""What the batch workflows, worker and the dashboard share.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

TASK_QUEUE = "statements"
"""The task queue batches and their statements run on."""

STATE_DIR = Path(__file__).parent / "state"
"""Local files that stand in for outside systems. Not part of any workflow's state."""

MAILBOX = STATE_DIR / "mailbox.json"
"""What the pretend mail service received, by batch: requests, and distinct statements sent."""


@dataclass
class BatchRequest:
    """The parent's input.

    Attributes:
        batch_id: The business key, also used as the workflow id.
        count: How many statements to send.
        at_once: How many statements may be open at a time, to protect whatever they call.
        step_seconds: How long each pretend call takes.

    """

    batch_id: str
    count: int
    at_once: int = 100
    step_seconds: float = 0.3


@dataclass
class Statement:
    """A child's input: one customer's statement."""

    batch_id: str
    number: int
    step_seconds: float
