"""What the busy queues' workflows, workers and demonstrations agree on.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from dataclasses import dataclass

QUEUES = {"jobs": "busy-jobs", "quotes": "busy-quotes"}
"""The queue of each kind of work."""

JOB_SECONDS = 0.2
"""How long one job takes."""

PARTNER = "services/state/partner.sock"
"""Where the partner's service listens, on this computer."""


@dataclass
class Job:
    """A piece of work that only takes time."""

    customer: str
    number: int


@dataclass
class Quote:
    """A price to ask the partner for. Its service takes only a few requests a second."""

    batch: str
    number: int
