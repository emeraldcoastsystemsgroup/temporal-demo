"""What the Live code page, its workers and its tests agree on.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path

STEP_SECONDS = 4.0
"""How long each pretend call of an order takes: long enough to press a button in the middle of it."""

TASK_TIMEOUT = timedelta(seconds=2)
"""How long one decision of a workflow's code may take. Temporal tries a decision that failed again after this time,
so it is also how soon a workflow notices that its code was repaired. The default is 10 s."""


@dataclass(frozen=True)
class Program:
    """One workflow that the page can show. Each has workers and a queue of its own, so a broken edit stays there."""

    name: str
    """The module in this package, and the workflow's file."""
    workflow: str

    @property
    def queue(self) -> str:
        """The task queue of its workers."""
        return f"live-{self.name}"

    @property
    def path(self) -> Path:
        """The file that the page shows and watches."""
        return Path(__file__).parent / f"{self.name}.py"


PROGRAMS = {
    program.name: program
    for program in (
        Program("order", "LiveOrderWorkflow"),
        Program("release", "ReleaseWorkflow"),
        Program("incident", "IncidentWorkflow"),
    )
}
"""The programs, by name."""


@dataclass
class Release:
    """One version of the service, and how it got into production."""

    version: str
    at: float
    """When, in Unix seconds."""
    by: str
    """Who released it, such as "the pipeline"."""


@dataclass
class Evidence:
    """What is known about an incident. Fixed steps collect it, so a model never goes looking by itself."""

    log: list[str]
    releases: list[Release]
    """The releases that were not taken back, newest first. The first one runs now."""
    tried: list[str]
    """The fixes that did not help."""


@dataclass
class Advice:
    """What a model recommends about an incident. It is words, not an action."""

    cause: str
    quote: str
    """The line of the evidence that the model bases it on."""
    fix: str


@dataclass
class Review:
    """What a model says about a change before it is released."""

    risk: str
    advice: str
