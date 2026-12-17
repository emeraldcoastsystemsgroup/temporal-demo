"""Names the report worker, the schedule and the dashboard share.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from dataclasses import dataclass

TASK_QUEUE = "reports"
"""The task queue reports run on."""

SCHEDULE_ID = "nightly-report"
"""The schedule's name. There is only one: ``schedule.create`` replaces it, so reports never run twice."""

WORKFLOW_ID = "report"
"""Each run's workflow id starts with this; the service adds the time the run was due."""


@dataclass
class ReportRequest:
    """The workflow's input."""

    title: str
    step_seconds: float = 1.0
