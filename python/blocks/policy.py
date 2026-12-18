"""Standard settings for running a step (an activity) from a workflow.

Every activity needs a timeout: it is how Temporal notices a lost attempt. A heartbeat timeout notices a dead
worker in seconds; the retry policy says what happens after a failure. Declaring them once keeps every workflow
in the project consistent.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from temporalio.common import RetryPolicy

STEP_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=10),
)
"""Retry a failed step after 1 s, then 2, 4, 8, then every 10 s, with no attempt limit.

Written in code, enforced by the Temporal Service: no worker runs a retry loop.
"""

HEARTBEAT_TIMEOUT = timedelta(seconds=3)
"""A step that stops heartbeating this long is treated as lost (its worker died) and is retried elsewhere."""


def step_options(seconds: float, summary: str | None = None) -> dict[str, Any]:
    """Keyword arguments for ``workflow.execute_activity`` for a step expected to take ``seconds``.

    ``summary`` labels the step in the history: the Temporal Web UI and this project's watch screen show it.

    Args:
        seconds: How long one attempt of the step is expected to take.
        summary: The step's label in the Web UI.

    Returns:
        The timeouts, the retry policy and the label.
    """
    options: dict[str, Any] = {
        "start_to_close_timeout": timedelta(seconds=seconds + 10),
        "heartbeat_timeout": HEARTBEAT_TIMEOUT,
        "retry_policy": STEP_RETRY,
    }
    if summary:
        options["summary"] = summary
    return options


def limited_options(seconds: float, tries: int, summary: str | None = None) -> dict[str, Any]:
    """Make the same options for a step that the workflow can do without: it gives up after a few tries.

    Args:
        seconds: How long one attempt of the step is expected to take.
        tries: How many attempts it gets.
        summary: The step's label in the Web UI.

    Returns:
        The timeouts, the retry policy and the label.
    """
    retry = RetryPolicy(initial_interval=STEP_RETRY.initial_interval, backoff_coefficient=2.0, maximum_attempts=tries)
    return {**step_options(seconds, summary), "retry_policy": retry}
