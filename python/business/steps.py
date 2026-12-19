"""How the business workflows run a step: on the right queue, with the standard timeouts and a label.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from temporalio import workflow
from temporalio.exceptions import ActivityError, is_cancelled_exception

with workflow.unsafe.imports_passed_through():
    from blocks.cancel import WAIT_FOR_THE_STEP, cancel_requested, stop_if_cancelled
    from blocks.policy import STEPS_QUEUE, step_options

    from .activities import BY_QUEUE
    from .shared import GENERAL

QUEUE_OF = {activity: queue for queue, activities in BY_QUEUE.items() for activity in activities}


def queue_of(activity: Callable[..., Any]) -> str:
    """Find the task queue a step is asked for on in this run.

    A run's memo may name another general queue under ``steps_queue``, as for every feature (``blocks.policy``). Here
    that names all three queues: what the name has after ``business`` is the ending of each. So ``business-java`` sends
    the steps to the Java workers on ``business-java``, ``business-payments-java`` and ``business-finance-java``
    (``java/business/Steps.java`` reads the memo the same way). A name that does not begin with ``business`` is one
    queue for every step.

    Args:
        activity: The step.

    Returns:
        The queue whose workers offer the step, or the one the run's memo sends its steps to.
    """
    queue = QUEUE_OF[activity]
    named = workflow.memo_value(STEPS_QUEUE, default=None, type_hint=str)
    if not named:
        return queue
    return queue + named.removeprefix(GENERAL) if named.startswith(GENERAL) else named


async def step(summary: str, activity: Callable[..., Any], *args: Any) -> Any:
    """Run one activity, and stop there if the process was cancelled meanwhile, even when the activity finished.

    Args:
        summary: The step's label in the Web UI.
        activity: The activity to run.
        *args: The activity's arguments.

    Returns:
        What the activity returned.
    """
    cancelled_before = cancel_requested()  # steps that run after a cancel take things back: they are not stopped
    result = await step_of_no_return(summary, activity, *args)
    if not cancelled_before:
        stop_if_cancelled()
    return result


async def step_of_no_return(summary: str, activity: Callable[..., Any], *args: Any) -> Any:
    """Run one activity on the queue whose workers offer it. If it finishes, a cancel that came meanwhile is too late.

    There is no limit on how long a step may wait for a worker: while the only worker for a system is away, the step
    waits in its queue.

    Args:
        summary: The step's label in the Web UI.
        activity: The activity to run.
        *args: The activity's arguments.

    Returns:
        What the activity returned.
    """
    options = {**step_options(5, summary), "task_queue": queue_of(activity)}
    return await workflow.execute_activity(activity, args=args, cancellation_type=WAIT_FOR_THE_STEP, **options)


def reason(error: BaseException) -> str:
    """Why a process could not go on, in the words of the system that refused a step.

    Args:
        error: The error that the step ended with.

    Returns:
        The system's own message, or that somebody cancelled the process.
    """
    if is_cancelled_exception(error):
        return "somebody cancelled it"
    cause = error.cause if isinstance(error, ActivityError) else None
    return str(getattr(cause, "message", "") or cause or error)
