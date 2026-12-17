"""What a cancel does to a step that changes another system.

By default a cancelled workflow moves on at once, while the step it was waiting for may still be running: a refund
could reach the bank before the charge. ``WAIT_FOR_THE_STEP`` waits until the step has stopped.

A step may also finish before it hears of the cancel. Its result is then returned as usual, and nothing raises the
cancel any more: ``stop_if_cancelled`` does.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio

from temporalio import workflow

WAIT_FOR_THE_STEP = workflow.ActivityCancellationType.WAIT_CANCELLATION_COMPLETED
"""On a cancel, wait until the step has stopped, so that whatever takes it back comes after it."""


def cancel_requested() -> bool:
    """Whether somebody has asked to cancel this workflow."""
    return workflow.cancellation_reason() is not None


def stop_if_cancelled() -> None:
    """Raise a cancel that came while a step ran and did not stop it.

    Raises:
        asyncio.CancelledError: Somebody has asked to cancel this workflow.
    """
    if cancel_requested():
        raise asyncio.CancelledError("cancelled while a step was finishing")
