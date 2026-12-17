"""Stand in for a slow outside call inside an activity, heartbeating while it waits.

``work()`` is for plain (threaded) activities, ``pause()`` for async ones, and ``heartbeats()`` wraps a real async
call that may be slow, such as a request to a model.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator

from temporalio import activity

HEARTBEAT_EVERY_SECONDS = 0.5
"""How often a step reports that it is alive.

The SDK passes on at most one per 80% of the heartbeat timeout. On Temporal Cloud each one passed on is a billed action.
"""


def work(seconds: float) -> None:
    """Wait ``seconds`` while heartbeating.

    Heartbeats tell the service the worker is alive. They are also how cancellation reaches running code: after
    the workflow is cancelled or terminated, or the activity paused, the SDK raises its cancellation error here.

    Args:
        seconds: How long the outside call is meant to take.
    """
    deadline = time.monotonic() + seconds
    while (left := deadline - time.monotonic()) > 0:
        activity.heartbeat()
        time.sleep(min(HEARTBEAT_EVERY_SECONDS, left))


@contextlib.asynccontextmanager
async def heartbeats() -> AsyncIterator[None]:
    """Heartbeat in the background for as long as the block runs, however slow the call inside it is."""

    async def beat() -> None:
        """Send a heartbeat twice a second until the task is cancelled."""
        while True:
            activity.heartbeat()
            await asyncio.sleep(HEARTBEAT_EVERY_SECONDS)

    task = asyncio.create_task(beat())
    try:
        yield
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def pause(seconds: float) -> None:
    """Wait ``seconds`` while heartbeating, in an async activity.

    Args:
        seconds: How long the outside call is meant to take.
    """
    async with heartbeats():
        await asyncio.sleep(seconds)
