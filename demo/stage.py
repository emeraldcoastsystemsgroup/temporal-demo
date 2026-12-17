"""Put the demonstration back to the start: everything that an earlier run may have left broken is put right.

    python -m demo.stage

It switches the model and the carrier on, removes the page's bug from the three programs, closes runs that are still
open, and leaves the checkout working on version 1.4.1 with 1.4.0 before it. The page itself may stay open.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from datetime import datetime

from temporalio.client import Client
from temporalio.service import RPCError

from live.advice import BLAME_SECONDS
from live.shared import PROGRAMS
from live.shop import Shop
from tour.shared import connect

from . import source
from .stories import STORIES

VERSION = "1.4.1"
"""The version the demonstration begins with. It has one release before it, so there is something to go back to."""


async def close_runs(client: Client) -> int:
    """End the runs of the three programs that are still open.

    Args:
        client: The connection to Temporal.

    Returns:
        How many there were.
    """
    names = " OR ".join(f"WorkflowType = '{program.workflow}'" for program in PROGRAMS.values())
    closed = 0
    async for item in client.list_workflows(f"ExecutionStatus = 'Running' AND ({names})"):
        with contextlib.suppress(RPCError):  # it ended by itself in the meantime
            await client.get_workflow_handle(item.id, run_id=item.run_id).terminate("the demonstration starts again")
            closed += 1
    return closed


async def tidy_shop(shop: Shop) -> float:
    """Make the checkout work, on ``VERSION``.

    Args:
        shop: The shop.

    Returns:
        When that version was released, in Unix seconds.
    """
    releases = await shop.releases()
    while len(releases) > 1 and releases[0].version != VERSION:
        await shop.roll_back(releases[0].version)
        releases = await shop.releases()
    await shop.release(VERSION, "the pipeline")
    if await shop.failures(1):
        await shop.restart(f"stage/{time.time()}")
    return (await shop.releases())[0].at


async def main() -> None:
    """Put everything right, and say when the checkout's release stops counting as recent."""
    client = await connect()
    for story in STORIES:
        story(client).switch.set(False)
        source.remove_bug(story.program.path)
    closed = await close_runs(client)
    async with Shop() as shop:
        released = await tidy_shop(shop)
    print("The model and the carrier are on. The programs have no bug.")
    print(f"Open runs closed: {closed}. The checkout runs {VERSION}, and it works.")
    ready = released + BLAME_SECONDS
    if time.time() >= ready:
        print("Ready. The checkout's release is older than 10 minutes, so an incident will not blame it.")
    else:
        print(f"Ready. Until {datetime.fromtimestamp(ready):%H:%M} the release is recent: an incident may blame it.")


if __name__ == "__main__":
    asyncio.run(main())
