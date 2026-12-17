"""Create and remove the report's schedule.

    python -m reports.schedule create                 every night at 02:00 America/Chicago time
    python -m reports.schedule create --every 10      every 10 seconds, for a demonstration
    python -m reports.schedule delete

Pause, trigger and backfill are calls on the schedule's handle, or ``bin/temporal schedule toggle|trigger|backfill``.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import timedelta

from temporalio.client import (
    Client,
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleAlreadyRunningError,
    ScheduleCalendarSpec,
    ScheduleHandle,
    ScheduleIntervalSpec,
    ScheduleOverlapPolicy,
    SchedulePolicy,
    ScheduleRange,
    ScheduleSpec,
)
from temporalio.service import RPCError, RPCStatusCode

from tour.shared import connect

from .shared import SCHEDULE_ID, TASK_QUEUE, WORKFLOW_ID, ReportRequest
from .workflows import ReportWorkflow


def define(every_seconds: float | None = None) -> Schedule:
    """Describe the schedule: every night at 02:00 America/Chicago time, or every few seconds.

    If one run is still going when the next is due, the next is skipped. After an outage, runs missed in the last
    hour are made up and older ones are not. Both are choices cron does not offer.

    Args:
        every_seconds: The interval. Without one, the report runs every night at 02:00 America/Chicago time.

    Returns:
        The schedule, for ``Client.create_schedule``.
    """
    if every_seconds:
        spec = ScheduleSpec(intervals=[ScheduleIntervalSpec(every=timedelta(seconds=every_seconds))])
    else:
        spec = ScheduleSpec(calendars=[ScheduleCalendarSpec(hour=[ScheduleRange(2)])], time_zone_name="America/Chicago")
    return Schedule(
        action=ScheduleActionStartWorkflow(
            ReportWorkflow.run, ReportRequest("Orders to date"), id=WORKFLOW_ID, task_queue=TASK_QUEUE
        ),
        spec=spec,
        policy=SchedulePolicy(overlap=ScheduleOverlapPolicy.SKIP, catchup_window=timedelta(hours=1)),
    )


async def create(client: Client, every_seconds: float | None = None) -> ScheduleHandle:
    """Create the schedule, replacing one that is already there.

    Args:
        client: The connection to Temporal.
        every_seconds: The interval. Without one, the report runs every night at 02:00 America/Chicago time.

    Returns:
        The schedule's handle.
    """
    try:
        return await client.create_schedule(SCHEDULE_ID, define(every_seconds))
    except ScheduleAlreadyRunningError:
        await delete(client)
        return await client.create_schedule(SCHEDULE_ID, define(every_seconds))


async def delete(client: Client) -> None:
    """Remove the schedule if it exists. Reports already started finish.

    Args:
        client: The connection to Temporal.
    """
    try:
        await client.get_schedule_handle(SCHEDULE_ID).delete()
    except RPCError as error:
        if error.status != RPCStatusCode.NOT_FOUND:
            raise


async def main() -> None:
    """Create or delete the schedule from the command line."""
    parser = argparse.ArgumentParser(description="Manage the report's schedule.")
    parser.add_argument("step", choices=["create", "delete"])
    parser.add_argument(
        "--every", type=float, default=None, help="seconds between runs; default: nightly at 02:00 America/Chicago time"
    )
    args = parser.parse_args()
    client = await connect()
    await (create(client, args.every) if args.step == "create" else delete(client))
    print(f"{SCHEDULE_ID}: {args.step}d")


if __name__ == "__main__":
    asyncio.run(main())
