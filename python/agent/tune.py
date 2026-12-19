"""Check every month whether another model would do the agent's work as well and faster, and make it the default.

    python -m agent.tune on        from now on, on the first of every month at 03:00 America/Chicago time
    python -m agent.tune off
    python -m agent.tune now       check once, now

The check takes the newest turns of the default model, gives their inputs to the other models, and follows the rule in
``analysis.choose``. It uses the models on this computer, which cost nothing, or the ones that ``AGENT_CHECK_MODELS``
in ``.env`` names. Of several better models the fastest wins. A Temporal Schedule starts it, so nothing
has to run for a month to wait for the next one, and a check that the computer slept through is made up for within a
week.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.client import (
    Client,
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleAlreadyRunningError,
    ScheduleCalendarSpec,
    ScheduleOverlapPolicy,
    SchedulePolicy,
    ScheduleRange,
    ScheduleSpec,
)
from temporalio.common import WorkflowIDConflictPolicy
from temporalio.exceptions import ChildWorkflowError
from temporalio.service import RPCError, RPCStatusCode

from blocks.policy import STEPS_QUEUE, step_options
from tour.shared import connect

with workflow.unsafe.imports_passed_through():
    from . import rerun
    from .compare import CompareWorkflow, Comparison
    from .rerun import DefaultChoice
from .shared import TASK_QUEUE

SCHEDULE_ID = "agent-model-check"
"""The schedule's name."""

CHECK_ID = "model-check"
"""The id of the workflows it starts. The schedule adds the time."""

MOST_TURNS = 10
"""How many recorded turns a check uses."""

TIMES = 3
"""How often each model gets each of them."""


@dataclass
class CheckRequest:
    """How thorough a check is."""

    most_turns: int = MOST_TURNS
    times: int = TIMES


@dataclass
class CheckReport:
    """What a check decided."""

    model: str = ""
    """The default after the check."""
    changed: bool = False
    turns: int = 0
    why: list[str] = field(default_factory=list)
    """The decision about each of the other models."""


@workflow.defn
class CheckModelsWorkflow:
    """Compare every model with the default on its newest turns, and make the best one the default."""

    @workflow.run
    async def run(self, request: CheckRequest) -> CheckReport:
        """Compare the models one after another. Each comparison is a workflow of its own, so each can be opened.

        Args:
            request: How thorough to be.

        Returns:
            The default after the check, and the reasons.
        """
        report = CheckReport(model=await workflow.execute_activity(rerun.current_default, **step_options(5)))
        allowed = await workflow.execute_activity(rerun.models_to_check, **step_options(5))
        if report.model not in allowed:
            report.why.append("The default model is not one the check may use; AGENT_CHECK_MODELS in .env can name it.")
            return report
        turns = await workflow.execute_activity(
            rerun.latest_turns,
            args=[report.model, request.most_turns],
            **step_options(120, "Find the newest turns"),
        )
        report.turns = len(turns)
        if not turns:
            report.why.append("The default model has no recorded turn to compare the others on.")
            return report
        better: list[tuple[float, DefaultChoice]] = []
        # A child has a memo of its own: tell it too where this run's steps are asked for (``blocks.policy``).
        elsewhere = workflow.memo_value(STEPS_QUEUE, default=None, type_hint=str)
        for model in allowed:
            if model == report.model:
                continue
            try:
                found = await workflow.execute_child_workflow(
                    CompareWorkflow.run,
                    Comparison(model, turns=turns, times=request.times),
                    id=f"{workflow.info().workflow_id}-{len(report.why) + 1}",
                    memo={STEPS_QUEUE: elsewhere} if elsewhere else None,
                )
            except ChildWorkflowError as error:
                report.why.append(f"{model} could not be compared: {error.cause or error}")
                continue
            report.why.append(found.why)
            if found.replace:
                better.append((found.summaries[1].seconds, DefaultChoice(model, found.why)))
        if better:
            _, choice = min(better, key=lambda entry: entry[0])
            await workflow.execute_activity(
                rerun.set_default, choice, **step_options(5, f"Make {choice.model} the default")
            )
            report.model, report.changed = choice.model, True
        return report


def define() -> Schedule:
    """Describe the schedule: the first of every month at 03:00 America/Chicago time.

    Returns:
        The schedule, for ``Client.create_schedule``.
    """
    first = ScheduleCalendarSpec(day_of_month=[ScheduleRange(1)], hour=[ScheduleRange(3)])
    return Schedule(
        action=ScheduleActionStartWorkflow(CheckModelsWorkflow.run, CheckRequest(), id=CHECK_ID, task_queue=TASK_QUEUE),
        spec=ScheduleSpec(calendars=[first], time_zone_name="America/Chicago"),
        policy=SchedulePolicy(overlap=ScheduleOverlapPolicy.SKIP, catchup_window=timedelta(days=7)),
    )


async def switch(client: Client, on: bool) -> None:
    """Switch the monthly check on or off.

    Args:
        client: The connection to Temporal.
        on: Whether it should be on.
    """
    if on:
        try:
            await client.create_schedule(SCHEDULE_ID, define())
        except ScheduleAlreadyRunningError:
            await client.get_schedule_handle(SCHEDULE_ID).unpause()
        return
    try:
        await client.get_schedule_handle(SCHEDULE_ID).delete()
    except RPCError as error:
        if error.status != RPCStatusCode.NOT_FOUND:
            raise


async def state(client: Client) -> dict[str, Any]:
    """Say whether the monthly check is on.

    Args:
        client: The connection to Temporal.

    Returns:
        Whether it is on, and when the next check is.
    """
    try:
        description = await client.get_schedule_handle(SCHEDULE_ID).describe()
    except RPCError as error:
        if error.status == RPCStatusCode.NOT_FOUND:
            return {"on": False, "next": None}
        raise
    upcoming = description.info.next_action_times
    return {"on": not description.schedule.state.paused, "next": upcoming[0].isoformat() if upcoming else None}


async def check_now(client: Client, request: CheckRequest | None = None) -> str:
    """Start a check now, whether or not the schedule is on. One at a time: a second request joins the first.

    Args:
        client: The connection to Temporal.
        request: How thorough to be.

    Returns:
        The workflow's id.
    """
    handle = await client.start_workflow(
        CheckModelsWorkflow.run,
        request or CheckRequest(),
        id=f"{CHECK_ID}-now",
        task_queue=TASK_QUEUE,
        id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
    )
    return handle.id


async def main() -> None:
    """Switch the monthly check on or off, or check once, from the command line."""
    parser = argparse.ArgumentParser(description="Choose the agent's default model by its record.")
    parser.add_argument("step", choices=["on", "off", "now"])
    step = parser.parse_args().step
    client = await connect()
    if step == "now":
        workflow_id = await check_now(client)
        report = await client.get_workflow_handle_for(CheckModelsWorkflow.run, workflow_id).result()
        print(f"default: {report.model}", *report.why, sep="\n")
        return
    await switch(client, step == "on")
    print(f"{SCHEDULE_ID}: {step}")


if __name__ == "__main__":
    asyncio.run(main())
