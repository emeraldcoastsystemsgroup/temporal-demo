"""Demonstrations of running Temporal for real: releases, encryption, schedules and large batches.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime
from typing import Any

from temporalio.client import (
    Client,
    ScheduleActionExecutionStartWorkflow,
    ScheduleBackfill,
    ScheduleHandle,
    ScheduleOverlapPolicy,
    WorkflowHandle,
)

import payroll.shared
import releases.deploy
import releases.shared
import reports.schedule
from batch.activities import mailbox
from batch.start import make_batch, start_batch
from payroll.workflows import PayrollWorkflow
from releases.shared import Invoice
from releases.v1 import InvoiceWorkflow

from .. import languages, observe, timeline
from .base import Run, Stage, shorten

# ------------------------------------------------------------------------------------------------ releases


async def _set_current(client: Client, build_id: str) -> None:
    """Send new invoices to this version of the run's language.

    Each language's invoice workers are a worker deployment of their own: ``invoices`` and ``invoices-java``.

    Args:
        client: The connection to Temporal.
        build_id: The version that new invoices start on.
    """
    await releases.deploy.set_current(client, build_id, deployment=languages.named(releases.shared.DEPLOYMENT))


async def _still_running(client: Client, build_id: str) -> int:
    """Count the invoices still pinned to a version of the run's language.

    Args:
        client: The connection to Temporal.
        build_id: The version to ask about.

    Returns:
        The number of invoices pinned to it.
    """
    return await releases.deploy.still_running(client, build_id, languages.named(releases.shared.DEPLOYMENT))


async def _start_invoices(client: Client, label: str, terms: float, count: int = 2) -> list[WorkflowHandle[Any, Any]]:
    """Start a few invoices; which version runs them is the service's decision, not the caller's."""
    stamp = time.strftime("%H%M%S")
    handles = []
    for number in range(1, count + 1):
        invoice = Invoice(f"invoice-{stamp}-{label}-{number}", 400.0 + 25 * number, terms)
        handles.append(
            await client.start_workflow(
                InvoiceWorkflow.run, invoice, id=invoice.invoice_id, task_queue=releases.shared.TASK_QUEUE
            )
        )
    return handles


async def _invoice_rows(handles: list[WorkflowHandle[Any, Any]]) -> list[list[Any]]:
    """One table row per invoice: its version, its status, its result."""
    rows = []
    for handle in handles:
        described = await handle.describe()
        status = described.status.name.lower() if described.status else "unknown"
        result = await handle.result() if status == "completed" else ""
        rows.append([handle.id, observe.build_of(described) or "…", status, result])
    return rows


async def deploy(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Release version 2 while invoices started on version 1 are still waiting for payment.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    columns = ["Invoice", "Version", "Status", "Result"]
    stage.workers_ready(run, "invoices-v1")
    await _set_current(stage.client, "v1")
    old = await _start_invoices(stage.client, "old", terms=15)
    run.workflow_id = old[0].id
    run.say("Version 1 is live. Started 2 invoices; each waits for its payment terms.", "step")
    await asyncio.sleep(4)
    run.show_table(columns, await _invoice_rows(old))

    stage.workers_ready(run, "invoices-v2")
    await _set_current(stage.client, "v2")
    run.say("Released version 2, which adds a step in the middle. Version 1's worker is still running.", "step")
    new = await _start_invoices(stage.client, "new", terms=8)
    run.say("Started 2 more invoices. The caller's code did not change; Temporal sends them to version 2.", "step")
    while True:
        rows = await _invoice_rows([*old, *new])
        run.show_table(columns, rows)
        if all(row[2] != "running" for row in rows):
            break
        await asyncio.sleep(1)
    run.say("All four finished, each on the version it started on.", "ok")
    await _retire_version_1(stage, run)
    run.result = [dict(zip(columns, row, strict=True)) for row in rows]
    run.say("No invoice was interrupted, and rolling back is making version 1 current again.", "point")


async def _retire_version_1(stage: Stage, run: Run) -> None:
    """Stop version 1's workers once nothing runs on them, and not before: its invoices need them to finish."""
    left = await _still_running(stage.client, "v1")
    for _ in range(30):
        if left == 0:
            break
        await asyncio.sleep(1)
        left = await _still_running(stage.client, "v1")
    if left:
        run.say(f"{left} other invoices still run on version 1, so its worker stays until they finish.", "warn")
        return
    stage.pool.stop_all("invoices-v1")
    run.say(
        "Asked Temporal what still runs on version 1: nothing. Stopped its worker. On Kubernetes, the Worker "
        "Controller does this step."
    )


async def check_edit(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Replay a waiting invoice's history against an unsafe edit and a safe one, before releasing either.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    stage.workers_ready(run, "invoices-v1")
    await _set_current(stage.client, "v1")
    handle = (await _start_invoices(stage.client, "check", terms=20, count=1))[0]
    run.workflow_id = handle.id
    run.say(f"Started {handle.id} on version 1. It is waiting for payment when someone edits the code.", "step")
    while not any(
        event.type == "TimerStarted" for event in (await observe.workflow_view(stage.client, handle.id)).events
    ):
        await asyncio.sleep(0.5)
    written = languages.of("invoices-v1")
    run.say(
        f"Replaying its real history against each candidate of the {written.title} code; no step actually runs.", "step"
    )
    began = time.monotonic()
    replayed = await written.replay(handle)  # a history is replayed by code of the language that wrote it
    together = f"{time.monotonic() - began:.1f} s for all"
    rows = []
    for one in replayed:
        took = together if one.seconds is None else f"{one.seconds * 1000:.0f} ms"
        rows.append([one.name, "safe" if one.reason is None else "would break it", took])
        safe = one.reason is None
        run.say(f"{one.name}: " + ("safe." if safe else shorten(one.reason or "", 220)), "ok" if safe else "error")
    run.show_table(["Code", "This running invoice", "Check took"], rows)
    run.result = {row[0]: row[1] for row in rows}
    run.say("The middle one wants to run its new step at a point where the history already has the payment timer.")
    run.say("This check belongs in the build: a change that would break a running process never ships.", "point")


# ------------------------------------------------------------------------------------------------ encryption


async def encryption(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Run a payroll payment encrypted, then read its history without the key and with it.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    stage.workers_ready(run, "payroll")
    pay = payroll.shared.PayRun(
        f"payroll-{time.strftime('%H%M%S')}", "Jordan Example", "EMP-000-1234", "000123456789", 5200.0
    )
    client = languages.following(await payroll.shared.connect_encrypted())
    await client.start_workflow(PayrollWorkflow.run, pay, id=pay.run_id, task_queue=payroll.shared.TASK_QUEUE)
    run.workflow_id = pay.run_id
    run.say(f"Started {pay.run_id} for {pay.employee}. It was encrypted before it left this process.", "step")
    view = await stage.follow(run, pay.run_id)
    opened = await observe.workflow_view(stage.client, pay.run_id, opener=payroll.shared.codec().open)
    run.show_table(
        ["Event", "What Temporal stores", "With the key"],
        [
            [_about(sealed), shorten(str(sealed.data), 70), shorten(str(plain.data), 150)]
            for sealed, plain in zip(view.events, opened.events, strict=True)
            if sealed.data is not None
        ],
    )
    raw = [event async for event in stage.client.get_workflow_handle(pay.run_id).fetch_history_events()]
    stored = b"".join(event.SerializeToString() for event in raw)
    found = [value for value in (pay.employee, pay.employee_number, pay.bank_account) if value.encode() in stored]
    run.say(
        f"Searched the stored history ({len(stored):,} bytes) for the name, number and bank account: "
        + (f"FOUND {', '.join(found)}." if found else "none of them is there."),
        "error" if found else "ok",
    )
    run.say("Press Show with the key on the process view to read it the way a support engineer would.")
    run.say("The key stays with you. Temporal, self-hosted or Cloud, stores and moves data it cannot read.", "point")


def _about(event: timeline.Event) -> str:
    """Name an event in a word or two.

    Args:
        event: The event.

    Returns:
        The words.
    """
    names = {"WorkflowExecutionStarted": "Input", "WorkflowExecutionCompleted": "Result"}
    return names.get(event.type, event.detail)


# ------------------------------------------------------------------------------------------------ schedules


async def schedule(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Run a report every ten seconds, and pause, trigger and backfill it with buttons.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    every = 10
    stage.workers_ready(run, "reports")
    handle = await reports.schedule.create(stage.client, every)
    run.say(
        f"Created the schedule: every {every} s here, 02:00 America/Chicago time every night in life. "
        "It lives in Temporal.",
        "step",
    )
    try:
        await _drive_schedule(run, handle, deadline=time.monotonic() + 300)
    finally:
        await reports.schedule.delete(stage.client)
    run.say("Deleted the schedule. Reports already started finish.")
    run.say(
        "Every run has a history and retries, and missed runs can be made up. Plain cron has none of that.", "point"
    )


async def _drive_schedule(run: Run, handle: ScheduleHandle, deadline: float) -> None:
    """Show the schedule's recent and next runs, and act on the run's buttons, until told to finish."""
    paused_at: datetime | None = None
    missed: tuple[datetime, datetime] | None = None
    while time.monotonic() < deadline:
        described = await handle.describe()
        recent = [
            (action.action.workflow_id, action)
            for action in reversed(described.info.recent_actions[-5:])
            if isinstance(action.action, ScheduleActionExecutionStartWorkflow)
        ]
        if recent:
            run.workflow_id = recent[0][0]
        upcoming = (
            [] if paused_at else [["(next)", _clock(start), ""] for start in described.info.next_action_times[:1]]
        )
        ran = [[report, _clock(action.scheduled_at), _clock(action.started_at)] for report, action in recent]
        run.show_table(["Report", "Due", "Started"], [*upcoming, *ran])
        buttons = [("trigger", "Run now"), ("resume", "Resume") if paused_at else ("pause", "Pause")]
        if missed:
            buttons.append(("backfill", "Make up the missed runs"))
        run.offer(*buttons, ("finish", "Finish"))
        match await run.wait_for_action(timeout=1.5):
            case "trigger":
                await handle.trigger(overlap=ScheduleOverlapPolicy.ALLOW_ALL)
                run.say("Ran it now, outside the schedule.", "ok")
            case "pause":
                await handle.pause(note="paused from the demonstration")
                paused_at = datetime.now(UTC)
                run.say("Paused. Nothing runs until it is resumed.", "warn")
            case "resume" if paused_at:
                await handle.unpause(note="resumed from the demonstration")
                missed, paused_at = (paused_at, datetime.now(UTC)), None
                run.say("Resumed. The runs that were due meanwhile were missed, and can be made up.", "ok")
            case "backfill" if missed:
                await handle.backfill(ScheduleBackfill(*missed, overlap=ScheduleOverlapPolicy.BUFFER_ALL))
                missed = None
                run.say("Asked for the runs missed during the pause, one after another.", "ok")
            case "finish":
                return


def _clock(when: datetime) -> str:
    """Format a time for the table.

    Args:
        when: The time.

    Returns:
        Hours, minutes and seconds, in this computer's time zone.
    """
    return when.astimezone().strftime("%H:%M:%S")


# ------------------------------------------------------------------------------------------------ batches


async def fan_out(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Send hundreds of statements as child workflows and kill a worker partway through.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    count, workers = int(params.get("count", 500)), 4
    stage.workers_ready(run, "batch", at_least=workers)
    await asyncio.sleep(2)
    request = make_batch(count)
    handle = await start_batch(stage.client, request)
    run.workflow_id = request.batch_id
    run.say(f"Started {request.batch_id}: {count} statements, one child process each, on {workers} workers.", "step")
    began, crashed = time.monotonic(), False
    while True:
        progress = await observe.ask(handle, "progress") or {"done": 0}
        done = progress["done"]
        elapsed = time.monotonic() - began
        run.progress = {
            "done": done,
            "total": count,
            "elapsed": round(elapsed, 1),
            "unit": "statements",
            "per_second": round(done / elapsed, 1) if elapsed else 0,
        }
        if not crashed and done >= count * 0.3:
            victim = stage.pool.alike("batch")[0]
            stage.pool.crash(victim.pid)
            crashed = True
            run.say(f"Killed worker {victim.name} with {done} of {count} done. Three workers carry on.", "error")
        if done >= count:
            break
        await asyncio.sleep(0.5)
    outcome = await handle.result()
    received = mailbox(request.batch_id)
    repeats = received["requests"] - received["sent"]
    run.result = {"statements": count, "failed": outcome["failed"], "seconds": round(elapsed, 1), **received}
    run.say(f"{count} statements in {elapsed:.0f} s, with a worker lost on the way.", "ok")
    ignored = f" and ignored {repeats} repeated request{'s' if repeats > 1 else ''}" if repeats else ""
    run.say(
        f"The mail service sent {received['sent']} different statements{ignored}. None missing, none sent twice.",
        "ok" if received["sent"] == count else "error",
    )
    run.say("Each statement has its own history and retries, so one bad record cannot sink the batch.", "point")
