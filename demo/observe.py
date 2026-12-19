"""Read what the Temporal Service knows, in shapes the dashboard can draw. Everything here is read-only.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from typing import Any

from temporalio.api.enums.v1 import PendingActivityState, TaskQueueType
from temporalio.api.history.v1 import HistoryEvent
from temporalio.api.taskqueue.v1 import TaskQueue
from temporalio.api.workflowservice.v1 import DescribeTaskQueueRequest, GetSystemInfoRequest
from temporalio.client import Client, WorkflowUpdateFailedError
from temporalio.service import RPCError

from tour.activities import ledger_entry
from tour.shared import workflow_url

from . import maps
from .timeline import Event, Node, Opener, is_encrypted, summarise, timeline

PREFIXES = (
    *("order-", "purchase-", "contract-", "post-", "chat-", "invoice-", "payroll-", "report-", "batch-"),
    *("sale-", "customer-", "subscription-", "trial-", "n8n-", "script-", "live-"),
    *("release-", "incident-", "training-"),
)
"""How the demo's own workflow ids start. Load-test orders and statements are left out: there are many."""

DEMO_WORKFLOWS = (
    "("
    + " OR ".join(f"WorkflowId STARTS_WITH '{prefix}'" for prefix in PREFIXES)
    + ") AND ExecutionStatus != 'ContinuedAsNew'"
)
"""The recent-processes list. A run that continued as new is left out: its successor has the same id."""

STATUS_QUERIES = ("status", "stage")
"""Queries the demo workflows answer with their current stage, in words. The first one a workflow has is used."""

EVENTS_SHOWN = 300
"""How many of a workflow's newest events the watch screen is sent. The count is always the whole."""

TEXT_SHOWN = 2000
"""How many characters of one text the watch screen is sent."""


# ------------------------------------------------------------------------------------------------ the cluster


async def cluster_health(client: Client) -> dict[str, Any]:
    """Ask whether the Temporal Service answers.

    Args:
        client: The connection to Temporal.

    Returns:
        Whether it does, and the server's version.
    """
    try:
        info = await asyncio.wait_for(client.workflow_service.get_system_info(GetSystemInfoRequest()), 3)
        return {"ok": True, "version": info.server_version, "namespace": client.namespace}
    except (RPCError, TimeoutError) as error:
        return {"ok": False, "error": str(error) or "no answer in 3 s", "namespace": client.namespace}


async def task_queue(client: Client, name: str) -> dict[str, Any]:
    """Pollers (workers asking for work) and backlog for one task queue's activity tasks.

    The service remembers a poller for about a minute after it stops asking, so ``seconds_ago`` tells a live
    worker from one that just died.

    Args:
        client: The connection to Temporal.
        name: The queue's real name: ``languages.named`` gives the one of the language that carries out a run.

    Returns:
        The pollers and the number of tasks that wait.
    """
    request = DescribeTaskQueueRequest(
        namespace=client.namespace,
        task_queue=TaskQueue(name=name),
        task_queue_type=TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY,
        report_stats=True,
    )
    response = await asyncio.wait_for(client.workflow_service.describe_task_queue(request), 5)
    now = datetime.now(UTC)
    pollers = [
        {
            "identity": poller.identity,
            "seconds_ago": round((now - poller.last_access_time.ToDatetime(tzinfo=UTC)).total_seconds()),
        }
        for poller in response.pollers
    ]
    return {
        "name": name,
        "pollers": sorted(pollers, key=lambda poller: poller["identity"]),
        "backlog": response.stats.approximate_backlog_count,
    }


async def recent_workflows(client: Client, limit: int = 15) -> list[dict[str, Any]]:
    """List the newest demo workflows.

    Args:
        client: The connection to Temporal.
        limit: How many to list.

    Returns:
        The workflows, newest first.
    """
    rows = []
    async for execution in client.list_workflows(DEMO_WORKFLOWS, limit=limit):
        rows.append(
            {
                "id": execution.id,
                "type": execution.workflow_type,
                "status": execution.status.name.lower() if execution.status else "unknown",
                "started": execution.start_time.isoformat(),
                "closed": execution.close_time.isoformat() if execution.close_time else None,
            }
        )
    return rows


# ------------------------------------------------------------------------------------------------ one workflow


@dataclass
class WorkflowView:
    """Everything the watch screen shows about one workflow.

    ``events`` is the newest part of the history and ``event_count`` the size of all of it. ``encrypted`` says the
    payloads need a key, whether or not this view was opened with it. ``build`` is the version of the code a
    versioned process runs on.
    """

    id: str
    type: str
    status: str
    url: str
    stage: str | None = None
    result: Any = None
    awaiting: dict[str, Any] | None = None
    nodes: list[Node] = field(default_factory=list)
    events: list[Event] = field(default_factory=list)
    event_count: int = 0
    ledger: dict[str, Any] | None = None
    encrypted: bool = False
    build: str = ""
    map: dict[str, Any] | None = None
    """The process as boxes, with where this run is on them, for a process that has a map (``demo/maps.py``)."""

    def as_dict(self) -> dict[str, Any]:
        """Convert to plain data for JSON. Long texts, such as what a model was sent, are cut."""
        view: dict[str, Any] = _cut(asdict(self))
        return view


def _cut(value: Any) -> Any:
    """Shorten every long text in a value."""
    if isinstance(value, str):
        return value if len(value) <= TEXT_SHOWN else f"{value[:TEXT_SHOWN]}…"
    if isinstance(value, list):
        return [_cut(item) for item in value]
    if isinstance(value, dict):
        return {key: _cut(item) for key, item in value.items()}
    return value


def pending_steps(description: Any) -> dict[str, dict[str, Any]]:
    """Collect the steps in progress or waiting to retry.

    Args:
        description: What the service says about the workflow.

    Returns:
        Each step's state, attempt, last failure and worker, by activity id.
    """
    rows = {}
    for pending in description.raw_description.pending_activities:
        rows[pending.activity_id] = {
            "state": PendingActivityState.Name(pending.state).removeprefix("PENDING_ACTIVITY_STATE_").lower(),
            "attempt": pending.attempt,
            "last_failure": pending.last_failure.message or None,
            "worker": pending.last_worker_identity or "",
        }
    return rows


def refusal(error: WorkflowUpdateFailedError) -> str:
    """Find out why a workflow refused an update, in its own words.

    Args:
        error: The error the update ended with.

    Returns:
        The reason.
    """
    return str(getattr(error.cause, "message", "") or error.cause or error)


async def ask(handle: Any, query: str) -> Any:
    """Ask a running workflow a question.

    Args:
        handle: The workflow's handle.
        query: The query's name.

    Returns:
        The answer, or None when there is no such query or no worker answered within 2 s.
    """
    try:
        return await asyncio.wait_for(handle.query(query), 2)
    except Exception:  # noqa: BLE001 - an unanswered query only means the screen shows less
        return None


def build_of(description: Any) -> str:
    """Find the build that a workflow runs on.

    Args:
        description: What the service says about the workflow.

    Returns:
        The build id, or an empty string when its workers are not versioned.
    """
    versioning = description.raw_description.workflow_execution_info.versioning_info
    return str(versioning.deployment_version.build_id)


async def workflow_view(
    client: Client, workflow_id: str, *, with_queries: bool = True, opener: Opener | None = None
) -> WorkflowView:
    """Describe one workflow: status, timeline, history, any open decision, the bank's record, its UI link.

    Queries are answered by a worker, so they are asked only while the workflow runs; everything else comes from
    the service alone and works with no worker at all. ``opener`` decrypts an encrypted history.

    Args:
        client: The connection to Temporal.
        workflow_id: The workflow's id.
        with_queries: Whether to ask the workflow itself for its stage and its open question.
        opener: Decrypts a payload. Without one, encrypted values are described, not shown.

    Returns:
        Everything the watch screen shows.
    """
    handle = client.get_workflow_handle(workflow_id)
    description = await handle.describe()
    status = description.status.name.lower() if description.status else "unknown"
    view = WorkflowView(
        id=workflow_id,
        type=description.workflow_type,
        status=status,
        url=workflow_url(client.namespace, workflow_id),
        ledger=ledger_entry(workflow_id) if workflow_id.startswith(("order-", "live-")) else None,
        build=build_of(description),
    )
    raw: list[HistoryEvent] = []
    names: dict[int, str] = {}
    events: list[Event] = []
    async for event in handle.fetch_history_events():
        raw.append(event)
        events.append(summarise(event, names, opener))
    if status == "running" and with_queries:
        view.awaiting = await ask(handle, "awaiting")
        for query in STATUS_QUERIES:
            if (stage := await ask(handle, query)) is not None:
                view.stage = stage
                break
    view.nodes = timeline(events, raw, pending_steps(description), view.awaiting)
    view.map = maps.drawn(view.type, view.status, view.nodes)
    if raw:
        view.encrypted = any(map(is_encrypted, raw[0].workflow_execution_started_event_attributes.input.payloads))
    view.events, view.event_count = events[-EVENTS_SHOWN:], len(events)
    finished = [event for event in events if event.type == "WorkflowExecutionCompleted"]
    view.result = finished[-1].data if finished else None
    return view
