"""Each business process as a map of boxes, and where one run of it is on that map.

The watch screen draws what has happened. A map draws the whole process, the steps still ahead included, so a person
sees at a glance where a run is: the box it is in, the box where it waits for someone, the one where it is retried or
failed, and the way it took. A box finds its steps in the run's timeline by their labels, which are the same in every
language the process is written in (``docs/LANGUAGES.md``), so one map serves the Python and the Java workers.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

from .timeline import Node


@dataclass(frozen=True)
class Box:
    """One step of a process, as a map shows it.

    Attributes:
        key: The box's name in the map's data.
        title: What the box says.
        match: A pattern for the labels of the timeline's nodes that are this step, matched from the label's start.
        lane: The row the box is in: 0 is the way a run goes when all is well.
        column: Where the box is along the way, from 1. Boxes in one column of different rows happen at the same
            stage; boxes in one cell happen at the same time.
        kind: ``step`` (work in another system), ``wait`` (for a message or for time), ``person`` (for a decision),
            or ``loop`` (a step that may come many times).
    """

    key: str
    title: str
    match: str
    lane: int = 0
    column: int = 1
    kind: str = "step"


@dataclass(frozen=True)
class ProcessMap:
    """A process: its rows and its boxes.

    Attributes:
        title: The process's name for people.
        lanes: The rows' titles.
        boxes: The steps.
    """

    title: str
    lanes: tuple[str, ...]
    boxes: tuple[Box, ...]


MAPS: dict[str, ProcessMap] = {
    "OrderToCashWorkflow": ProcessMap(
        "Order to cash",
        ("The order", "If it is taken back"),
        (
            Box("reserve", "Reserve the stock", r"Reserve the stock", column=1),
            Box("charge", "Charge the card", r"Charge the card", column=2),
            Box("parcel", "Book the parcel", r"Book the parcel$", column=3),
            Box("delivered", "Wait for the carrier's message", r"Wait for the carrier", column=4, kind="wait"),
            Box("ask", "Ask the carrier", r"No message: ask the carrier", column=5, kind="loop"),
            Box("invoice", "Post the invoice", r"Post the invoice", column=6),
            Box("done", "Tell the customer it is done", r"Tell the customer it is done", column=7),
            Box("restock", "Put the stock back", r"Undo: put the stock back", lane=1, column=1),
            Box("refund", "Refund the card", r"Undo: refund the card", lane=1, column=2),
            Box("cancelled", "Tell the customer it is cancelled", r"Tell the customer it is canc", lane=1, column=3),
        ),
    ),
    "OnboardingWorkflow": ProcessMap(
        "Onboarding",
        ("The application", "At the same time", "If it is declined"),
        (
            Box("open", "Open the customer record", r"Open the customer record", column=1),
            Box("identity", "Start the identity check", r"Start the identity check", column=2),
            Box("documents", "Wait for the identity check", r"Wait for the identity check", column=3, kind="wait"),
            Box("remind", "Remind the applicant", r"Loop: reminder", column=4, kind="loop"),
            Box("review", "A person reviews it", r"The identity check of ", column=5, kind="person"),
            Box("activate", "Activate the customer", r"Activate the customer", column=6),
            Box("sanctions", "Look up the sanctions list", r"Look up the sanctions list", lane=1, column=2),
            Box("finance", "Create the finance record", r"Create the finance record", lane=1, column=6),
            Box("welcome", "Say welcome", r"Say welcome", lane=1, column=6),
            Box("close", "Close the customer record", r"Close the customer record", lane=2, column=5),
            Box("tell", "Tell the applicant", r"Tell the applicant", lane=2, column=6),
        ),
    ),
    "SubscriptionWorkflow": ProcessMap(
        "Subscription",
        ("Every month", "If the card is declined", "Changes", "At the end"),
        (
            Box("open", "Open the customer record", r"Open the customer record", column=1),
            Box("plan", "Switch the plan on", r"Switch the \S+ plan on$", column=2),
            Box("charge", "Charge the month", r"Loop: month \d+, charge", column=3, kind="loop"),
            Box("invoice", "Post the invoice", r"Post the invoice", column=4),
            Box("month", "Wait for the next month", r"Wait for month", column=5, kind="wait"),
            Box("card", "Ask for another card", r"Ask for another card", lane=1, column=3),
            Box("grace", "Wait for another card", r"Wait for another card", lane=1, column=4, kind="wait"),
            Box("change", "Switch to another plan", r"Switch to the \S+ plan$", lane=2, column=3),
            Box("off", "Switch the plan off", r"Switch the plan off", lane=3, column=6),
            Box("tell", "Tell the customer", r"Tell the customer$", lane=3, column=7),
        ),
    ),
}
"""The maps, by workflow type. Their workflow types are the same in Python and Java."""

STATES = {
    "done": "done",
    "running": "here",
    "retrying": "retrying",
    "waiting": "paused",
    "failed": "failed",
    "timed_out": "failed",
    "canceled": "stopped",
}
"""How a node's state reads on a map: a step that runs is where the run is; one that waits is where it paused."""

OPEN = {"here", "paused", "retrying"}
"""The states of a box that the run has not finished with."""


def _state(box: Box, nodes: list[Node], status: str, last: bool) -> str:
    """Say what became of one box in a run.

    Args:
        box: The box.
        nodes: The run's nodes that are this box, in order; there is at least one.
        status: The run's status: ``running``, ``completed``, ``failed``, ``canceled``, ``terminated`` and so on.
        last: Whether the box's last node is the run's last node.

    Returns:
        The box's state.
    """
    state = STATES.get(nodes[-1].state, "done")
    if box.kind == "wait" and state == "stopped" and not (last and status == "canceled"):
        return "done"  # the message came before the time was up: the wait is over, nothing was stopped
    if state in OPEN and status != "running":
        return "failed" if status in ("failed", "terminated", "timed_out") else "stopped"
    return state


def drawn(workflow_type: str, status: str, nodes: list[Node]) -> dict[str, Any] | None:
    """Put one run on its process's map.

    Args:
        workflow_type: The run's workflow type.
        status: The run's status, as the service gives it in lower case.
        nodes: The run's timeline.

    Returns:
        The map with a state for each box, or None for a process that has no map. A box the run has not reached is
        ``ahead`` while the run goes on and ``skipped`` once it has ended; ``count`` says how often a step came.
    """
    process = MAPS.get(workflow_type)
    if process is None:
        return None
    steps = [node for node in nodes if node.kind not in ("start", "end", "input")]
    boxes = []
    for box in process.boxes:
        pattern = re.compile(box.match)
        found = [node for node in steps if pattern.match(node.label)]
        if found:
            state = _state(box, found, status, found[-1] is steps[-1])
        else:
            state = "ahead" if status == "running" else "skipped"
        boxes.append(
            {
                "key": box.key,
                "title": box.title,
                "lane": box.lane,
                "column": box.column,
                "kind": box.kind,
                "state": state,
                "count": len(found),
                "detail": found[-1].label if found else "",
                "attempt": found[-1].attempt if found else 0,
            }
        )
    columns = max(box.column for box in process.boxes)
    return {"title": process.title, "lanes": list(process.lanes), "columns": columns, "boxes": boxes}
