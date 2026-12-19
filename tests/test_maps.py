"""The business processes as maps of boxes: every step of a real run lands in a box, and a box shows how it went.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from temporalio.client import WorkflowHistory

from demo.maps import MAPS, drawn
from demo.timeline import Node, summarise, timeline

HISTORIES = Path(__file__).parent / "histories"

RECORDED = {
    "OrderToCashWorkflow": "business-order-to-cash",
    "OnboardingWorkflow": "business-onboarding",
    "SubscriptionWorkflow": "business-subscription",
}
"""A history of each process, recorded from a whole run by ``tests/test_business.py``."""


def _nodes(name: str) -> list[Node]:
    """Fold a recorded history into the timeline the pages draw.

    Args:
        name: The history's file name, without its version.

    Returns:
        The timeline's nodes.
    """
    (file,) = HISTORIES.glob(f"{name}-*.json")
    history = WorkflowHistory.from_json(name, json.loads(file.read_text(encoding="utf-8")))
    raw = list(history.events)
    names: dict[int, str] = {}
    return timeline([summarise(event, names) for event in raw], raw, {}, None)


def _states(view: dict[str, object] | None) -> dict[str, str]:
    """Read the state of each box of a drawn map.

    Args:
        view: What ``drawn`` returned.

    Returns:
        Each box's state, by its key.
    """
    assert view is not None
    boxes = view["boxes"]
    assert isinstance(boxes, list)
    return {box["key"]: box["state"] for box in boxes}


def _step(label: str, state: str = "done", kind: str = "step") -> Node:
    """Make one node of a timeline.

    Args:
        label: The step's label.
        state: How it went.
        kind: The node's kind.

    Returns:
        The node.
    """
    return Node(kind, label, state)


@pytest.mark.parametrize("workflow_type", sorted(MAPS))
def test_a_map_is_well_formed(workflow_type: str) -> None:
    process = MAPS[workflow_type]
    keys = [box.key for box in process.boxes]
    assert len(keys) == len(set(keys))
    for box in process.boxes:
        assert 0 <= box.lane < len(process.lanes) and box.column >= 1
        assert box.kind in ("step", "wait", "person", "loop")
        re.compile(box.match)


@pytest.mark.parametrize("workflow_type", sorted(RECORDED))
def test_every_step_of_a_whole_run_lands_in_one_box(workflow_type: str) -> None:
    nodes = _nodes(RECORDED[workflow_type])
    process = MAPS[workflow_type]
    for node in nodes:
        if node.kind in ("start", "end", "input"):
            continue
        boxes = [box.key for box in process.boxes if re.match(box.match, node.label)]
        assert len(boxes) == 1, f"{node.label!r} is in {boxes}"


def test_an_order_that_went_through_is_done_on_its_way_and_skipped_on_the_way_back() -> None:
    states = _states(drawn("OrderToCashWorkflow", "completed", _nodes(RECORDED["OrderToCashWorkflow"])))
    assert states == {
        "reserve": "done",
        "charge": "done",
        "parcel": "done",
        "delivered": "done",  # the message came, so its wait ended early: that is not a stop
        "ask": "skipped",
        "invoice": "done",
        "done": "done",
        "restock": "skipped",
        "refund": "skipped",
        "cancelled": "skipped",
    }


def test_a_month_that_came_twice_is_counted() -> None:
    view = drawn("SubscriptionWorkflow", "completed", _nodes(RECORDED["SubscriptionWorkflow"]))
    assert view is not None
    charge = next(box for box in view["boxes"] if box["key"] == "charge")
    assert (charge["state"], charge["count"], charge["detail"]) == ("done", 2, "Loop: month 2, charge $20.00")


def test_the_step_that_runs_is_where_the_run_is_and_the_rest_is_ahead() -> None:
    nodes = [_step("Reserve the stock"), _step("Charge the card, $50.00", "running")]
    states = _states(drawn("OrderToCashWorkflow", "running", nodes))
    wanted = {"reserve": "done", "charge": "here", "parcel": "ahead", "refund": "ahead"}
    assert {key: states[key] for key in wanted} == wanted


def test_a_run_that_waits_for_a_person_is_paused_there() -> None:
    nodes = [
        _step("Open the customer record"),
        _step("Start the identity check"),
        _step("Look up the sanctions list"),
        _step("Wait for the identity check (started)", "canceled", "wait"),
        _step("The identity check of Pat Lee is a 70% match. Accept?", "waiting", "decision"),
    ]
    states = _states(drawn("OnboardingWorkflow", "running", nodes))
    assert (states["documents"], states["review"], states["activate"]) == ("done", "paused", "ahead")


def test_a_step_that_is_tried_again_says_so() -> None:
    nodes = [_step("Reserve the stock", "retrying")]
    assert _states(drawn("OrderToCashWorkflow", "running", nodes))["reserve"] == "retrying"


def test_a_run_that_failed_shows_the_box_it_failed_in() -> None:
    nodes = [_step("Reserve the stock"), _step("Charge the card, $50.00", "retrying")]
    states = _states(drawn("OrderToCashWorkflow", "terminated", nodes))
    assert (states["charge"], states["parcel"]) == ("failed", "skipped")


def test_a_cancelled_run_shows_where_it_stopped_and_what_was_taken_back() -> None:
    nodes = [
        _step("Reserve the stock"),
        _step("Charge the card, $50.00", "canceled"),
        _step("Undo: refund the card"),
        _step("Undo: put the stock back"),
        _step("Tell the customer it is cancelled"),
    ]
    states = _states(drawn("OrderToCashWorkflow", "canceled", nodes))
    assert (states["charge"], states["refund"], states["restock"], states["cancelled"]) == (
        "stopped",
        "done",
        "done",
        "done",
    )
    assert states["parcel"] == "skipped"


def test_a_wait_that_a_cancel_ended_is_stopped() -> None:
    nodes = [_step("Reserve the stock"), _step("Wait for the carrier's message", "canceled", "wait")]
    assert _states(drawn("OrderToCashWorkflow", "canceled", nodes))["delivered"] == "stopped"


def test_a_process_without_a_map_has_none() -> None:
    assert drawn("OrderWorkflow", "running", []) is None
