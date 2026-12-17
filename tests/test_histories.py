"""Histories recorded by released code, replayed against the code as it is now: the guard for running workflows.

A change that would break a workflow already running, such as a step added, removed or moved, makes its replay fail
here. ``python -m tools.record_histories`` records them; see that module.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import base64
import json
import socket
from pathlib import Path
from typing import Any

import pytest
from temporalio.worker import Replayer

from agent.workflows import ConversationWorkflow, PostWorkflow
from business.onboarding import OnboardingWorkflow
from business.order_to_cash import OrderToCashWorkflow
from business.subscription import SubscriptionWorkflow
from live.incident import IncidentWorkflow
from live.order import LiveOrderWorkflow
from live.release import ReleaseWorkflow
from purchase.workflows import PurchaseWorkflow
from releases import v1, v2, v2_patched
from tickets.workflow import TicketWorkflow
from tools import record_histories as histories
from tour.workflows import OrderWorkflow

CODE: dict[str, list[type]] = {
    "order": [OrderWorkflow],
    "purchase": [PurchaseWorkflow],
    "invoice-v1": [v1.InvoiceWorkflow, v2_patched.InvoiceWorkflow],
    "invoice-v2": [v2.InvoiceWorkflow],
    "agent-post": [PostWorkflow],
    "agent-conversation": [ConversationWorkflow],
    "business-order-to-cash": [OrderToCashWorkflow],
    "business-onboarding": [OnboardingWorkflow],
    "business-subscription": [SubscriptionWorkflow],
    "live-order": [LiveOrderWorkflow],
    "live-release": [ReleaseWorkflow],
    "live-incident": [IncidentWorkflow],
    "ticket": [TicketWorkflow],
}
"""Each recorded workflow, and the code that must still be able to continue it. An invoice that started on version 1
may be continued by version 1 or by the patched version 2; one that started on version 2 only by version 2."""

CASES = [(name, code) for name, classes in CODE.items() for code in classes]


@pytest.mark.parametrize(("name", "code"), CASES, ids=[f"{name}:{code.__module__}" for name, code in CASES])
async def test_a_recorded_history_replays_with_the_current_code(name: str, code: type) -> None:
    recorded = histories.recorded(name)
    assert recorded, f"no recorded history for {name}: python -m tools.record_histories"
    for history in recorded:
        await Replayer(workflows=[code]).replay_workflow(history)


def test_every_recorded_history_belongs_to_a_workflow_that_is_checked() -> None:
    names = {file.stem.rsplit("-", 1)[0] for file in histories.FOLDER.glob("*.json")}
    assert names == set(CODE)


def _texts(value: Any) -> list[str]:
    """Collect every text of a history in JSON, the contents of its payloads included."""
    if isinstance(value, dict):
        if {"metadata", "data"} <= value.keys():
            return [base64.b64decode(value["data"]).decode(errors="replace")]
        return [text for key, item in value.items() for text in [str(key), *_texts(item)]]
    if isinstance(value, list):
        return [text for item in value for text in _texts(item)]
    return [str(value)]


def _identities(value: Any) -> list[str]:
    """Collect the identities of the workers and clients that a history names."""
    if isinstance(value, dict):
        own = [str(value["identity"])] if "identity" in value else []
        return own + [found for item in value.values() for found in _identities(item)]
    if isinstance(value, list):
        return [found for item in value for found in _identities(item)]
    return []


@pytest.mark.parametrize("file", sorted(histories.FOLDER.glob("*.json")), ids=lambda file: file.name)
def test_a_recorded_history_names_no_computer_person_or_path(file: Path) -> None:
    history = json.loads(file.read_text(encoding="utf-8"))
    assert set(_identities(history)) == {histories.IDENTITY}
    text = "\n".join(_texts(history))
    for private in ("/home/", "/tmp/", "/Users/", str(Path.home()), socket.gethostname()):
        assert private not in text, f"{file.name} holds {private!r}"


def test_cleaning_takes_out_names_and_paths_and_leaves_the_rest() -> None:
    payload = {"metadata": {"encoding": base64.b64encode(b"json/plain").decode()}}
    payload["data"] = base64.b64encode(json.dumps({"log": "/home/pat/project/x.py on box-7 by pat"}).encode()).decode()
    event = {"identity": "123@box-7", "failure": {"message": "no", "stackTrace": "File /tmp/a.py"}, "input": payload}
    cleaned = histories.scrub(event, ["box-7", "pat"])
    assert cleaned["identity"] == histories.IDENTITY and cleaned["failure"] == {"message": "no", "stackTrace": ""}
    assert json.loads(base64.b64decode(cleaned["input"]["data"])) == {"log": "/path on host by host"}
