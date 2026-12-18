"""What the purchase worker, its starter and the dashboard share.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

TASK_QUEUE = "purchases"
"""The task queue purchase requests are started on and their workers poll."""

AUTO_APPROVE_LIMIT = 1000.0
"""Requests that total less than this (in dollars) are approved without a person."""

STATE_DIR = Path(__file__).parent / "state"
"""Local files that stand in for outside systems. Not part of any workflow's state."""

SUPPLIER = STATE_DIR / "supplier.json"
"""How many times the pretend supplier has been asked about each purchase order."""


@dataclass
class LineItem:
    """One line of a request."""

    sku: str
    quantity: int
    unit_price: float


@dataclass
class PurchaseRequest:
    """The workflow's input.

    Attributes:
        request_id: The business key, also used as the workflow id.
        requester: Who asked.
        items: The lines; the workflow checks each one in a loop.
        step_seconds: How long each pretend call takes.
        approval_timeout_seconds: How long a manager has to decide before the request is rejected.
        supplier_checks_needed: How many status checks before the pretend supplier confirms.

    """

    request_id: str
    requester: str
    items: list[LineItem] = field(default_factory=list)
    step_seconds: float = 1.0
    approval_timeout_seconds: int = 300
    supplier_checks_needed: int = 3
