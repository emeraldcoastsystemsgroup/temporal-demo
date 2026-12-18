"""The steps of a purchase request that touch the outside world. Each one is safe to repeat.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import zlib
from collections.abc import Callable
from typing import Any

from temporalio import activity

from blocks import store
from blocks.work import work

from . import shared
from .shared import LineItem, PurchaseRequest


def _say(text: str) -> None:
    """Print one line in the worker's console with the request and the step's attempt."""
    info = activity.info()
    again = f"  (attempt {info.attempt})" if info.attempt > 1 else ""
    print(f"{info.workflow_id}  {info.activity_type:<20} {text}{again}", flush=True)


@activity.defn
def check_item(item: LineItem, step_seconds: float) -> dict[str, Any]:
    """Check one line against inventory and price it.

    Args:
        item: The line of the request to check.
        step_seconds: How long the check takes in this demonstration.

    Returns:
        The line, with its total and whether it is in stock.
    """
    work(step_seconds)
    line_total = round(item.quantity * item.unit_price, 2)
    _say(f"{item.sku}: {item.quantity} x ${item.unit_price:,.2f} = ${line_total:,.2f}, in stock")
    return {"sku": item.sku, "quantity": item.quantity, "line_total": line_total, "in_stock": True}


@activity.defn
def record_auto_approval(request: PurchaseRequest, total: float) -> str:
    """Write the approval to the approvals system for a request under the limit.

    Args:
        request: The request that was approved.
        total: Its total in dollars.

    Returns:
        Who approved it, in words.
    """
    work(request.step_seconds)
    _say(f"${total:,.2f} is under ${shared.AUTO_APPROVE_LIMIT:,.0f}: approved by policy")
    return "approved by policy"


@activity.defn
def place_order(request: PurchaseRequest, total: float) -> str:
    """Send the purchase order to the supplier. The request id makes the order number, so a retry is a duplicate.

    Args:
        request: The approved request.
        total: Its total in dollars.

    Returns:
        The purchase order's number.
    """
    work(request.step_seconds)
    purchase_order = f"PO-{zlib.crc32(request.request_id.encode()) % 100_000:05d}"
    _say(f"sent {purchase_order} for ${total:,.2f}")
    return purchase_order


@activity.defn
def supplier_status(purchase_order: str, checks_needed: int) -> str:
    """Ask the supplier whether it has confirmed the order: "pending" until it has been asked enough times.

    Args:
        purchase_order: The purchase order's number.
        checks_needed: After how many questions this pretend supplier confirms.

    Returns:
        ``pending`` or ``confirmed``.
    """

    def count(data: dict[str, Any]) -> int:
        """Count this question.

        Args:
            data: The supplier's records.

        Returns:
            How many times this order was asked about.
        """
        data[purchase_order] = data.get(purchase_order, 0) + 1
        seen: int = data[purchase_order]
        return seen

    seen = store.update(shared.SUPPLIER, count)
    status = "confirmed" if seen >= checks_needed else "pending"
    _say(f"{purchase_order}: {status} (check {seen})")
    return status


@activity.defn
def notify(request: PurchaseRequest, message: str) -> None:
    """Tell the requester what happened.

    Args:
        request: The request the message is about.
        message: What happened to it.
    """
    _say(f"emailed {request.requester}: {message}")


ALL: list[Callable[..., Any]] = [check_item, record_auto_approval, place_order, supplier_status, notify]
"""Every activity a worker on the purchases task queue must register."""
