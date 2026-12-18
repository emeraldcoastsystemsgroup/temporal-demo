"""The steps of a report.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from temporalio import activity

from blocks import store
from blocks.work import work
from tour import shared as orders

from .shared import ReportRequest


@activity.defn
def total_orders(request: ReportRequest) -> dict[str, Any]:
    """Add up what the pretend bank has charged and refunded so far.

    Args:
        request: The report to make.

    Returns:
        The number of orders, and the sums charged and refunded.
    """
    work(request.step_seconds)
    entries = [entry for entry in store.read(orders.LEDGER).values() if isinstance(entry, dict)]
    return {
        "orders": len(entries),
        "charged": round(sum(float(entry.get("charged", 0)) for entry in entries), 2),
        "refunded": round(sum(float(entry.get("refunded", 0)) for entry in entries), 2),
    }


@activity.defn
def send_report(request: ReportRequest, totals: dict[str, Any]) -> str:
    """Send the report.

    Args:
        request: The report to send.
        totals: The sums, from ``total_orders``.

    Returns:
        The line that was sent.
    """
    line = f"{request.title}: {totals['orders']} orders, ${totals['charged'] - totals['refunded']:,.2f} net"
    print(f"{activity.info().workflow_id}  {line}", flush=True)
    return line


ALL: list[Callable[..., Any]] = [total_orders, send_report]
"""Every activity a report worker must register."""
