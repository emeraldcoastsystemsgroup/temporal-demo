"""The steps of an invoice that touch the outside world.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from temporalio import activity

from blocks.work import work

from .shared import Invoice


def _say(text: str) -> None:
    """Print one line on the worker's console, with the invoice and the step.

    Args:
        text: What to print.
    """
    print(f"{activity.info().workflow_id}  {activity.info().activity_type:<22} {text}", flush=True)


@activity.defn
def send_invoice(invoice: Invoice) -> str:
    """Send the invoice to the customer.

    Args:
        invoice: The invoice to send.

    Returns:
        ``sent``.
    """
    work(invoice.step_seconds)
    _say(f"sent, ${invoice.amount:,.2f}")
    return "sent"


@activity.defn
def offer_early_discount(invoice: Invoice) -> str:
    """Offer 2% off for paying early. Only version 2 of the process does this.

    Args:
        invoice: The invoice to discount.

    Returns:
        What was offered, in words.
    """
    work(invoice.step_seconds)
    _say("offered 2% for paying early")
    return "2% offered"


@activity.defn
def collect_payment(invoice: Invoice) -> str:
    """Take the payment.

    Args:
        invoice: The invoice to collect.

    Returns:
        ``paid``.
    """
    work(invoice.step_seconds)
    _say(f"collected ${invoice.amount:,.2f}")
    return "paid"


ALL: list[Callable[..., Any]] = [send_invoice, offer_early_discount, collect_payment]
"""Every activity an invoice worker must register."""
