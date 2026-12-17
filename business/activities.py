"""The steps of the business processes: each is one call to one system.

They are grouped by the worker that may run them. A step that another system refuses fails at once, with that
system's reason; any other failure is tried again.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import os
from collections.abc import Callable
from typing import Any

from temporalio import activity

from .shared import FINANCE, GENERAL, PAYMENTS, Line
from .systems import call

# ------------------------------------------------------------------------------------------------ any worker


@activity.defn
async def reserve_stock(order_id: str, lines: list[Line]) -> int:
    """Set the items aside in the warehouse: all of them, or none.

    Args:
        order_id: The order the items are for.
        lines: The items and how many of each.

    Returns:
        How many items were set aside.
    """
    wanted = [{"item": line.item, "quantity": line.quantity} for line in lines]
    answer = await call("inventory", "POST", "/reservations", {"reference": order_id, "lines": wanted})
    return int(answer["reserved"])


@activity.defn
async def release_stock(order_id: str) -> int:
    """Put the items of an order back.

    Args:
        order_id: The order whose items go back.

    Returns:
        How many items went back.
    """
    return int((await call("inventory", "POST", "/releases", {"reference": order_id}))["released"])


@activity.defn
async def book_parcel(order_id: str, address: str, seconds: float) -> str:
    """Book the carrier.

    Args:
        order_id: The order to ship.
        address: Where it goes.
        seconds: How long the delivery takes in this demonstration.

    Returns:
        The tracking number.
    """
    body = {"reference": order_id, "address": address, "seconds": seconds}
    return str((await call("shipping", "POST", "/parcels", body))["tracking"])


@activity.defn
async def find_parcel(order_id: str) -> str:
    """Ask the carrier where a parcel is, when its message has not come.

    Args:
        order_id: The order that was shipped.

    Returns:
        The parcel's state.
    """
    return str((await call("shipping", "GET", f"/parcels/{order_id}"))["state"])


@activity.defn
async def open_customer(customer_id: str, name: str) -> str:
    """Open a customer record that waits to be activated.

    Args:
        customer_id: The new customer's id.
        name: The customer's name.

    Returns:
        The record's state.
    """
    return str((await call("customers", "POST", "/customers", {"reference": customer_id, "name": name}))["state"])


@activity.defn
async def set_customer(customer_id: str, state: str) -> str:
    """Change a customer's state or plan.

    Args:
        customer_id: The customer to change.
        state: The new state or plan.

    Returns:
        The record's state after the change.
    """
    return str((await call("customers", "POST", "/changes", {"reference": customer_id, "state": state}))["state"])


@activity.defn
async def start_identity_check(customer_id: str, name: str, documents: bool) -> str:
    """Ask the identity provider for a check. Its answer comes later, as a message.

    Args:
        customer_id: The applicant.
        name: The applicant's name.
        documents: Whether the applicant has sent the documents.

    Returns:
        The check's state.
    """
    body = {"reference": customer_id, "name": name, "documents": documents}
    return str((await call("identity", "POST", "/checks", body))["state"])


@activity.defn
async def on_sanctions_list(customer_id: str, name: str) -> bool:
    """Whether the name is on the sanctions list.

    Args:
        customer_id: The applicant.
        name: The name to look up.

    Returns:
        True when the name is on the list.
    """
    return bool((await call("identity", "POST", "/screenings", {"reference": customer_id, "name": name}))["listed"])


@activity.defn
async def tell_customer(reference: str, text: str) -> None:
    """Write to the customer.

    Args:
        reference: The process the message is about.
        text: What to say.
    """
    await call("notices", "POST", "/notices", {"reference": reference, "text": text})


# ------------------------------------------------------------------------------------------------ the payments worker


def _payments_key() -> str:
    """Read the payment provider's key, which only the payments worker has.

    Returns:
        The key.
    """
    return os.environ["PAYMENTS_KEY"]


@activity.defn
async def charge_card(process: str, reference: str, amount: float, card: str) -> str:
    """Take an amount from a card, once for each reference.

    Args:
        process: The business process that pays.
        reference: What is paid for. The provider charges each reference once.
        amount: The amount in dollars.
        card: The card to charge.

    Returns:
        The charge's id.
    """
    body = {"process": process, "reference": reference, "amount": amount, "card": card}
    answer = await call("payments", "POST", "/charges", body, key=f"charge {reference}", secret=_payments_key())
    return str(answer["charge"])


@activity.defn
async def refund_card(reference: str) -> None:
    """Give a payment back.

    Args:
        reference: The reference that was charged.
    """
    body = {"reference": reference}
    await call("payments", "POST", "/refunds", body, key=f"refund {reference}", secret=_payments_key())


# ------------------------------------------------------------------------------------------------ the finance worker


@activity.defn
async def post_document(process: str, reference: str, kind: str, amount: float) -> str:
    """Post an invoice, or a customer's master record, in the finance system.

    Args:
        process: The business process the document belongs to.
        reference: The document's own reference. The finance system posts each reference once.
        kind: ``invoice`` or ``customer``.
        amount: The amount in dollars.

    Returns:
        The document number.
    """
    body = {"process": process, "reference": reference, "kind": kind, "amount": amount}
    return str((await call("ledger", "POST", "/documents", body, key=f"{kind} {reference}"))["document"])


BY_QUEUE: dict[str, list[Callable[..., Any]]] = {
    GENERAL: [
        reserve_stock,
        release_stock,
        book_parcel,
        find_parcel,
        open_customer,
        set_customer,
        start_identity_check,
        on_sanctions_list,
        tell_customer,
    ],
    PAYMENTS: [charge_card, refund_card],
    FINANCE: [post_document],
}
"""Which steps each task queue's workers offer."""
