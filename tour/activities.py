"""Activities: the steps of an order that touch the outside world.

An activity is an ordinary function. It may call an API, write a file, take minutes, or fail. Temporal runs
it **at least once**: when the worker dies in the middle, or the call raises, Temporal runs it again,
possibly on another worker. So every activity here is safe to repeat (idempotent).

Nothing here calls a real bank or carrier. Each step waits about ``step_seconds`` (the receipt at most 1 s, an
undo at most 2 s) and prints one line in the worker's terminal, so you can watch it happen; below one second it
prints nothing and the bank keeps no record (a load test). While it waits it sends heartbeats: a heartbeat tells the
service "this worker is alive and still on it", so a crashed worker is noticed within the heartbeat timeout
(seconds) instead of the step's full timeout.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import zlib
from collections.abc import Callable
from datetime import datetime
from typing import Any

from temporalio import activity

from blocks import store
from blocks.work import work as _work

from . import shared
from .shared import Order

QUIET_BELOW_SECONDS = 1.0
"""Steps shorter than this print nothing and skip the ledger: the load test would print thousands of lines."""


class CarrierUnavailableError(RuntimeError):
    """The shipping carrier's API is down. Temporal retries the step with backoff until it is back."""


def _say(order: Order, text: str) -> None:
    """Print one line in the worker's terminal: time, order, step, what happened, and the attempt number."""
    if order.step_seconds < QUIET_BELOW_SECONDS:
        return
    info = activity.info()
    again = f"  (attempt {info.attempt})" if info.attempt > 1 else ""
    now = datetime.now().strftime("%H:%M:%S")
    print(f"{now}  {order.order_id}  {info.activity_type:<13} {text}{again}", flush=True)


def _ledger(change: Callable[[dict[str, Any]], bool]) -> bool:
    """Change the pretend bank's ledger under a lock; returns what ``change`` returned."""
    return store.update(shared.LEDGER, change)


@activity.defn
def charge_card(order: Order) -> str:
    """Charge the customer's card once, however many times this step runs.

    The order id is the idempotency key: the bank records the charge under it first. If the worker crashes
    before the step finishes and Temporal runs it again, the bank sees the same key and does not charge twice.
    Real payment APIs take an idempotency key for exactly this reason.

    Args:
        order: The order to charge.

    Returns:
        The charge's id.
    """

    def record(data: dict[str, Any]) -> bool:
        """Record the request, and charge the card if this order was not charged before.

        Args:
            data: The pretend bank's records.

        Returns:
            True when this is a new charge.
        """
        if entry := data.get(order.order_id):
            entry["requests"] = entry.get("requests", 1) + 1
            return False
        now = datetime.now().isoformat(timespec="seconds")
        data[order.order_id] = {"charged": order.amount, "at": now, "requests": 1}
        return True

    if order.step_seconds >= QUIET_BELOW_SECONDS:
        if _ledger(record):
            _say(order, f"bank charged ${order.amount:,.2f}")
        else:
            _say(order, "bank already has this charge, no second charge")
    _work(order.step_seconds)
    return f"ch_{order.order_id}"


@activity.defn
def reserve_stock(order: Order) -> str:
    """Reserve the item in the warehouse.

    Args:
        order: The order whose item is reserved.

    Returns:
        The reservation's id.
    """
    _say(order, "warehouse reserving the item")
    _work(order.step_seconds)
    return f"res_{order.order_id}"


@activity.defn
def ship_order(order: Order) -> str:
    """Book the carrier's pickup and return a tracking number.

    The carrier is down while the CARRIER_DOWN file exists. The workflow's retry policy turns the error into retries
    with backoff; there is no retry loop here.

    Args:
        order: The order to ship.

    Returns:
        The tracking number.

    Raises:
        CarrierUnavailableError: The carrier's API is down. Temporal tries again.
    """
    if shared.CARRIER_DOWN.exists():
        _say(order, "carrier API is down: 503")
        raise CarrierUnavailableError("carrier API returned 503 Service Unavailable")
    _say(order, "carrier booked a pickup")
    _work(order.step_seconds)
    return f"TRK-{zlib.crc32(order.order_id.encode()) % 1_000_000:06d}"


@activity.defn
def send_receipt(order: Order, tracking: str) -> None:
    """Email the customer a receipt with the tracking number.

    Args:
        order: The order the receipt is for.
        tracking: The tracking number.
    """
    _say(order, f"emailed receipt to {order.customer}, tracking {tracking}")
    _work(min(order.step_seconds, 1))


@activity.defn
def release_stock(order: Order) -> None:
    """Undo reserve_stock: give the item back. Used when an order is rejected, times out or is cancelled.

    Args:
        order: The order whose item goes back.
    """
    _say(order, "warehouse released the item")
    _work(min(order.step_seconds, 2))


REFUND_SAYS = {
    "refunded": "bank refunded ${amount:,.2f}",
    "again": "bank already refunded this, no second refund",
    "nothing": "bank has no charge for this order, nothing to refund",
}
"""What the worker's console says about a refund, by what the bank did."""


@activity.defn
def refund_card(order: Order) -> None:
    """Undo charge_card: refund the customer once, however many times this step runs.

    A cancel can cut the charge off before the bank saw it; then there is nothing to give back.

    Args:
        order: The order to refund.
    """

    def record(data: dict[str, Any]) -> str:
        """Record the refund if there is a charge that was not refunded before.

        Args:
            data: The pretend bank's records.

        Returns:
            ``refunded``, ``again`` when it was refunded before, or ``nothing`` when there is no charge.
        """
        entry = data.get(order.order_id)
        if not entry or "charged" not in entry:
            return "nothing"
        if "refunded" in entry:
            return "again"
        entry["refunded"] = order.amount
        return "refunded"

    done = store.update(shared.LEDGER, record) if order.step_seconds >= QUIET_BELOW_SECONDS else "refunded"
    _say(order, REFUND_SAYS[done].format(amount=order.amount))
    _work(min(order.step_seconds, 2))


ALL: list[Callable[..., Any]] = [charge_card, reserve_stock, ship_order, send_receipt, release_stock, refund_card]
"""Every activity a worker on the orders task queue must register."""


def ledger_entry(order_id: str) -> dict[str, Any] | None:
    """Look up what the pretend bank recorded for one order.

    Args:
        order_id: The order's id.

    Returns:
        The entry, or None when there is none.
    """
    entry: dict[str, Any] | None = store.read(shared.LEDGER).get(order_id)
    return entry
