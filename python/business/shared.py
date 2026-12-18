"""What the workflows, the workers and whoever starts them agree on.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from dataclasses import dataclass

GENERAL = "business"
"""The workflows, and calls to systems any worker may use. Its workers run in Kubernetes, as many as are needed."""

PAYMENTS = "business-payments"
"""Calls to the payment provider. Only this queue's worker has the API key."""

FINANCE = "business-finance"
"""Calls to the finance system. Its worker runs beside that system, outside the cluster, and takes one at a time."""

PLANS = {"basic": 20.0, "pro": 50.0}
"""What a month of each plan costs, in dollars."""


@dataclass
class Line:
    """One item of an order."""

    item: str
    quantity: int
    price: float


@dataclass
class SalesOrder:
    """An order to carry through to the invoice.

    Attributes:
        order_id: The business key, also the workflow id.
        lines: What is ordered.
        address: Where it goes.
        card: The customer's card, as a token from the payment provider; never the number itself.
        delivery_seconds: How long the pretend journey takes.
        message_seconds: How long to wait for the carrier's message before asking.

    """

    order_id: str
    lines: list[Line]
    address: str = "12 Harbor Street, Springfield"
    card: str = "card-good"
    delivery_seconds: float = 3
    message_seconds: float = 12

    @property
    def total(self) -> float:
        """The price of all lines."""
        return round(sum(line.quantity * line.price for line in self.lines), 2)


@dataclass
class Application:
    """Somebody who wants to become a customer. ``documents`` says whether their papers came with it."""

    customer_id: str
    name: str
    documents: bool = True
    reminder_seconds: float = 8
    reminders: int = 3
    review_seconds: float = 300


@dataclass
class Subscription:
    """A plan billed every month. The last two fields carry on when a long history starts afresh.

    ``month_seconds`` is how long a pretend month lasts, and ``grace_seconds`` how long a customer has to replace a
    declined card before the next try.
    """

    subscription_id: str
    name: str
    plan: str = "basic"
    card: str = "card-good"
    month_seconds: float = 6
    grace_seconds: float = 10
    tries: int = 3
    months: int = 0
    collected: float = 0
