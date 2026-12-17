"""The payment provider: charge a card and refund it. Both need the API key.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import os
import secrets
import sqlite3
from pathlib import Path
from typing import Any

from fastapi import Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from .base import RefusedError, Service, facts

TABLES = """
CREATE TABLE IF NOT EXISTS charges (id INTEGER PRIMARY KEY, process TEXT, reference TEXT, amount REAL, state TEXT);
"""

DECLINED = {"card-expired": "the card has expired", "card-empty": "there is not enough money on the card"}
"""Cards the provider refuses. Any other card is good."""


class Charge(BaseModel):
    """An amount to take from a card. ``process`` is the workflow it belongs to; ``reference`` names this payment."""

    process: str
    reference: str
    amount: float
    card: str


class Refund(BaseModel):
    """Which payment to give back."""

    reference: str


def build(folder: Path | None = None, key: str | None = None) -> Service:
    """Make the service.

    Args:
        folder: Where its database is kept. The default is ``SERVICE_DATA``.
        key: The API key it accepts. The default is ``PAYMENTS_KEY``.

    Returns:
        The service.
    """
    service = Service("payments", TABLES, folder)
    accepted = key or os.environ["PAYMENTS_KEY"]

    @service.api.middleware("http")
    async def check_key(request: Request, call_next: Any) -> Any:
        """Refuse a request that does not carry the key.

        Args:
            request: The web request.
            call_next: Passes the request on.

        Returns:
            The answer.
        """
        given = request.headers.get("x-api-key", "")
        if request.url.path in ("/charges", "/refunds") and not secrets.compare_digest(given, accepted):
            return JSONResponse({"error": "NotAllowed", "message": "the API key is missing or wrong"}, 401)
        return await call_next(request)

    @service.write("/charges", Charge)
    def charge(connection: sqlite3.Connection, body: Charge) -> dict[str, Any]:
        """Take the money."""
        if reason := DECLINED.get(body.card):
            raise RefusedError("CardDeclined", reason, 402)
        row = [body.process, body.reference, body.amount]
        made = connection.execute(
            "INSERT INTO charges (process, reference, amount, state) VALUES (?, ?, ?, 'charged')", row
        )
        return {"charge": f"ch-{made.lastrowid}", "amount": body.amount}

    @service.write("/refunds", Refund)
    def refund(connection: sqlite3.Connection, body: Refund) -> dict[str, Any]:
        """Give the money back."""
        given = connection.execute("UPDATE charges SET state = 'refunded' WHERE reference = ?", [body.reference])
        return {"refunded": given.rowcount}

    facts(service, "SELECT printf('$%,.2f', amount) AS what, state FROM charges WHERE process GLOB ?")
    return service
