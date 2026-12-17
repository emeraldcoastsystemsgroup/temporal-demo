"""The customer records: who is a customer, and which plan each one is on.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from .base import RefusedError, Service, facts

TABLES = "CREATE TABLE IF NOT EXISTS customers (reference TEXT PRIMARY KEY, name TEXT, state TEXT);"


class Customer(BaseModel):
    """A new customer, not active yet."""

    reference: str
    name: str


class Change(BaseModel):
    """The new state of a customer: active, closed, suspended, or the name of a plan."""

    reference: str
    state: str


def build(folder: Path | None = None) -> Service:
    """Make the service.

    Args:
        folder: Where its database is kept. The default is ``SERVICE_DATA``.

    Returns:
        The service.
    """
    service = Service("customers", TABLES, folder)

    @service.write("/customers", Customer)
    def add(connection: sqlite3.Connection, body: Customer) -> dict[str, Any]:
        """Open a record that waits to be activated."""
        connection.execute("INSERT INTO customers VALUES (?, ?, 'pending')", [body.reference, body.name])
        return {"state": "pending"}

    @service.write("/changes", Change)
    def change(connection: sqlite3.Connection, body: Change) -> dict[str, Any]:
        """Set a customer's state."""
        if not connection.execute(
            "UPDATE customers SET state = ? WHERE reference = ?", [body.state, body.reference]
        ).rowcount:
            raise RefusedError("NotFound", f"no customer {body.reference}", 404)
        return {"state": body.state}

    facts(service, "SELECT name AS what, state FROM customers WHERE reference GLOB ?")
    return service
