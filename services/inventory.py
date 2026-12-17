"""The warehouse: reserve the items of an order, all or none, and put them back.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from .base import RefusedError, Service, facts

TABLES = """
CREATE TABLE IF NOT EXISTS stock (item TEXT PRIMARY KEY, on_hand INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS reservations (reference TEXT, item TEXT, quantity INTEGER, state TEXT);
INSERT OR IGNORE INTO stock VALUES ('laptop', 100000), ('dock', 100000), ('monitor', 100000), ('headset', 0);
"""


class Line(BaseModel):
    """One item of an order."""

    item: str
    quantity: int


class Reservation(BaseModel):
    """What to set aside, and for which order."""

    reference: str
    lines: list[Line]


class Release(BaseModel):
    """Which order's items to put back."""

    reference: str


def build(folder: Path | None = None) -> Service:
    """Make the service.

    Args:
        folder: Where its database is kept. The default is ``SERVICE_DATA``.

    Returns:
        The service.
    """
    service = Service("inventory", TABLES, folder)

    @service.write("/reservations", Reservation)
    def reserve(connection: sqlite3.Connection, body: Reservation) -> dict[str, Any]:
        """Set every item aside, or none of them."""
        for line in body.lines:
            taken = connection.execute(
                "UPDATE stock SET on_hand = on_hand - ? WHERE item = ? AND on_hand >= ?",
                [line.quantity, line.item, line.quantity],
            )
            if not taken.rowcount:
                raise RefusedError("OutOfStock", f"not enough {line.item} in stock")
            connection.execute(
                "INSERT INTO reservations VALUES (?, ?, ?, 'reserved')", [body.reference, line.item, line.quantity]
            )
        return {"reserved": sum(line.quantity for line in body.lines)}

    @service.write("/releases", Release)
    def release(connection: sqlite3.Connection, body: Release) -> dict[str, Any]:
        """Put an order's items back on the shelf."""
        held = connection.execute(
            "SELECT item, quantity FROM reservations WHERE reference = ? AND state = 'reserved'", [body.reference]
        ).fetchall()
        for line in held:
            connection.execute(
                "UPDATE stock SET on_hand = on_hand + ? WHERE item = ?", [line["quantity"], line["item"]]
            )
        connection.execute("UPDATE reservations SET state = 'put back' WHERE reference = ?", [body.reference])
        return {"released": sum(line["quantity"] for line in held)}

    facts(service, "SELECT quantity || ' x ' || item AS what, state FROM reservations WHERE reference GLOB ?")
    return service
