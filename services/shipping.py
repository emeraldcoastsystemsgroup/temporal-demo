"""The carrier: book a parcel, and tell the sender by a message when it was delivered.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import sqlite3
import time
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from .base import RefusedError, Service, facts

TABLES = """
CREATE TABLE IF NOT EXISTS parcels (id INTEGER PRIMARY KEY, reference TEXT, state TEXT, delivered REAL);
"""

NOT_SERVED = "Antarctica"
"""The one place this carrier does not go."""


class Parcel(BaseModel):
    """What to send where. ``seconds`` is how long the pretend journey takes."""

    reference: str
    address: str
    seconds: float = 3


class Cancellation(BaseModel):
    """Which parcel to call back."""

    reference: str


def build(folder: Path | None = None) -> Service:
    """Make the service.

    Args:
        folder: Where its database is kept. The default is ``SERVICE_DATA``.

    Returns:
        The service.
    """
    service = Service("shipping", TABLES, folder)

    @service.write("/parcels", Parcel)
    def book(connection: sqlite3.Connection, body: Parcel) -> dict[str, Any]:
        """Book a pickup. The message "delivered" follows when the parcel arrives."""
        if NOT_SERVED.lower() in body.address.lower():
            raise RefusedError("NotServed", f"no delivery to {body.address}", 422)
        row = [body.reference, time.time() + body.seconds]
        made = connection.execute("INSERT INTO parcels (reference, state, delivered) VALUES (?, 'sent', ?)", row)
        tracking = f"TRK-{made.lastrowid:06d}"
        message = {"id": f"{tracking}-delivered", "kind": "delivered", "data": {"tracking": tracking}}
        service.later(connection, body.seconds, body.reference, message)
        return {"tracking": tracking}

    @service.write("/cancellations", Cancellation)
    def cancel(connection: sqlite3.Connection, body: Cancellation) -> dict[str, Any]:
        """Call a parcel back."""
        called_back = connection.execute(
            "UPDATE parcels SET state = 'called back' WHERE reference = ?", [body.reference]
        )
        return {"called_back": called_back.rowcount}

    @service.api.get("/parcels/{reference}")
    def where(reference: str) -> dict[str, Any]:
        """Where a parcel is now, for a sender who did not get the message."""
        with service.database() as connection:
            parcel = connection.execute("SELECT * FROM parcels WHERE reference = ?", [reference]).fetchone()
        if parcel is None:
            raise RefusedError("NotFound", f"no parcel for {reference}", 404)
        arrived = parcel["state"] == "sent" and parcel["delivered"] <= time.time()
        return {"state": "delivered" if arrived else parcel["state"], "tracking": f"TRK-{parcel['id']:06d}"}

    facts(
        service,
        "SELECT printf('TRK-%06d', id) AS what, CASE WHEN state = 'sent' AND delivered <= unixepoch('subsec') "
        "THEN 'delivered' ELSE state END AS state FROM parcels WHERE reference GLOB ?",
    )
    return service
