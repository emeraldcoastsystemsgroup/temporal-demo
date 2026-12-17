"""E-mail to customers. Nothing is really sent: the service keeps what it was asked to send.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from .base import Service, facts

TABLES = "CREATE TABLE IF NOT EXISTS notices (id INTEGER PRIMARY KEY, reference TEXT, text TEXT);"


class Notice(BaseModel):
    """What to tell the customer."""

    reference: str
    text: str


def build(folder: Path | None = None) -> Service:
    """Make the service.

    Args:
        folder: Where its database is kept. The default is ``SERVICE_DATA``.

    Returns:
        The service.
    """
    service = Service("notices", TABLES, folder)

    @service.write("/notices", Notice)
    def send(connection: sqlite3.Connection, body: Notice) -> dict[str, Any]:
        """Send one message."""
        made = connection.execute("INSERT INTO notices (reference, text) VALUES (?, ?)", [body.reference, body.text])
        return {"notice": made.lastrowid}

    facts(service, "SELECT text AS what, 'sent' AS state FROM notices WHERE reference GLOB ?")
    return service
