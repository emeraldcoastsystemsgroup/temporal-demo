"""The finance system: numbered documents that are never deleted, only reversed by another document.

It stands for the system every company has that is not in the cluster: behind a firewall, reachable only from its own
computer (it listens on a socket file, not on a network port). The one worker beside it sends one request at a time.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from .base import Service, facts

TABLES = """
CREATE TABLE IF NOT EXISTS documents
    (number INTEGER PRIMARY KEY AUTOINCREMENT, process TEXT, reference TEXT, kind TEXT, amount REAL);
INSERT INTO documents SELECT 1900000000, '', '', 'opening', 0 WHERE NOT EXISTS (SELECT 1 FROM documents);
"""


class Document(BaseModel):
    """One document: an invoice, or a customer's master record. ``process`` is the workflow it belongs to."""

    process: str
    reference: str
    kind: str
    amount: float = 0


def build(folder: Path | None = None) -> Service:
    """Make the service.

    Args:
        folder: Where its database is kept. The default is ``SERVICE_DATA``.

    Returns:
        The service.
    """
    service = Service("ledger", TABLES, folder)

    @service.write("/documents", Document)
    def post(connection: sqlite3.Connection, body: Document) -> dict[str, Any]:
        """Post a document and give it the next number."""
        row = [body.process, body.reference, body.kind, body.amount]
        made = connection.execute("INSERT INTO documents (process, reference, kind, amount) VALUES (?, ?, ?, ?)", row)
        return {"document": str(made.lastrowid)}

    facts(
        service,
        "SELECT kind || ' ' || number AS what, CASE WHEN amount THEN printf('$%,.2f', amount) ELSE 'posted' END "
        "AS state FROM documents WHERE process GLOB ?",
    )
    return service
