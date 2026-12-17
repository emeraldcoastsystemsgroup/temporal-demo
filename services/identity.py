"""An outside provider's identity checks. A check takes a while, so its answer arrives later, by a message.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from .base import Service, facts

TABLES = "CREATE TABLE IF NOT EXISTS checks (id INTEGER PRIMARY KEY, reference TEXT, name TEXT, state TEXT);"

MATCHES = {"Sam Rivera": 61}
"""How sure the provider is, in percent, that a person is who they say. Everyone else is 97."""

SANCTIONED = {"Victor Drago"}
"""The pretend list of people nobody may do business with."""

CHECK_SECONDS = 2.0


class Check(BaseModel):
    """A person to check, and whether their documents are there."""

    reference: str
    name: str
    documents: bool = True


class Documents(BaseModel):
    """The documents of a person who is being checked have arrived."""

    reference: str


class Screening(BaseModel):
    """A name to look up on the sanctions list."""

    reference: str
    name: str


def build(folder: Path | None = None) -> Service:
    """Make the service.

    Args:
        folder: Where its database is kept. The default is ``SERVICE_DATA``.

    Returns:
        The service.
    """
    service = Service("identity", TABLES, folder)

    def answer_later(connection: sqlite3.Connection, reference: str, name: str) -> None:
        """Send the check's result after a while.

        Args:
            connection: The open transaction.
            reference: The applicant.
            name: The applicant's name, which decides the result.
        """
        match = MATCHES.get(name, 97)
        connection.execute("UPDATE checks SET state = ? WHERE reference = ?", [f"{match}% match", reference])
        service.later(
            connection,
            CHECK_SECONDS,
            reference,
            {"id": f"check-{reference}", "kind": "identity", "data": {"match": match}},
        )

    @service.write("/checks", Check)
    def start(connection: sqlite3.Connection, body: Check) -> dict[str, Any]:
        """Start a check. The message "identity" follows, once the documents are there."""
        connection.execute(
            "INSERT INTO checks (reference, name, state) VALUES (?, ?, 'waiting for documents')",
            [body.reference, body.name],
        )
        if body.documents:
            answer_later(connection, body.reference, body.name)
        return {"state": "started" if body.documents else "waiting for documents"}

    @service.write("/documents", Documents)
    def documents(connection: sqlite3.Connection, body: Documents) -> dict[str, Any]:
        """Receive the documents that the person uploaded."""
        row = connection.execute("SELECT name FROM checks WHERE reference = ?", [body.reference]).fetchone()
        if row:
            answer_later(connection, body.reference, row["name"])
        return {"state": "started" if row else "no such check"}

    @service.write("/screenings", Screening)
    def screen(_: sqlite3.Connection, body: Screening) -> dict[str, Any]:
        """Look a name up on the sanctions list."""
        return {"listed": body.name in SANCTIONED}

    facts(service, "SELECT name AS what, state FROM checks WHERE reference GLOB ?")
    return service
