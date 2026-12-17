"""What every microservice here has: its own database, safe repeats, messages to others, and faults to practise on.

**Safe repeats.** Every write carries an ``Idempotency-Key``. The answer is stored with the change it made, in one
transaction, so the same request sent again gets the same answer and changes nothing.

**Messages.** A service that has something to say later (a parcel was delivered) writes the message to its ``outbox``
table together with the change. A loop sends what is due until the receiver has accepted it, so a message survives a
crash of the service. It may also arrive twice: the receiver must count it once.

**Faults**, set with ``POST /faults``, are the things that go wrong between systems:

    down             every request but /healthz, /faults and /facts is answered 503
    lose_replies     the work is done, but the caller gets a 504 instead of the answer
    repeat_messages  every message is sent twice
    lose_messages    messages are never sent

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

# No "from __future__ import annotations" here: the web framework reads the types of the functions made below.

import asyncio
import contextlib
import inspect
import json
import os
import sqlite3
import time
from collections.abc import AsyncIterator, Callable, Iterator
from pathlib import Path
from typing import Annotated, Any

import httpx
from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

FAULTS = ("", "down", "lose_replies", "repeat_messages", "lose_messages")

COMMON_TABLES = """
CREATE TABLE IF NOT EXISTS answers (key TEXT PRIMARY KEY, answer TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS outbox (id INTEGER PRIMARY KEY, path TEXT, body TEXT, due REAL, sent INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS fault (mode TEXT, times INTEGER);
"""

Handler = Callable[[sqlite3.Connection, Any], dict[str, Any]]


class RefusedError(Exception):
    """The service understood the request and says no. Asking again will not help."""

    def __init__(self, error: str, message: str, status: int = 409) -> None:
        """Keep what the caller is told.

        Args:
            error: The error's name, for programs.
            message: The reason, for people.
            status: The HTTP status of the answer.
        """
        super().__init__(message)
        self.error, self.message, self.status = error, message, status


class Fault(BaseModel):
    """A fault to switch on, for the next ``times`` requests or messages. An empty mode switches it off."""

    mode: str = ""
    times: int = 1_000_000


class Service:
    """One microservice. ``write`` and ``read`` add its operations; ``later`` sends a message."""

    def __init__(self, name: str, tables: str, folder: Path | None = None) -> None:
        """Open the service's database and add the routes that every service has.

        Args:
            name: The service's name.
            tables: The SQL that makes its tables.
            folder: Where the database is kept. The default is ``SERVICE_DATA``.
        """
        self.name = name
        self.folder = folder or Path(os.environ.get("SERVICE_DATA", Path(__file__).parent / "state"))
        self.seconds = float(os.environ.get("SERVICE_SECONDS", "0.4"))
        self.messages_to = os.environ.get("WEBHOOKS_URL", "http://webhooks")
        self.api = FastAPI(title=name, lifespan=self._lifespan)
        self.folder.mkdir(parents=True, exist_ok=True)
        with self.database() as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.executescript(COMMON_TABLES + tables)
        self._common_routes()

    @contextlib.contextmanager
    def database(self) -> Iterator[sqlite3.Connection]:
        """Open a transaction: everything in the block happens, or nothing does.

        Returns:
            The open transaction, for the length of the block.
        """
        connection = sqlite3.connect(self.folder / f"{self.name}.db", timeout=10)
        connection.row_factory = sqlite3.Row
        try:
            with connection:
                yield connection
        finally:
            connection.close()

    # ------------------------------------------------------------------------------------------------ operations

    def write(self, path: str, model: type[BaseModel]) -> Callable[[Handler], Handler]:
        """Add an operation that changes something: ``POST path``, done once however often it is sent.

        Args:
            path: The operation's path.
            model: The shape of the request's body.

        Returns:
            A decorator for the function that does the work.
        """

        def add(handler: Handler) -> Handler:
            """Make the function an operation of the service.

            Args:
                handler: Does the work inside the transaction and returns the answer.

            Returns:
                The same function.
            """

            def operation(
                body: model,  # type: ignore[valid-type]
                idempotency_key: Annotated[str, Header()],
            ) -> JSONResponse:
                """Answer a request: with the stored answer when it was seen before, otherwise by doing the work.

                Args:
                    body: The request's body.
                    idempotency_key: The caller's name for this piece of work.

                Returns:
                    The answer, as JSON.
                """
                time.sleep(self.seconds)  # a service takes a moment
                with self.database() as connection:
                    connection.execute("BEGIN IMMEDIATE")
                    seen = connection.execute("SELECT answer FROM answers WHERE key = ?", [idempotency_key]).fetchone()
                    answer = json.loads(seen["answer"]) if seen else handler(connection, body)
                    if not seen:
                        connection.execute("INSERT INTO answers VALUES (?, ?)", [idempotency_key, json.dumps(answer)])
                if self._fault("lose_replies"):
                    return JSONResponse({"error": "GatewayTimeout", "message": "no answer in time"}, 504)
                return JSONResponse(answer, headers={"Idempotent-Replay": "true"} if seen else {})

            description = (inspect.getdoc(handler) or "").split("\n\n")[0]
            self.api.post(path, name=handler.__name__, description=description)(operation)
            return handler

        return add

    def later(self, connection: sqlite3.Connection, seconds: float, workflow_id: str, message: dict[str, Any]) -> None:
        """Send a message to a workflow after a while. It is stored in the caller's transaction.

        Args:
            connection: The open transaction.
            seconds: How long to wait before it is sent.
            workflow_id: The workflow the message is for.
            message: The message's id, kind and data.
        """
        body = json.dumps(message)
        connection.execute(
            "INSERT INTO outbox (path, body, due) VALUES (?, ?, ?)",
            [f"/events/{workflow_id}", body, time.time() + seconds],
        )

    def _common_routes(self) -> None:
        """Add the routes that every service has: health, faults, and the answers for refusals."""

        @self.api.middleware("http")
        async def refuse_while_down(request: Request, call_next: Any) -> Any:
            """Answer 503 while the fault ``down`` is on.

            Args:
                request: The web request.
                call_next: Passes the request on.

            Returns:
                The answer.
            """
            if request.url.path not in ("/healthz", "/faults", "/facts") and self._fault("down"):
                return JSONResponse({"error": "Unavailable", "message": f"{self.name} is down"}, 503)
            return await call_next(request)

        @self.api.exception_handler(RefusedError)
        async def refused(_: Request, error: RefusedError) -> JSONResponse:
            """Turn a refusal into an answer.

            Args:
                _: The web request, which is not used.
                error: The refusal.

            Returns:
                The answer, with the refusal's status.
            """
            return JSONResponse({"error": error.error, "message": error.message}, error.status)

        @self.api.get("/healthz")
        def healthz() -> dict[str, str]:
            """Whether the service runs, for Kubernetes."""
            return {"service": self.name}

        @self.api.post("/faults")
        def set_fault(fault: Fault) -> Fault:
            """Switch a fault on or off.

            Args:
                fault: The fault, and how many times it happens.

            Returns:
                The fault that is on now.

            Raises:
                RefusedError: There is no such fault.
            """
            if fault.mode not in FAULTS:
                raise RefusedError("UnknownFault", f"choose one of {', '.join(FAULTS[1:])}", 400)
            with self.database() as connection:
                connection.execute("DELETE FROM fault")
                if fault.mode:
                    connection.execute("INSERT INTO fault VALUES (?, ?)", [fault.mode, fault.times])
            return fault

    def _fault(self, mode: str) -> bool:
        """Whether this fault is on. Asking uses up one of its times.

        Args:
            mode: The fault to ask about.

        Returns:
            True when it is on.
        """
        with self.database() as connection:
            return bool(
                connection.execute("UPDATE fault SET times = times - 1 WHERE mode = ? AND times > 0", [mode]).rowcount
            )

    # ------------------------------------------------------------------------------------------------ messages

    @contextlib.asynccontextmanager
    async def _lifespan(self, _: FastAPI) -> AsyncIterator[None]:
        """Send messages for as long as the service runs.

        Args:
            _: The web application, which is not used.
        """
        sender = asyncio.create_task(self._send_messages())
        yield
        sender.cancel()

    async def _send_messages(self) -> None:
        """Send every message that is due, again and again until its receiver has accepted it."""
        async with httpx.AsyncClient(base_url=self.messages_to, timeout=5) as http:
            while True:
                with self.database() as connection:
                    due = connection.execute(
                        "SELECT * FROM outbox WHERE sent = 0 AND due <= ?", [time.time()]
                    ).fetchall()
                for message in due:
                    await self._send(http, message)
                await asyncio.sleep(0.1)

    async def _send(self, http: httpx.AsyncClient, message: sqlite3.Row) -> None:
        """Send one message, and mark it as sent when the receiver has accepted it.

        Args:
            http: The connection to the receiver.
            message: The message's row in the outbox.
        """
        lost = self._fault("lose_messages")
        for _ in range(0 if lost else 2 if self._fault("repeat_messages") else 1):
            try:
                (await http.post(message["path"], json=json.loads(message["body"]))).raise_for_status()
            except httpx.HTTPError:
                return  # not accepted: it stays in the outbox and is sent again
        with self.database() as connection:
            connection.execute("UPDATE outbox SET sent = 1 WHERE id = ?", [message["id"]])


def facts(service: Service, query: str) -> None:
    """Add ``GET /facts?reference=...``: what this system holds about one process, for people to compare.

    ``query`` selects the columns ``what`` and ``state``, with the reference as its one parameter. It compares with
    ``GLOB``, so ``bulk-1-*`` asks about a whole batch.

    Args:
        service: The service to add the route to.
        query: The SQL that reads the facts.
    """

    @service.api.get("/facts")
    def read(reference: str) -> list[dict[str, Any]]:
        """Return what this system holds about one process.

        Args:
            reference: The process, or a pattern that matches several.

        Returns:
            One entry for each thing the system holds, with its state.
        """
        with service.database() as connection:
            return [dict(row) for row in connection.execute(query, [reference])]
