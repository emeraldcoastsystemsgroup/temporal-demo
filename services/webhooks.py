"""Where other systems deliver their messages. Each one becomes a signal to the workflow it is about.

A sender knows a workflow's id, not how to speak to Temporal, so this is the translator. Temporal stores the signal
before it answers: once the sender has its 200, the message is safe even if no worker is running.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from temporalio.client import Client
from temporalio.service import RPCError, RPCStatusCode

from blocks.inbox import Message
from tour.shared import connect


def build(client: Client | None = None) -> FastAPI:
    """Make the receiver.

    Args:
        client: The connection to Temporal. Without one it connects by itself when it starts.

    Returns:
        The web application.
    """

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        """Connect to Temporal when the receiver starts, unless it was given a connection.

        Args:
            app: The web application.
        """
        app.state.client = client or await connect()
        yield

    api = FastAPI(title="webhooks", lifespan=lifespan)

    @api.get("/healthz")
    def healthz() -> dict[str, str]:
        """Whether the service runs, for Kubernetes."""
        return {"service": "webhooks"}

    @api.post("/events/{workflow_id}")
    async def event(workflow_id: str, message: Message) -> dict[str, str]:
        """Pass a message on to its workflow. One that has ended does not need it any more."""
        try:
            await api.state.client.get_workflow_handle(workflow_id).signal("message", message)
        except RPCError as error:
            if error.status != RPCStatusCode.NOT_FOUND:
                raise
            return {"message": "that process has ended"}
        return {"message": "delivered"}

    return api
