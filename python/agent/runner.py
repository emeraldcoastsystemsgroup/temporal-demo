"""The other way in: a small web server through which workers and the chat page reach the harnesses that are programs.

It stands beside ``gateway.py`` in the same process, on a socket that no sandbox sees. ``client.py`` calls it.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import Body, FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import TypeAdapter

from .sessions import Sessions
from .shared import Answer, Post

JsonBody = Annotated[dict[str, Any], Body()]

POST, ANSWERS = TypeAdapter(Post), TypeAdapter(list[Answer])


def build(sessions: Sessions) -> FastAPI:
    """Make the web server.

    Args:
        sessions: The conversations.

    Returns:
        The web application.
    """
    app = FastAPI(openapi_url=None)

    @app.exception_handler(LookupError)
    async def unknown(request: Request, error: LookupError) -> JSONResponse:
        """Say that there is no such harness."""
        return JSONResponse({"error": str(error)}, 404)

    @app.get("/")
    async def ready() -> dict[str, bool]:
        """Say that it runs."""
        return {"ready": True}

    @app.post("/run")
    async def run(body: JsonBody) -> dict[str, Any]:
        """Do one named piece of work for a post, and answer when it is over."""
        post = POST.validate_python(body["post"])
        answers = ANSWERS.validate_python(body["answers"])
        return await sessions.of(post.session, post.harness).run(post, str(body["name"]), answers)

    @app.post("/stop")
    async def stop(body: JsonBody) -> dict[str, bool]:
        """Stop the harness of a conversation."""
        await sessions.of(body["session"], body["harness"]).stop()
        return {"stopped": True}

    @app.get("/{harness}/{name}")
    async def look(harness: str, name: str, message_id: str = "") -> dict[str, Any]:
        """Return a conversation as the harness has it now: its context, the newest post's answer, open questions."""
        session = sessions.of(name, harness)
        return {"context": session.context, "messages": session.written(message_id), "waiting": session.waiting}

    return app
