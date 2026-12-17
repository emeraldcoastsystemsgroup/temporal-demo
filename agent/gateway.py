"""The sandbox's only way out: a small web server that passes on calls to the model and runs the order commands.

The harness can read files, write programs and run them, so it lives in a sandbox with no network. This server is
what it can reach instead:

    /v1/...        the models' API: each request goes to the server of the model it names, with the key added here,
                   so the agent never sees one
    /shop          the order system (shop.py)
    /c/{token}/... the same two for one conversation of a harness that is a program. Its model calls are translated,
                   held and recorded (sessions.py), and an order needs a person's agreement here

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Awaitable
from typing import Annotated, Any

import httpx
from fastapi import Body, FastAPI, Request, Response
from fastapi.responses import PlainTextResponse, StreamingResponse

from . import models, shared
from .dialects import dialect_of
from .models import Model
from .sessions import Sessions
from .shop import Shop, ShopError

JsonBody = Annotated[dict[str, Any], Body()]


def build(shop: Shop | None, sessions: Sessions) -> FastAPI:
    """Make the web server that stands between the sandbox and everything outside it.

    Args:
        shop: Carries out the order commands. Without one they say that there is no shop.
        sessions: The conversations of the harnesses that are programs.

    Returns:
        The web application.
    """
    app = FastAPI(openapi_url=None)
    http = httpx.AsyncClient(timeout=httpx.Timeout(None, connect=5))

    @app.api_route("/v1/{path:path}", methods=["GET", "POST"])
    async def call_model(path: str, request: Request) -> Response:
        """Pass the request to its model's server, and stream the answer back."""
        if shared.MODEL_DOWN.exists():
            return PlainTextResponse("the model is switched off", 503)
        body = await request.body()
        try:
            model, body = _addressed(body)
        except LookupError as error:
            return PlainTextResponse(str(error), 404)
        outgoing = http.build_request(
            request.method,
            f"{model.url}/{path}",
            content=body,
            headers={"Content-Type": request.headers.get("content-type", "application/json"), **model.headers},
        )
        try:
            answer = await http.send(outgoing, stream=True)
        except httpx.TransportError as error:
            return PlainTextResponse(f"the model server does not answer: {error}", 502)
        return StreamingResponse(
            _pass_on(answer), answer.status_code, media_type=answer.headers.get("content-type", "application/json")
        )

    @app.post("/shop")
    async def run_shop(body: JsonBody) -> PlainTextResponse:
        """Run one order command for OpenCode, which has asked a person already."""
        return await _printed(shop.run(_words(body)) if shop else None)

    @app.post("/c/{token}/shop")
    async def run_shop_for(token: str, body: JsonBody) -> PlainTextResponse:
        """Run one order command for a conversation, if it may."""
        session = sessions.by_token(token)
        return await _printed(session.shop(_words(body), shop) if shop and session else None)

    @app.post("/c/{token}/{path:path}")
    async def call_model_for(token: str, path: str, request: Request) -> Response:
        """Answer one model call of a conversation."""
        session, dialect = sessions.by_token(token), dialect_of(request.url.path)
        if session is None or dialect is None:
            return PlainTextResponse("there is nothing here", 404)
        return await session.call(dialect, (await request.body()).decode())

    return app


def _words(body: dict[str, Any]) -> list[str]:
    """Read the words of an order command."""
    return [str(word) for word in body.get("words", [])]


async def _printed(command: Awaitable[str] | None) -> PlainTextResponse:
    """Answer an order command with what it prints, or with what is wrong with it.

    Args:
        command: The command, about to run. None when there is nothing that could run it.

    Returns:
        The response.
    """
    if command is None:
        return PlainTextResponse("there is no order system here", 404)
    try:
        return PlainTextResponse(await command)
    except ShopError as error:
        return PlainTextResponse(str(error), 400)


def _addressed(body: bytes) -> tuple[Model, bytes]:
    """Find the model that a request names, and address the request to it.

    This is what makes a model a setting of one request: the harness writes another name, and the next call goes to
    another server.

    Args:
        body: The request's body. Without one it is for the default model.

    Returns:
        The model, and the body its server gets: the same one, unless that server wants something changed.

    Raises:
        LookupError: There is no model of that name.
    """
    if not body:
        return models.find(""), body
    request = json.loads(body)
    model = models.find(request["model"])
    ready = model.prepared(request)
    return model, body if ready == request else json.dumps(ready).encode()


async def _pass_on(answer: httpx.Response) -> AsyncIterator[bytes]:
    """Pass the model's answer on, piece by piece.

    Args:
        answer: The model server's answer.
    """
    try:
        async for piece in answer.aiter_bytes():
            yield piece
    finally:
        await answer.aclose()
