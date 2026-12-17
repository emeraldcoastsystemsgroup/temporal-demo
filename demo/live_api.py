"""The Live code page's API. ``{program}`` is order, release or incident.

    GET  /api/live/{program}                  the code, the run (?id=, or the newest), the workers and the last runs
    POST /api/live/{program}/runs             {"choice": "120"}: start a run, as one of the page's buttons does
    POST /api/live/{program}/workers          start a worker
    POST /api/live/{program}/workers/kill     kill the worker that is busy with the newest run
    POST /api/live/{program}/bug              {"on": true | false}: write a bug into the file, or take it out
    POST /api/live/{program}/switch           {"off": true | false}: the carrier, or the model

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from typing import Annotated, Any

import httpx
from fastapi import APIRouter, Body, Depends, HTTPException, Request
from temporalio.service import RPCError

from blocks.kubernetes import NotRunningError

from .live import LiveDesk

router = APIRouter(prefix="/api/live/{program}")

JsonBody = Annotated[dict[str, Any], Body()]
"""A JSON object in the request body."""


def _desk(request: Request, program: str) -> LiveDesk:
    """Find a program's desk. The application made them at its start."""
    desk: LiveDesk | None = request.app.state.desks.get(program)
    if desk is None:
        raise HTTPException(404, f"there is no program {program!r}")
    return desk


Desk = Annotated[LiveDesk, Depends(_desk)]
"""The desk of the program in the address."""


@router.get("")
async def view(desk: Desk, id: str = "", have: str = "") -> dict[str, Any]:
    """Describe the whole page.

    Args:
        desk: The program's desk.
        id: The run to show. Without one it is the newest.
        have: The version of the code that the page has already.

    Returns:
        The code, the run, the workers and the last runs.
    """
    try:
        return await desk.view(id, have)
    except RPCError as error:
        raise HTTPException(503, f"Temporal does not answer: {error}") from error


@router.post("/runs")
async def start(desk: Desk, body: JsonBody) -> dict[str, str]:
    """Start a run.

    Args:
        desk: The program's desk.
        body: The ``choice``: which of the page's buttons.

    Returns:
        The run's id.
    """
    choice = str(body.get("choice"))
    if choice not in dict(desk.story.buttons):
        raise HTTPException(400, f"choose one of {', '.join(dict(desk.story.buttons))}")
    try:
        return {"id": await desk.start(choice)}
    except (NotRunningError, TimeoutError, httpx.HTTPError) as error:
        raise HTTPException(503, str(error)) from error


@router.post("/workers")
async def start_worker(desk: Desk) -> dict[str, str]:
    """Start one more worker.

    Args:
        desk: The program's desk.

    Returns:
        Its name.
    """
    try:
        return {"name": desk.start_worker()}
    except ValueError as error:
        raise HTTPException(409, str(error)) from error


@router.post("/workers/kill")
async def kill_worker(desk: Desk) -> dict[str, str]:
    """Kill the worker that is busy with the newest run, or any worker when none is.

    Args:
        desk: The program's desk.

    Returns:
        Its name.
    """
    try:
        return {"name": desk.kill_worker()}
    except (ValueError, LookupError) as error:
        raise HTTPException(409, str(error)) from error


@router.post("/bug")
async def bug(desk: Desk, body: JsonBody) -> dict[str, bool]:
    """Write a bug into the workflow's source file, or take it out again.

    Args:
        desk: The program's desk.
        body: ``on`` is true or false.

    Returns:
        Whether the code has the bug now.
    """
    wanted = bool(body.get("on"))
    try:
        desk.change_code(wanted)
    except ValueError as error:
        raise HTTPException(409, str(error)) from error
    return {"on": wanted}


@router.post("/switch")
async def switch(desk: Desk, body: JsonBody) -> dict[str, bool]:
    """Switch off what the program depends on, or switch it on again.

    Args:
        desk: The program's desk.
        body: ``off`` is true or false.

    Returns:
        Whether it is off now.
    """
    desk.story.switch.set(bool(body.get("off")))
    return {"off": desk.story.switch.is_off}
