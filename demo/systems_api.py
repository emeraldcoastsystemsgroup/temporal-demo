"""The business page's API: the pods, what every system holds about a process, and the controls.

GET  /api/systems                       the pods, or why there are none
GET  /api/systems/facts/{process}       what each system holds about one process
POST /api/systems/pods/{name}/crash     kill -9 in one pod
POST /api/systems/workers               {"count": n}: run this many general workers

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Body, HTTPException, Request

from blocks.kubernetes import NotRunningError, as_dicts

from . import languages
from .company import TITLES, Company

router = APIRouter(prefix="/api/systems")


def _company(request: Request) -> Company:
    """Find the systems.

    Args:
        request: The web request.
    """
    return request.app.state.scenarios.stage.company  # type: ignore[no-any-return]


@router.get("")
async def pods(request: Request) -> dict[str, Any]:
    """List the pods.

    Args:
        request: The web request.

    Returns:
        Whether the cluster runs, and its pods.
    """
    try:
        return {"running": True, "pods": as_dicts(await _company(request).kubernetes.pods())}
    except NotRunningError as error:
        return {"running": False, "pods": [], "reason": str(error)}


@router.get("/facts/{process}")
async def facts(request: Request, process: str) -> list[dict[str, Any]]:
    """Return what each system holds about a process, in the order a person would check them.

    Args:
        request: The web request.
        process: The business process's id.

    Returns:
        One entry for each system.
    """
    found = await _company(request).facts(process)
    return [{"system": name, "title": TITLES[name], "rows": rows} for name, rows in found.items() if rows]


@router.post("/pods/{name}/crash")
async def crash(request: Request, name: str) -> dict[str, str]:
    """Kill one pod's process.

    Args:
        request: The web request.
        name: The pod's name.

    Returns:
        The pod that was killed.
    """
    try:
        await _company(request).kubernetes.crash(name)
    except LookupError as error:
        raise HTTPException(404, str(error)) from error
    except NotRunningError as error:
        raise HTTPException(409, str(error)) from error
    return {"name": name}


@router.post("/workers")
async def workers(request: Request, body: Annotated[dict[str, int], Body()]) -> dict[str, int]:
    """Run this many general workers, in the language that carries out the business processes for the request.

    Args:
        request: The web request.
        body: The ``count`` of general workers.

    Returns:
        How many there will be.
    """
    count = max(0, min(5, body.get("count", 1)))
    try:
        await _company(request).kubernetes.scale(languages.named("general-worker"), count)
    except NotRunningError as error:
        raise HTTPException(409, str(error)) from error
    return {"count": count}
