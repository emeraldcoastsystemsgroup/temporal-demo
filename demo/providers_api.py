"""The form for a provider of models: its fields, its models, and one small call that shows whether it works.

    GET  /api/providers                  every provider
    GET  /api/providers/{id}             its fields, what is in them, and its models
    POST /api/providers/{id}             {"values", "model", "label"}: keep the fields, then try the model and offer it
    POST /api/providers/models/remove    {"model"}: take a model off the lists

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from dataclasses import asdict
from typing import Annotated, Any

from fastapi import APIRouter, Body, HTTPException, Request

from agent import library, setup

from .workers import WorkerPool

router = APIRouter(prefix="/api/providers")

JsonBody = Annotated[dict[str, Any], Body()]


def _pool(request: Request) -> WorkerPool:
    """Find the worker processes.

    Args:
        request: The web request.
    """
    return request.app.state.pool  # type: ignore[no-any-return]


@router.get("")
async def all_providers() -> dict[str, Any]:
    """Return every provider, and whether Cline's library is here, which knows most of them."""
    return {"providers": setup.providers(), "library": library.folder() is not None}


@router.get("/{provider_id}")
async def one_provider(request: Request, provider_id: str) -> dict[str, Any]:
    """Return a provider's fields and models.

    Args:
        request: The web request.
        provider_id: The provider's id.
    """
    _start_library(request, provider_id)
    return await setup.provider(provider_id)


@router.post("/models/remove")
async def remove_model(request: Request, body: JsonBody) -> dict[str, str]:
    """Take a model off the pages' lists.

    Args:
        request: The web request.
        body: The ``model``'s id.

    Returns:
        The model that is gone.
    """
    model = str(body.get("model", ""))
    try:
        setup.drop(model)
    except LookupError as error:
        raise HTTPException(404, str(error)) from error
    _renew_harness(request)
    return {"removed": model}


@router.post("/{provider_id}")
async def use_provider(request: Request, provider_id: str, body: JsonBody) -> dict[str, Any]:
    """Keep what a person filled in, try the model, and offer it on the pages when it answers.

    Args:
        request: The web request.
        provider_id: The provider's id.
        body: The ``values`` by the field's path, the ``model``'s name at the provider, and the ``label`` it gets.

    Returns:
        Whether it ``works`` and what it ``says``.
    """
    _start_library(request, provider_id)
    try:
        setup.fill_in(provider_id, dict(body.get("values") or {}))
        tried = await setup.use(provider_id, str(body.get("model") or ""), str(body.get("label") or ""))
    except setup.RefusedError as error:
        raise HTTPException(400, str(error)) from error
    if tried.works:
        _renew_harness(request)
    return asdict(tried)


def _start_library(request: Request, provider_id: str) -> None:
    """Make sure that the service runs that calls this provider, if it is not called directly."""
    try:
        if setup.find(provider_id).through_library:
            _pool(request).ensure("library")
    except LookupError as error:
        raise HTTPException(404, str(error)) from error


def _renew_harness(request: Request) -> None:
    """Start the harness again, which reads the list of models when it starts. Temporal carries a running post over."""
    pool = _pool(request)
    if any(worker.kind == "harness" for worker in pool.live()):
        pool.stop_all("harness")
