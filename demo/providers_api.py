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

from fastapi import APIRouter, Body, HTTPException

from agent import setup

router = APIRouter(prefix="/api/providers")

JsonBody = Annotated[dict[str, Any], Body()]


@router.get("")
async def all_providers() -> dict[str, Any]:
    """Return every provider of ``providers.toml``."""
    return {"providers": setup.providers()}


@router.get("/{provider_id}")
async def one_provider(provider_id: str) -> dict[str, Any]:
    """Return a provider's fields and models.

    Args:
        provider_id: The provider's id.
    """
    try:
        return await setup.provider(provider_id)
    except LookupError as error:
        raise HTTPException(404, str(error)) from error


@router.post("/models/remove")
async def remove_model(body: JsonBody) -> dict[str, str]:
    """Take a model off the pages' lists.

    Args:
        body: The ``model``'s id.

    Returns:
        The model that is gone.
    """
    model = str(body.get("model", ""))
    try:
        setup.drop(model)
    except LookupError as error:
        raise HTTPException(404, str(error)) from error
    return {"removed": model}


@router.post("/{provider_id}")
async def use_provider(provider_id: str, body: JsonBody) -> dict[str, Any]:
    """Keep what a person filled in, try the model, and offer it on the pages when it answers.

    The next model call reads the lists again, so nothing has to be restarted.

    Args:
        provider_id: The provider's id.
        body: The ``values`` by the field's path, the ``model``'s name at the provider, and the ``label`` it gets.

    Returns:
        Whether it ``works`` and what it ``says``.
    """
    try:
        setup.fill_in(provider_id, dict(body.get("values") or {}))
        tried = await setup.use(provider_id, str(body.get("model") or ""), str(body.get("label") or ""))
    except setup.RefusedError as error:
        raise HTTPException(400, str(error)) from error
    except LookupError as error:
        raise HTTPException(404, str(error)) from error
    return asdict(tried)
