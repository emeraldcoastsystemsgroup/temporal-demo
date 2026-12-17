"""The integrations page's API: the products that can be attached, what each one can do, and the latest tickets.

GET  /api/products                    the products, and what is known of them
GET  /api/products/{id}?find=<words>  what one can do, from its own description
GET  /api/products/gitea/tickets      the latest tickets, each with its workflow
POST /api/products/gitea/ready        attach the ticket system, and start its worker

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from typing import Any

import httpx
from fastapi import APIRouter, HTTPException, Request
from temporalio.client import Client

from blocks.kubernetes import NotRunningError
from connect.products import products
from tickets.attach import HERE
from tickets.shared import workflow_id

from .scenarios.tickets import ready

router = APIRouter(prefix="/api/products")

SHOWN = 60
"""How many operations one answer lists."""

NOT_THERE = "The ticket system is not running. Start it with: bin/k3s up"


@router.get("")
async def all_products() -> list[dict[str, Any]]:
    """List the products. Nothing is called."""
    return [
        {"id": one.id, "name": one.name, "about": one.about, "address": one.address, "connected": one.is_connected}
        for one in products().values()
    ]


@router.get("/gitea/tickets")
async def latest(request: Request) -> list[dict[str, Any]]:
    """List the latest tickets, each with how its workflow stands.

    Args:
        request: The web request.

    Returns:
        The tickets, newest first.
    """
    try:
        listed = await products()["gitea"].call("issueListIssues", state="all", type="issues", limit=8, **HERE)
    except (httpx.HTTPError, KeyError):
        raise HTTPException(503, NOT_THERE) from None
    client: Client = request.app.state.scenarios.stage.client
    running = {}
    async for found in client.list_workflows("WorkflowType = 'TicketWorkflow'", limit=50):
        running[found.id] = found.status.name.lower() if found.status else ""
    return [
        {
            "number": one["number"],
            "title": one["title"],
            "state": one["state"],
            "labels": [label["name"] for label in one["labels"]],
            "url": one["html_url"],
            "workflow": workflow_id(one["number"]) if workflow_id(one["number"]) in running else None,
            "status": running.get(workflow_id(one["number"]), "none"),
        }
        for one in listed
    ]


@router.post("/gitea/ready")
async def make_ready(request: Request) -> dict[str, list[str]]:
    """Attach the ticket system, and make sure that a worker runs.

    Args:
        request: The web request.

    Returns:
        What had to be done.
    """
    stage = request.app.state.scenarios.stage
    try:
        return {"done": await ready(stage.client, stage.pool)}
    except (NotRunningError, httpx.HTTPError):
        raise HTTPException(503, NOT_THERE) from None


@router.get("/{product_id}")
async def one_product(product_id: str, find: str = "") -> dict[str, Any]:
    """Read what a product can do, from its own description.

    Args:
        product_id: The product.
        find: Words that an operation has to contain.

    Returns:
        How many operations there are, how many fit, and the first of those.
    """
    product = products().get(product_id)
    if product is None:
        raise HTTPException(404, f"there is no product {product_id}")
    try:
        found = list((await product.operations()).values())
    except (httpx.HTTPError, ValueError) as error:
        raise HTTPException(503, f"{product.name}'s description cannot be read: {error}") from None
    words = find.lower().split()
    fits = [one for one in found if all(word in f"{one.name} {one.path} {one.about}".lower() for word in words)]
    shown = [
        {"name": one.name, "method": one.method, "path": one.path, "about": one.about, "repeatable": one.repeatable}
        for one in fits[:SHOWN]
    ]
    return {"total": len(found), "fits": len(fits), "operations": shown, "source": product.description}
