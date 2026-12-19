"""The steps of a trial request: each is one call to one service, the call an n8n node used to make.

Each call carries the idempotency key the n8n workflow gave it, ``<reference> record`` and so on, so a step that is
tried again, or a request that is started twice, does its work once.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from temporalio import activity

from business.systems import call

from .shared import TrialRequest


@activity.defn
async def open_customer_record(trial: TrialRequest) -> str:
    """Open the customer's record.

    Args:
        trial: The request.

    Returns:
        The record's state.
    """
    body = {"reference": trial.reference, "name": trial.name}
    return str((await call("customers", "POST", "/customers", body, key=f"{trial.reference} record"))["state"])


@activity.defn
async def reserve_device(trial: TrialRequest) -> int:
    """Reserve the device in the warehouse.

    Args:
        trial: The request.

    Returns:
        How many devices are reserved for it.
    """
    body = {"reference": trial.reference, "lines": [{"item": trial.item, "quantity": 1}]}
    return int((await call("inventory", "POST", "/reservations", body, key=f"{trial.reference} reserve"))["reserved"])


@activity.defn
async def tell_account_manager(trial: TrialRequest) -> None:
    """Tell the account manager about a valuable trial.

    Args:
        trial: The request.
    """
    body = {"reference": trial.reference, "text": f"Account manager: trial for {trial.name}"}
    await call("notices", "POST", "/notices", body, key=f"{trial.reference} manager")


@activity.defn
async def tell_the_customer(trial: TrialRequest) -> None:
    """Tell the customer that the device is on its way.

    Args:
        trial: The request.
    """
    body = {"reference": trial.reference, "text": "Your trial device is on its way"}
    await call("notices", "POST", "/notices", body, key=f"{trial.reference} customer")


ALL: list[Callable[..., Any]] = [open_customer_record, reserve_device, tell_account_manager, tell_the_customer]
"""Every activity a worker on the n8n task queue must register."""
