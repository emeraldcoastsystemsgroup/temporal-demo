"""Your existing code: five of your hundred APIs. Nothing here knows about Temporal.

In real life each function calls a service (an HTTP API, a database, an ERP, a vendor). Here each one waits a
second and adds a field, so you can watch the record grow from step to step.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import time
from typing import Any

CALL_SECONDS = 1.0
"""How long each pretend call takes."""


def step1(data: dict[str, Any]) -> dict[str, Any]:
    """Look up the customer.

    Args:
        data: The contract's record so far.

    Returns:
        The record, with ``customer_id`` added.
    """
    time.sleep(CALL_SECONDS)
    return {**data, "customer_id": "C-" + data["customer"].upper()}


def step2(data: dict[str, Any]) -> dict[str, Any]:
    """Run a credit check.

    Args:
        data: The contract's record so far.

    Returns:
        The record, with ``credit_score`` added.
    """
    time.sleep(CALL_SECONDS)
    return {**data, "credit_score": 720}


def step3(data: dict[str, Any]) -> dict[str, Any]:
    """Price a quote from the credit score.

    Args:
        data: The contract's record so far.

    Returns:
        The record, with ``price`` added.
    """
    time.sleep(CALL_SECONDS)
    return {**data, "price": 1200.0 if data["credit_score"] >= 700 else 1500.0}


def step4(data: dict[str, Any]) -> dict[str, Any]:
    """Create the contract.

    Args:
        data: The contract's record so far.

    Returns:
        The record, with ``contract_id`` added.
    """
    time.sleep(CALL_SECONDS)
    return {**data, "contract_id": "K-" + data["customer_id"][2:] + "-001"}


def step5(data: dict[str, Any]) -> dict[str, Any]:
    """Send the contract to the customer.

    Args:
        data: The contract's record so far.

    Returns:
        The record, with ``sent`` added.
    """
    time.sleep(CALL_SECONDS)
    return {**data, "sent": True}
