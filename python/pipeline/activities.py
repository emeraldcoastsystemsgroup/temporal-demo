"""Wrapper 1 of 2: each existing API call becomes an activity.

An activity is one step Temporal can retry on its own. The wrapper is the decorator plus one line that calls
your existing function. Inputs and outputs must be serialisable (dicts, lists, strings, numbers, dataclasses),
because Temporal records them in the workflow's history: that recorded output is what the next step receives
after a crash, without this step running again.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from temporalio import activity

from . import processes

Data = dict[str, Any]
"""The record that flows from step to step, gaining fields as it goes."""


@activity.defn
def step1(data: Data) -> Data:
    """Look up the customer.

    Args:
        data: The contract's record so far.

    Returns:
        The record, with the customer's id added.
    """
    return processes.step1(data)


@activity.defn
def step2(data: Data) -> Data:
    """Run a credit check.

    Args:
        data: The contract's record so far.

    Returns:
        The record, with the credit score added.
    """
    return processes.step2(data)


@activity.defn
def step3(data: Data) -> Data:
    """Price a quote.

    Args:
        data: The contract's record so far.

    Returns:
        The record, with the price added.
    """
    return processes.step3(data)


@activity.defn
def step4(data: Data) -> Data:
    """Create the contract.

    Args:
        data: The contract's record so far.

    Returns:
        The record, with the contract's id added.
    """
    return processes.step4(data)


@activity.defn
def step5(data: Data) -> Data:
    """Send the contract to the customer.

    Args:
        data: The contract's record so far.

    Returns:
        The record, marked as sent.
    """
    return processes.step5(data)


ALL: list[Callable[..., Any]] = [step1, step2, step3, step4, step5]
"""Every activity a worker on the five-steps task queue must register."""
