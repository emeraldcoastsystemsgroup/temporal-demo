"""The steps of a payroll payment. They see plain values: decryption happened before they were called.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from temporalio import activity

from blocks.work import work

from .shared import PayRun

WITHHOLDING = 0.22
"""The pretend tax rate."""


def _say(text: str) -> None:
    """Print one line on the worker's console, with the step it belongs to.

    Args:
        text: What to print.
    """
    print(f"{activity.info().workflow_id}  {activity.info().activity_type:<16} {text}", flush=True)


@activity.defn
def calculate_pay(run: PayRun) -> dict[str, float]:
    """Work out tax and net pay.

    Args:
        run: The employee and the gross pay.

    Returns:
        The gross pay, the tax and the net pay.
    """
    work(run.step_seconds)
    tax = round(run.gross * WITHHOLDING, 2)
    _say("calculated")
    return {"gross": run.gross, "tax": tax, "net": round(run.gross - tax, 2)}


@activity.defn
def pay_employee(run: PayRun, net: float) -> str:
    """Send the money.

    Args:
        run: The employee and the bank account.
        net: The amount to send.

    Returns:
        The amount and the account, in words.
    """
    work(run.step_seconds)
    _say("paid")
    return f"${net:,.2f} to account ending {run.bank_account[-4:]}"


ALL: list[Callable[..., Any]] = [calculate_pay, pay_employee]
"""Every activity a payroll worker must register."""
