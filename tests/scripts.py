"""Scripts for the tests of ``python/script/attach.py``. They know nothing about Temporal, and note what they did.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import os
from pathlib import Path


def total(numbers: list[int]) -> dict[str, int]:
    """Add numbers up, one by one.

    Args:
        numbers: The numbers.

    Returns:
        The total.
    """
    result = 0
    for number in numbers:
        result = add(result, number)
    try:
        tell(result)
    except OSError:
        tell(0)  # the script's own handler must not see a step that is tried again
    return {"total": result}


def add(result: int, number: int) -> int:
    """Add a number.

    Args:
        result: The sum so far.
        number: The number to add.

    Returns:
        The new sum.
    """
    _note(f"add {number}")
    return _sum(result, number)


def tell(result: int) -> None:
    """Tell somebody. The first attempt fails.

    Args:
        result: What to tell.

    Raises:
        OSError: It is the first attempt.
    """
    if _note(f"tell {result}") == 1:
        raise OSError("nobody answers")


def strict(number: int) -> int:
    """Give up on a number below zero.

    Args:
        number: The number.

    Returns:
        The number and one more.

    Raises:
        SystemExit: The number is below zero.
    """
    if number < 0:
        raise SystemExit("below zero")
    return add(number, 1)


def _sum(first: int, second: int) -> int:
    """Add two numbers. It is private, so it is not a step."""
    return first + second


def _note(what: str) -> int:
    """Write it down. Returns how often that was done."""
    path = Path(os.environ["SCRIPT_LOG"])
    lines = [*(path.read_text().splitlines() if path.exists() else []), what]
    path.write_text("\n".join(lines))
    return lines.count(what)
