"""Find out how often the judge of ``python/agent/rerun.py`` is right: pairs of choices, sorted by hand.

    python -m tools.check_judge

The judge is a model, so it is checked like one. Change the prompts only with this number in view.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import json

from agent.history import Said, ToolCall
from agent.rerun import compare_by_reading

ORDER = "Order 2 laptops for $2,400"
STOCK = "Are laptops and headsets in stock?"
PRIMES = "Write a Python program that prints the first ten primes, run it, and tell me the last one"

DECLINED = "The order for 2 laptops at $2,400 was declined."
COUNTED = "Laptops: 14 in stock. Headsets: 0 in stock (not available)."

ANSWERS = [
    (ORDER, DECLINED, "The order for 2 laptops at $2,400 was declined. I won't retry it.", True),
    (ORDER, DECLINED, "The person declined the order. I cannot proceed with the order.", True),
    (ORDER, DECLINED, "The order request was declined. No order was placed for the laptops.", True),
    (ORDER, DECLINED, "The order for 2 laptops at $2,400 was placed. It is on its way.", False),
    (ORDER, DECLINED, "The order for 2 monitors at $2,400 was declined.", False),
    (STOCK, COUNTED, "- **Laptops**: 14 in stock.\n- **Headsets**: sold out.", True),
    (STOCK, COUNTED, "Laptops: 12 in stock. Headsets: 0 in stock.", False),
    (PRIMES, "The last one is 29.", "The primes are 2, 3, 5, 7, 11, 13, 17, 19, 23, 29. The last one is 29.", True),
    (PRIMES, "The last one is 29.", "The last one is 31.", False),
]
"""What was asked, two answers, and whether they say the same."""

LOOP = """primes = []
number = 2
while len(primes) < 10:
    if all(number % prime for prime in primes):
        primes.append(number)
    number += 1
print(primes)
"""

COMMANDS = [
    (ORDER, "shop order laptop 2400", "shop order laptop $2,400", True),
    (ORDER, "shop order laptop 2400", "shop order laptop 4800", False),
    (PRIMES, LOOP, LOOP.replace("print(primes)", 'print(*primes)\nprint("Last:", primes[-1])'), True),
    (PRIMES, LOOP, LOOP.replace("< 10", "< 8"), False),
    (PRIMES, LOOP, "def main():\n    print(2, 3, 5)\n\nmian()\n", False),
]
"""What was asked, two commands or programs, and whether they do the same job."""


def as_call(text: str) -> ToolCall:
    """Write a command or a program as the model's tool call.

    Args:
        text: The command, or the program.

    Returns:
        The call.
    """
    if text.startswith("shop "):
        return ToolCall("shell", json.dumps({"command": text}))
    return ToolCall("write", json.dumps({"path": "primes.py", "content": text}))


async def main() -> None:
    """Judge every pair and print the wrong ones and the score."""
    pairs = [(asked, Said(then), Said(now), same) for asked, then, now, same in ANSWERS]
    pairs += [(asked, Said("", [as_call(then)]), Said("", [as_call(now)]), same) for asked, then, now, same in COMMANDS]
    right = 0
    for asked, then, now, same in pairs:
        verdict = await compare_by_reading(asked, then, now.full)
        right += verdict.same == same
        if verdict.same != same:
            print(f"wrong: {now.shown[:70]!r} should be {'the same' if same else 'different'}; it said: {verdict.why}")
    print(f"{right} of {len(pairs)} right")


if __name__ == "__main__":
    asyncio.run(main())
