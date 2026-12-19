"""The order system the agent works with: the ``shop`` tool's five commands, as calls on the other workflows.

The model calls the tool with ``order laptop 2400``; an activity hands the words to ``Shop.run`` here. The three that
only look something up run on the agent's own task queue, the two that change something only on the privileged one
(``activities.py``).

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from temporalio.client import Client, WorkflowUpdateFailedError
from temporalio.service import RPCError, RPCStatusCode

import tour.shared as orders
from tour.start import start_order

PROCESSES = "WorkflowId STARTS_WITH 'order-' OR WorkflowId STARTS_WITH 'purchase-'"
"""What ``shop recent`` lists, as a search the Temporal Service answers."""

STOCK = {"laptop": 14, "dock": 3, "monitor": 22, "headset": 0, "keyboard": 41, "mouse": 35}
"""The pretend warehouse."""

STOCK_SECONDS = 4.0
"""How long the warehouse takes to answer: long enough to crash something in the middle of it."""

USAGE = "stock <item> | recent | status <id> | order <item> <total> | decide <id> approve|reject"


class ShopError(Exception):
    """Something the caller can correct; the text goes back to the agent."""


class Shop:
    """The order system, reached through a Temporal client."""

    def __init__(self, client: Client) -> None:
        """Keep the connection.

        Args:
            client: The connection to Temporal.
        """
        self._client = client
        self._commands: dict[tuple[str, int], Callable[..., Awaitable[Any]]] = {
            ("stock", 1): self.stock,
            ("recent", 0): self.recent,
            ("status", 1): self.status,
            ("order", 2): self.order,
            ("decide", 2): self.decide,
        }

    async def run(self, words: list[str], allowed: Sequence[str] | None = None) -> str:
        """Run one command line, already split into words, and return what it prints.

        Args:
            words: The command and its arguments.
            allowed: The commands this caller may run. None for all of them.

        Returns:
            What the command prints.

        Raises:
            ShopError: The command is not one this caller may run, or it was given the wrong arguments.
        """
        name, *arguments = words or ["help"]
        command = self._commands.get((name, len(arguments)))
        if command is None or (allowed is not None and name not in allowed):
            raise ShopError(f"usage: shop {USAGE}")
        return json.dumps(await command(*arguments))

    async def stock(self, item: str) -> dict[str, Any]:
        """Look up how many of one item the warehouse has. It is slow to answer.

        Args:
            item: The item's name.

        Returns:
            The item and the number in stock.
        """
        await asyncio.sleep(STOCK_SECONDS)
        known = next((name for name in STOCK if name in item.lower()), None)
        if known is None:
            raise ShopError(f"{item} is not an item we sell")
        return {"item": known, "in_stock": STOCK[known]}

    async def recent(self) -> list[dict[str, str]]:
        """List the newest orders and purchase requests."""
        return [
            {
                "id": process.id,
                "status": process.status.name.lower() if process.status else "unknown",
                "started": process.start_time.astimezone().strftime("%b %d %H:%M"),
            }
            async for process in self._client.list_workflows(PROCESSES, limit=8)
        ]

    async def status(self, process_id: str) -> dict[str, Any]:
        """Look up where one process is.

        Args:
            process_id: The process's id.

        Returns:
            Its state, with the decision it waits for, or its result.
        """
        if not process_id.startswith(("order-", "purchase-")):
            raise ShopError(f"{process_id} is not an order or a purchase request")
        handle = self._client.get_workflow_handle(process_id)
        try:
            status = (await handle.describe()).status
        except RPCError as error:
            raise _not_found(error, f"there is no {process_id}") from error
        facts: dict[str, Any] = {"id": process_id, "status": status.name.lower() if status else "unknown"}
        if facts["status"] == "completed":
            facts["result"] = await handle.result()
        elif facts["status"] == "running":
            facts["now"] = await handle.query("status" if process_id.startswith("order-") else "stage")
            facts["waiting_for_a_decision"] = await handle.query("awaiting")
        return facts

    async def order(self, item: str, total: str) -> dict[str, Any]:
        """Start an order workflow.

        Args:
            item: The item's name.
            total: The price in dollars, as it was typed.

        Returns:
            The order's id and a note about what follows.
        """
        try:
            amount = float(total.replace("$", "").replace(",", ""))
        except ValueError:
            raise ShopError(f"{total} is not an amount in dollars") from None
        order_id = orders.next_order_id()
        await start_order(
            self._client,
            orders.Order(order_id, "agent@example.com", amount, step_seconds=1.5, approval_timeout_seconds=600),
        )
        note = "a manager must approve it next" if amount >= orders.APPROVAL_THRESHOLD else "on its way"
        return {"id": order_id, "item": item, "amount": amount, "note": note}

    async def decide(self, process_id: str, choice: str) -> dict[str, str]:
        """Answer another process's open decision.

        Args:
            process_id: The process that is waiting.
            choice: One of the options it offers.

        Returns:
            The process's confirmation.
        """
        try:
            answer = await self._client.get_workflow_handle(process_id).execute_update("decide", choice)
        except WorkflowUpdateFailedError as error:
            raise ShopError(f"{process_id} refused: {error.cause}") from error
        except RPCError as error:
            raise _not_found(error, f"{process_id} is not running") from error
        return {"id": process_id, "answer": str(answer)}


def _not_found(error: RPCError, message: str) -> Exception:
    """Turn "there is no such workflow" into an error the agent can act on.

    Args:
        error: What Temporal answered.
        message: What to say when there is no such workflow.

    Returns:
        The error to raise.
    """
    return ShopError(message) if error.status == RPCStatusCode.NOT_FOUND else error
