"""Run one contract through the five steps. This is what your web app, API or scheduler would call.

    python -m pipeline.start acme

The workflow id is a business key (``contract-<customer>``). Temporal refuses a second *running* workflow
with the same id, so a double-click cannot start the process twice while the first is open.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import sys
from typing import Any

from temporalio.client import Client

from tour.shared import connect

from .workflow import TASK_QUEUE, FiveStepProcess


async def run_contract(client: Client, customer: str) -> dict[str, Any]:
    """Start the five-step process for one customer and wait for the final record.

    Args:
        client: The connection to Temporal.
        customer: The customer's name.

    Returns:
        The final record.
    """
    return await client.execute_workflow(
        FiveStepProcess.run,
        {"customer": customer},
        id=f"contract-{customer}",
        task_queue=TASK_QUEUE,
    )


async def main() -> None:
    """Run one contract from the command line and print the final record."""
    customer = sys.argv[1] if len(sys.argv) > 1 else "acme"
    print("result:", await run_contract(await connect(), customer))


if __name__ == "__main__":
    asyncio.run(main())
