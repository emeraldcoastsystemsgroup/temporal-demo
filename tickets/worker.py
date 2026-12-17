"""The worker of the tickets: ``python -m tickets.worker``.

It runs where it can reach the ticket system, the shop's Kubernetes and the model. The receiver of the webhooks does not
have to: it only talks to Temporal.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio

from blocks.runner import run_worker, worker_parser
from connect.call import call_product
from live import steps
from tour.shared import connect

from .shared import QUEUE
from .sweep import find_unknown
from .workflow import SweepWorkflow, TicketWorkflow


def main() -> None:
    """Run a worker until stopped."""
    args = worker_parser("Run a worker for the tickets.", default_name="t1").parse_args()
    asyncio.run(
        run_worker(
            connect,
            task_queue=QUEUE,
            workflows=[TicketWorkflow, SweepWorkflow],
            activities=[call_product, find_unknown, *steps.ALL],
            args=args,
        )
    )


if __name__ == "__main__":
    main()
