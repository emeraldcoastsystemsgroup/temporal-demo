"""The purchase worker: ``python -m purchase.worker``. Ctrl-C kills it at once; SIGTERM drains it.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio

from blocks.runner import run_worker, worker_args
from tour.shared import connect

from . import activities
from .shared import TASK_QUEUE
from .workflows import PurchaseWorkflow


def main() -> None:
    """Run a purchase worker until stopped."""
    args = worker_args("Run a purchase worker.", default_name="b1")
    asyncio.run(
        run_worker(connect, task_queue=TASK_QUEUE, workflows=[PurchaseWorkflow], activities=activities.ALL, args=args)
    )


if __name__ == "__main__":
    main()
