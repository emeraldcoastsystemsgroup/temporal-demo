"""The order worker: the process that runs the order workflow and its activities.

It is your program, on your computer. It connects out to the Temporal Service, asks the ``orders`` task queue
for work, runs it, and reports the result. The service never runs your code and never connects in to you.

    python -m tour.worker                  one worker, 5 activities at a time
    python -m tour.worker --slots 20       a bigger one
    python -m tour.worker --name w2        a second worker (run it in another terminal)

Ctrl-C kills it at once, like a crash; SIGTERM drains it gracefully (see ``blocks.runner``).

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio

from blocks.runner import run_worker, worker_args

from . import activities
from .shared import TASK_QUEUE, connect
from .workflows import OrderWorkflow


def main() -> None:
    """Run an order worker until stopped."""
    args = worker_args("Run an order worker.")
    asyncio.run(
        run_worker(connect, task_queue=TASK_QUEUE, workflows=[OrderWorkflow], activities=activities.ALL, args=args)
    )


if __name__ == "__main__":
    main()
