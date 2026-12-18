"""The batch worker: ``python -m batch.worker``. It runs both the parent and the statements.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio

from blocks.runner import run_worker, worker_args
from tour.shared import connect

from . import activities
from .shared import TASK_QUEUE
from .workflows import BatchWorkflow, StatementWorkflow


def main() -> None:
    """Run a batch worker until stopped."""
    args = worker_args("Run a batch worker.", default_name="s1")
    workflows = [BatchWorkflow, StatementWorkflow]
    asyncio.run(run_worker(connect, task_queue=TASK_QUEUE, workflows=workflows, activities=activities.ALL, args=args))


if __name__ == "__main__":
    main()
