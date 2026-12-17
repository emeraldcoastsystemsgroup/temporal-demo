"""The report worker: ``python -m reports.worker``.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio

from blocks.runner import run_worker, worker_args
from tour.shared import connect

from . import activities
from .shared import TASK_QUEUE
from .workflows import ReportWorkflow


def main() -> None:
    """Run a report worker until stopped."""
    args = worker_args("Run a report worker.", default_name="r1")
    asyncio.run(
        run_worker(connect, task_queue=TASK_QUEUE, workflows=[ReportWorkflow], activities=activities.ALL, args=args)
    )


if __name__ == "__main__":
    main()
