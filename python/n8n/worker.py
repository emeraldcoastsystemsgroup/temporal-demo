"""The worker of the trial requests that n8n starts: ``python -m n8n.worker``. It runs in a pod of its own.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio

from blocks.runner import run_worker, worker_parser
from tour.shared import connect

from .activities import ALL
from .shared import TASK_QUEUE
from .workflow import TrialRequestWorkflow


def main() -> None:
    """Run the worker until stopped."""
    args = worker_parser("Run the worker of the trial requests that n8n starts.", default_name="n8n").parse_args()
    asyncio.run(run_worker(connect, task_queue=TASK_QUEUE, workflows=[TrialRequestWorkflow], activities=ALL, args=args))


if __name__ == "__main__":
    main()
