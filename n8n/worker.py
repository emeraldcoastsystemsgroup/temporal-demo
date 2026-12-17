"""The worker beside n8n: ``python -m n8n.worker``. It runs in n8n's pod and speaks to it inside that pod only.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio

from blocks.runner import run_worker, worker_parser
from tour.shared import connect

from .activities import ALL
from .shared import TASK_QUEUE
from .workflow import N8nWorkflow


def main() -> None:
    """Run the worker until stopped."""
    args = worker_parser("Run the worker beside n8n.", default_name="n8n").parse_args()
    asyncio.run(run_worker(connect, task_queue=TASK_QUEUE, workflows=[N8nWorkflow], activities=ALL, args=args))


if __name__ == "__main__":
    main()
