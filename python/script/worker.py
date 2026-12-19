"""The release script's worker: ``python -m script.worker``.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio

from blocks.runner import run_worker, worker_parser
from tour.shared import connect

from .activities import ALL
from .shared import TASK_QUEUE
from .workflow import ReleaseScriptWorkflow


def main() -> None:
    """Run the worker until stopped."""
    args = worker_parser("Run the release script's worker.", default_name="script").parse_args()
    asyncio.run(
        run_worker(connect, task_queue=TASK_QUEUE, workflows=[ReleaseScriptWorkflow], activities=ALL, args=args)
    )


if __name__ == "__main__":
    main()
