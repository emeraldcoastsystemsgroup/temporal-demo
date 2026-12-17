"""The payroll worker: ``python -m payroll.worker``. It holds the key, so it sees plain values.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio

from blocks.runner import run_worker, worker_args

from . import activities
from .shared import TASK_QUEUE, connect_encrypted
from .workflows import PayrollWorkflow


def main() -> None:
    """Run a payroll worker until stopped."""
    args = worker_args("Run a payroll worker.", default_name="k1")
    asyncio.run(
        run_worker(
            connect_encrypted,
            task_queue=TASK_QUEUE,
            workflows=[PayrollWorkflow],
            activities=activities.ALL,
            args=args,
        )
    )


if __name__ == "__main__":
    main()
