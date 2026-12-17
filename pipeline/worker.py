"""The program that runs the five-step process. Run it on any machine that can reach the APIs.

    python -m pipeline.worker

It connects out to Temporal and asks for work on the ``five-steps`` task queue. Run it on three machines and
Temporal spreads the work across all three; nothing else changes.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio

from blocks.runner import run_worker, worker_args
from tour.shared import connect

from . import activities
from .workflow import TASK_QUEUE, FiveStepProcess


def main() -> None:
    """Run a five-step worker until stopped."""
    args = worker_args("Run a five-step worker.", default_name="p1")
    asyncio.run(
        run_worker(connect, task_queue=TASK_QUEUE, workflows=[FiveStepProcess], activities=activities.ALL, args=args)
    )


if __name__ == "__main__":
    main()
