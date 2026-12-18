"""The workers of the busy queues: ``python -m busy.worker --part jobs``.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

from blocks.runner import run_worker, worker_parser
from tour.shared import connect

from .shared import QUEUES
from .workflow import JobWorkflow, QuoteWorkflow, ask_partner, do_job

PARTS: dict[str, tuple[list[type], list[Callable[..., Any]]]] = {
    "jobs": ([JobWorkflow], [do_job]),
    "quotes": ([QuoteWorkflow], [ask_partner]),
}


def main() -> None:
    """Run a worker until stopped."""
    parser = worker_parser("Run a worker for a busy queue.", default_name="q1")
    parser.add_argument("--part", choices=PARTS, default="jobs", help="the kind of work to do")
    args = parser.parse_args()
    workflows, activities = PARTS[args.part]
    asyncio.run(
        run_worker(connect, task_queue=QUEUES[args.part], workflows=workflows, activities=activities, args=args)
    )


if __name__ == "__main__":
    main()
