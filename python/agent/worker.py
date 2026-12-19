"""The agent's workers. Ctrl-C kills one at once; SIGTERM drains it.

    python -m agent.worker                 the workflows, the model calls, the ordinary tools and the comparisons
    python -m agent.worker --privileged    shop order and shop decide, on agent-privileged, and nothing else

The two are separate processes so that only one of them needs the right to change something in the order system.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

from blocks.runner import run_worker, worker_parser
from tour.shared import connect

from . import activities, rerun
from .compare import CompareWorkflow
from .shared import PRIVILEGED_QUEUE, TASK_QUEUE
from .tune import CheckModelsWorkflow
from .workflows import ConversationWorkflow, PostWorkflow


def main() -> None:
    """Run an agent worker until stopped."""
    parser = worker_parser("Run an agent worker.", default_name="a1")
    parser.add_argument("--privileged", action="store_true", help=f"serve {PRIVILEGED_QUEUE}: shop order and decide")
    args = parser.parse_args()
    if args.privileged:
        steps: list[Callable[..., Any]] = list(activities.PRIVILEGED)
        work = run_worker(connect, task_queue=PRIVILEGED_QUEUE, workflows=[], activities=steps, args=args)
    else:
        workflows = [ConversationWorkflow, PostWorkflow, CompareWorkflow, CheckModelsWorkflow]
        steps = [*activities.ALL, *rerun.ALL]
        work = run_worker(connect, task_queue=TASK_QUEUE, workflows=workflows, activities=steps, args=args)
    asyncio.run(work)


if __name__ == "__main__":
    main()
