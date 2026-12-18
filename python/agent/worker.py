"""The agent worker: ``python -m agent.worker``. Ctrl-C kills it at once; SIGTERM drains it.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

from blocks.runner import run_worker, worker_args
from tour.shared import connect

from . import activities, rerun
from .compare import CompareWorkflow
from .shared import TASK_QUEUE
from .tune import CheckModelsWorkflow
from .workflows import ConversationWorkflow, PostWorkflow


def main() -> None:
    """Run an agent worker until stopped."""
    args = worker_args("Run an agent worker.", default_name="a1")
    workflows = [ConversationWorkflow, PostWorkflow, CompareWorkflow, CheckModelsWorkflow]
    steps: list[Callable[..., Any]] = [*activities.ALL, *rerun.ALL]
    asyncio.run(run_worker(connect, task_queue=TASK_QUEUE, workflows=workflows, activities=steps, args=args))


if __name__ == "__main__":
    main()
