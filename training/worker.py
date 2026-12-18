"""The training workers: ``python -m training.worker``, and ``python -m training.worker --gpu``.

Without ``--gpu`` the worker runs the workflow, compares versions of the data, and trains with the small trainer. It
needs nothing but this project.

With ``--gpu`` the worker loads a language model onto the graphics card and takes only the steps that need it, from a
task queue of its own. It trains one step at a time. It has to be started with a Python that has ``torch``,
``transformers`` and ``peft``; ``docs/TRAINING.md`` says how. A run on it also needs a worker without ``--gpu``,
which runs the workflow.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

from blocks.runner import run_worker, worker_parser
from tour.shared import connect

from . import activities, trainer
from .shared import GPU_TASK_QUEUE, TASK_QUEUE
from .workflows import TrainingWorkflow


def main() -> None:
    """Run a training worker until stopped."""
    parser = worker_parser("Run a training worker.", default_name="tr1")
    parser.add_argument("--gpu", action="store_true", help="train a language model on the graphics card")
    args = parser.parse_args()
    if not args.gpu:
        workflows = [TrainingWorkflow]
        asyncio.run(
            run_worker(connect, task_queue=TASK_QUEUE, workflows=workflows, activities=activities.ALL, args=args)
        )
        return

    from . import gpu  # only a worker with a graphics card has what this needs

    # One adapter is on the model at a time, so one step is trained at a time.
    args.slots, args.name = 1, "g1" if args.name == "tr1" else args.name
    print(f"loading {gpu.MODEL} onto the graphics card", flush=True)
    trainer.use(gpu.Lora())
    steps: list[Callable[..., Any]] = [activities.plan_training, activities.train_steps, activities.measure]
    asyncio.run(run_worker(connect, task_queue=GPU_TASK_QUEUE, workflows=[], activities=steps, args=args))


if __name__ == "__main__":
    main()
