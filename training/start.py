"""Start a training run: ``python -m training.start --spoiled 100``. A training worker must be running.

Each run gets a Delta Lake table of its own, filled here before the run starts, as a team that looks after data would
have filled it. The run only reads it.

With the small trainer, which needs ``python -m training.worker`` only:

    python -m training.start                  a run on good data
    python -m training.start --spoiled 100    12 rows from row 100 on are far off: the run finds them by itself
    python -m training.start --off 40         24 rows from row 40 on are a little off
    python -m training.start --spoiled 100 --in-order    the rows are read in the table's order, not shuffled

With a language model, which also needs ``python -m training.worker --gpu``:

    python -m training.start --real                  a LoRA on 1,024 instructions of databricks-dolly-15k
    python -m training.start --real --junk 300       12 answers from row 300 on are junk
    python -m training.start --real --swapped 700    24 answers from row 700 on belong to the row after

With ``--typescript`` or ``--java`` the run is one of the same workflow written in that language
(``training/typescript``, ``training/java``), which needs that language's worker as well. Its steps are the same
Python steps.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import asyncio
import time
from typing import Any

from temporalio.client import Client, WorkflowHandle

from tour.shared import connect, workflow_url

from . import data, dolly, lora
from .shared import GPU_TASK_QUEUE, TASK_QUEUE, Fault, Section, TrainingRequest, TrainingResult
from .workflows import TrainingWorkflow

SPOILED_ROWS, SPOILED_BY = 12, 40.0
"""A section of the small trainer's data that is far off: how many rows, and how far their answers are shifted."""

OFF_ROWS, OFF_BY = 24, 1.0
"""A section of the small trainer's data that is a little off."""

ROWS = 240
"""How many rows the table of a run with the small trainer gets."""

REAL_ROWS, REAL_STEPS_PER_CHECKPOINT, REAL_STEP_SECONDS = 1024, 16, 2.0
"""A run with a language model: its rows, the steps between two checkpoints, and how long one step may take."""

JUNK_ROWS, SWAPPED_ROWS = 12, 24
"""How many rows of a language model's data get junk for an answer, or the answer of the row after."""

OTHER_TASK_QUEUES = {"typescript": "training-ts", "java": "training-java"}
"""The task queue of the worker that runs the workflow written in another language, by the language.

The workers are ``training/typescript/src/worker.ts`` and ``training/java/src/main/java/training/TrainingWorker.java``.
"""


def name_of_run() -> str:
    """Make a name for a run that is not used yet."""
    return f"training-{time.strftime('%H%M%S')}"


def make_run(
    spoiled: int | None = None, off: int | None = None, step_seconds: float = 0.3, in_order: bool = False
) -> TrainingRequest:
    """Make a run for the small trainer, and the table of data it reads.

    Args:
        spoiled: The first row of a section that is far off, or None for no such section.
        off: The first row of a section that is a little off, or None.
        step_seconds: How long each step pretends to take.
        in_order: Whether the rows are read in the table's order.

    Returns:
        The request, ready for ``start_run``.
    """
    faults = [Fault(spoiled, SPOILED_ROWS, SPOILED_BY)] if spoiled is not None else []
    faults += [Fault(off, OFF_ROWS, OFF_BY)] if off is not None else []
    name = name_of_run()
    data.write(data.address(name), lora.table_rows(7, ROWS, faults))
    return TrainingRequest(name, data.address(name), step_seconds=step_seconds, in_order=in_order)


def make_real_run(junk: int | None = None, swapped: int | None = None, in_order: bool = False) -> TrainingRequest:
    """Make a run for the trainer of a language model, and the table of data it reads.

    Args:
        junk: The first row of a section whose answers are junk, or None for no such section.
        swapped: The first row of a section whose answers belong to the row after, or None.
        in_order: Whether the rows are read in the table's order.

    Returns:
        The request, ready for ``start_run``. Its steps go to the workers with a graphics card.
    """
    rows = dolly.rows(REAL_ROWS)
    if junk is not None:
        rows = dolly.with_junk(rows, Section(junk, JUNK_ROWS))
    if swapped is not None:
        rows = dolly.with_swapped(rows, Section(swapped, SWAPPED_ROWS))
    name = name_of_run()
    data.write(data.address(name), rows)
    return TrainingRequest(
        name,
        data.address(name),
        steps_per_checkpoint=REAL_STEPS_PER_CHECKPOINT,
        step_seconds=REAL_STEP_SECONDS,
        steps_queue=GPU_TASK_QUEUE,
        in_order=in_order,
    )


async def start_run(client: Client, request: TrainingRequest) -> WorkflowHandle[TrainingWorkflow, TrainingResult]:
    """Start a training run.

    Args:
        client: The connection to Temporal.
        request: The run.

    Returns:
        The workflow's handle.
    """
    return await client.start_workflow(TrainingWorkflow.run, request, id=request.run_id, task_queue=TASK_QUEUE)


async def start_run_in(client: Client, request: TrainingRequest, language: str) -> WorkflowHandle[Any, TrainingResult]:
    """Start a run of the same workflow written in another language, by its name and on that language's queue.

    Args:
        client: The connection to Temporal.
        request: The run.
        language: The language, as ``OTHER_TASK_QUEUES`` names it.

    Returns:
        The workflow's handle.
    """
    queue = OTHER_TASK_QUEUES[language]
    return await client.start_workflow(
        "TrainingWorkflow", request, id=request.run_id, task_queue=queue, result_type=TrainingResult
    )


async def main() -> None:
    """Start one run from the command line and wait for it."""
    parser = argparse.ArgumentParser(description="Train a LoRA adapter, with a checkpoint every few steps.")
    parser.add_argument("--spoiled", type=int, help=f"the first of {SPOILED_ROWS} rows whose answers are far off")
    parser.add_argument("--off", type=int, help=f"the first of {OFF_ROWS} rows whose answers are a little off")
    parser.add_argument("--step-seconds", type=float, default=0.3, help="how long each step pretends to take")
    parser.add_argument("--real", action="store_true", help="train a language model; needs a worker with --gpu")
    parser.add_argument("--junk", type=int, help=f"with --real: the first of {JUNK_ROWS} rows whose answers are junk")
    parser.add_argument(
        "--swapped", type=int, help=f"with --real: the first of {SWAPPED_ROWS} rows with shifted answers"
    )
    parser.add_argument("--in-order", action="store_true", help="read the rows in the table's order, not shuffled")
    other = parser.add_mutually_exclusive_group()
    for language, called in (("typescript", "TypeScript"), ("java", "Java")):
        text = f"run the workflow written in {called}; needs its worker as well"
        other.add_argument(f"--{language}", dest="language", action="store_const", const=language, help=text)
    args = parser.parse_args()
    if args.real and (args.spoiled is not None or args.off is not None):
        parser.error("--spoiled and --off are for the small trainer; with --real use --junk or --swapped")
    if not args.real and (args.junk is not None or args.swapped is not None):
        parser.error("--junk and --swapped need --real")
    client = await connect()
    if args.real:
        request = make_real_run(args.junk, args.swapped, args.in_order)
        section = (args.junk, JUNK_ROWS) if args.junk is not None else (args.swapped, SWAPPED_ROWS)
    else:
        request = make_run(args.spoiled, args.off, args.step_seconds, args.in_order)
        section = (args.spoiled, SPOILED_ROWS) if args.spoiled is not None else (args.off, OFF_ROWS)
    handle: WorkflowHandle[Any, TrainingResult]
    handle = await (start_run_in(client, request, args.language) if args.language else start_run(client, request))
    print(f"started {request.run_id}: {workflow_url(client.namespace, request.run_id)}", flush=True)
    if section[0] is not None:
        print("to correct the section in the table while the run trains:")
        print(f"  python -m training.data correct {request.run_id} {section[0]} {section[1]}", flush=True)
    result = await handle.result()
    print(
        f"adapter {result.checkpoint} after {result.steps} steps on version {result.version} of the data; "
        f"loss on the rows held back: {result.loss:.4f}"
    )
    for change in result.rollbacks:
        print(f"  {change.why}, {len(change.rows)} rows: from step {change.at_step} back to step {change.back_to}")


if __name__ == "__main__":
    asyncio.run(main())
