"""The worker that runs one program of the Live code page.

    python -m live.worker --program incident --name inc1

It loads that program's file only, so a broken edit in one file does not stop the others.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import importlib

from blocks.runner import run_worker, worker_parser
from blocks.where import CodeLine
from tour import activities
from tour.shared import connect

from . import steps
from .shared import PROGRAMS


def main() -> None:
    """Run a worker until stopped."""
    parser = worker_parser("Run a worker for the Live code page.", default_name="live1")
    parser.add_argument("--program", choices=PROGRAMS, default="order", help="the workflow to run")
    args = parser.parse_args()
    program = PROGRAMS[args.program]
    workflow = getattr(importlib.import_module(f"live.{program.name}"), program.workflow)
    asyncio.run(
        run_worker(
            connect,
            task_queue=program.queue,
            workflows=[workflow],
            activities=[*activities.ALL, *steps.ALL],
            args=args,
            interceptors=[CodeLine()],
        )
    )


if __name__ == "__main__":
    main()
