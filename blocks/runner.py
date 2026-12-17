"""``run_worker()``: the one way every worker in this project starts, polls and stops.

Two ways to stop a worker, on purpose:

* **Ctrl-C (SIGINT) pulls the plug**: the process exits at once and tells the service nothing, so you can watch
  what a crash does. The step it was running is retried elsewhere once its heartbeats stop.
* **SIGTERM shuts down gracefully**, the way Kubernetes, ECS or systemd stop a service: the worker stops taking
  new work and gives running steps up to ``grace`` seconds to finish.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import signal
import socket
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from typing import Any

from temporalio.client import Client
from temporalio.worker import Interceptor, Worker, WorkerDeploymentConfig

STICKY_TIMEOUT = timedelta(seconds=3)
"""How long a workflow's next decision waits for the worker that has it cached before any worker may take it.

A worker keeps the workflows it ran in memory and asks for their next decisions on its own "sticky" queue, which
saves replaying the history each time. If it dies, that work waits this long, then any worker takes it and
replays the history. The SDK's default is 10 s.
"""


def worker_parser(description: str, default_name: str = "w1") -> argparse.ArgumentParser:
    """Make a parser for the options every worker takes: --name, --slots and --grace.

    Args:
        description: What the worker does, for ``--help``.
        default_name: The worker's name when ``--name`` is not given.

    Returns:
        A parser to which a worker can add options of its own.
    """
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--name", default=default_name, help="a label for this worker, shown in the UIs")
    parser.add_argument("--slots", type=int, default=5, help="how many activities it runs at once")
    parser.add_argument("--grace", type=float, default=30, help="seconds running steps get after SIGTERM")
    return parser


def worker_args(description: str, default_name: str = "w1") -> argparse.Namespace:
    """Parse the standard options, for a worker with none of its own.

    Args:
        description: What the worker does, for ``--help``.
        default_name: The worker's name when ``--name`` is not given.

    Returns:
        The parsed options.
    """
    return worker_parser(description, default_name).parse_args()


def build_worker(
    client: Client,
    pool: ThreadPoolExecutor,
    *,
    task_queue: str,
    workflows: Sequence[type],
    activities: Sequence[Callable[..., Any]],
    name: str,
    slots: int,
    grace: float,
    deployment: WorkerDeploymentConfig | None = None,
    interceptors: Sequence[Interceptor] = (),
) -> Worker:
    """Create a worker.

    Plain (non-async) activities run on the pool's threads, at most ``slots`` at once.

    ``identity`` is the label the Web UI and ``bin/temporal task-queue describe`` show for this poller.
    ``deployment`` says which version of the code this worker runs; see the ``releases`` package.

    Args:
        client: The connection to Temporal.
        pool: The threads for plain activities.
        task_queue: The queue to take work from.
        workflows: The workflow classes this worker can run.
        activities: The activity functions this worker can run.
        name: The worker's label. With the host's name it is the identity that the Web UI and ``bin/temporal task-queue
            describe`` show.
        slots: How many activities may run at once.
        grace: The seconds that running activities get to finish after a request to stop.
        deployment: Which version of the code this worker runs; see the ``releases`` package.
        interceptors: Additions that wrap every workflow or activity, such as ``blocks.where.CodeLine``.

    Returns:
        The worker, not started yet.
    """
    return Worker(
        client,
        task_queue=task_queue,
        workflows=workflows,
        activities=activities,
        activity_executor=pool,
        max_concurrent_activities=slots,
        graceful_shutdown_timeout=timedelta(seconds=grace),
        sticky_queue_schedule_to_start_timeout=STICKY_TIMEOUT,
        identity=f"{name}@{socket.gethostname()}",
        deployment_config=deployment,
        interceptors=interceptors,
    )


def _pull_the_plug() -> None:
    """Exit immediately, like a crash or a power cut: no goodbye to the service, no finishing steps."""
    print("\nworker killed (no goodbye sent to Temporal)", flush=True)
    os._exit(130)


async def run_worker(
    connect: Callable[[], Any],
    *,
    task_queue: str,
    workflows: Sequence[type],
    activities: Sequence[Callable[..., Any]],
    args: argparse.Namespace,
    deployment: WorkerDeploymentConfig | None = None,
    interceptors: Sequence[Interceptor] = (),
) -> None:
    """Connect, poll ``task_queue`` until Ctrl-C (hard kill) or SIGTERM (graceful drain), then return.

    Args:
        connect: Opens the connection to Temporal.
        task_queue: The queue to take work from.
        workflows: The workflow classes this worker can run.
        activities: The activity functions this worker can run.
        args: The options from ``worker_parser``: name, slots and grace.
        deployment: Which version of the code this worker runs; see the ``releases`` package.
        interceptors: Additions that wrap every workflow or activity, such as ``blocks.where.CodeLine``.
    """
    # The SDK logs a full stack trace each time an activity fails. Keep the console readable: the Web UI shows the
    # same failure with its stack trace.
    logging.getLogger("temporalio.activity").setLevel(logging.ERROR)

    client = await connect()
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    loop.add_signal_handler(signal.SIGINT, _pull_the_plug)
    loop.add_signal_handler(signal.SIGTERM, stop.set)

    with ThreadPoolExecutor(max_workers=args.slots) as pool:
        worker = build_worker(
            client,
            pool,
            task_queue=task_queue,
            workflows=workflows,
            activities=activities,
            name=args.name,
            slots=args.slots,
            grace=args.grace,
            deployment=deployment,
            interceptors=interceptors,
        )
        print(
            f"worker {args.name} polling task queue '{task_queue}' on {client.service_client.config.target_host} "
            f"(namespace {client.namespace}), {args.slots} activities at a time. Ctrl-C kills it; SIGTERM drains it.",
            flush=True,
        )
        async with worker:  # polls until the block exits, then drains running steps for up to --grace seconds
            await stop.wait()
            print(f"worker {args.name}: SIGTERM, finishing running steps (up to {args.grace:g} s)", flush=True)
    print(f"worker {args.name} stopped cleanly", flush=True)
