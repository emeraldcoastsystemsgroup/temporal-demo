"""An invoice worker for one version of the code: ``python -m releases.worker --build v1``.

It tells the service its deployment and build, which is what lets the service send each invoice to the right one.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio

from temporalio.common import WorkerDeploymentVersion
from temporalio.worker import WorkerDeploymentConfig

from blocks.runner import run_worker, worker_parser
from tour.shared import connect

from . import activities, v1, v2
from .shared import BUILDS, DEPLOYMENT, TASK_QUEUE

CODE: dict[str, type] = {"v1": v1.InvoiceWorkflow, "v2": v2.InvoiceWorkflow}
"""Each build's workflow code. In life these are two container images, not two modules in one."""


def main() -> None:
    """Run an invoice worker until stopped."""
    parser = worker_parser("Run an invoice worker.", default_name="i1")
    parser.add_argument("--build", choices=BUILDS, required=True, help="which version of the code this worker runs")
    args = parser.parse_args()
    deployment = WorkerDeploymentConfig(WorkerDeploymentVersion(DEPLOYMENT, args.build), use_worker_versioning=True)
    asyncio.run(
        run_worker(
            connect,
            task_queue=TASK_QUEUE,
            workflows=[CODE[args.build]],
            activities=activities.ALL,
            args=args,
            deployment=deployment,
        )
    )


if __name__ == "__main__":
    main()
