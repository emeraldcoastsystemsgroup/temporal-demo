"""The business workers: ``python -m business.worker --role general | payments | finance``.

The same program in three roles, so each step runs where it can:

    general    the workflows and the calls any worker may make; in Kubernetes, as many as needed
    payments   the only worker that has the payment provider's key; in Kubernetes
    finance    beside the finance system, outside the cluster. It connects out to Temporal, so the firewall in front
               of that system stays closed. The system serves one connection, so the worker takes one step at a time.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio

from blocks.runner import run_worker, worker_parser
from tour.shared import connect

from .activities import BY_QUEUE
from .onboarding import OnboardingWorkflow
from .order_to_cash import OrderToCashWorkflow
from .shared import FINANCE, GENERAL, PAYMENTS
from .subscription import SubscriptionWorkflow

WORKFLOWS: list[type] = [OrderToCashWorkflow, OnboardingWorkflow, SubscriptionWorkflow]

ROLES = {"general": GENERAL, "payments": PAYMENTS, "finance": FINANCE}


def main() -> None:
    """Run a worker in one role until stopped."""
    parser = worker_parser("Run a business worker.", default_name="general")
    parser.add_argument("--role", choices=ROLES, default="general")
    args = parser.parse_args()
    if args.role == "finance":
        args.slots = 1
    queue = ROLES[args.role]
    workflows = WORKFLOWS if args.role == "general" else []
    asyncio.run(run_worker(connect, task_queue=queue, workflows=workflows, activities=BY_QUEUE[queue], args=args))


if __name__ == "__main__":
    main()
