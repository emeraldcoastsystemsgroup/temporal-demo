"""The worker of one agent: ``python -m handles.worker --agent a``. It holds that agent's keyring, and no other.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio

from blocks.runner import run_worker, worker_parser
from tour.shared import connect

from . import keys
from .activities import Agent
from .shared import task_queue
from .workflow import HandleWorkflow


def main() -> None:
    """Run the worker until stopped."""
    parser = worker_parser("Run the worker of one agent, with that agent's keys.", default_name="handles")
    parser.add_argument("--agent", required=True, help="the agent: a, b or another; its keys are HANDLES_KEY_<AGENT>")
    args = parser.parse_args()
    try:
        keyring = keys.load(args.agent)
    except ValueError as wrong:
        parser.error(str(wrong))
    print(keyring.describe(), flush=True)
    steps = [Agent(keyring).work]
    queue = task_queue(args.agent)
    asyncio.run(run_worker(connect, task_queue=queue, workflows=[HandleWorkflow], activities=steps, args=args))


if __name__ == "__main__":
    main()
