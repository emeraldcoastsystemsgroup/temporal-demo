"""Release a version through Temporal: ``python -m script.start 2.4``. A worker must run (``python -m script.worker``).

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import asyncio

from temporalio.client import Client, WorkflowHandle

from tour.shared import connect

from .shared import TASK_QUEUE, WORKFLOW, workflow_id


async def start(client: Client, version: str, run_id: str | None = None) -> WorkflowHandle[object, dict[str, object]]:
    """Start the release of a version.

    Args:
        client: The connection to Temporal.
        version: The version to release.
        run_id: The workflow's id, when it is not ``script-release-<version>``.

    Returns:
        The started workflow.
    """
    return await client.start_workflow(
        WORKFLOW, version, id=run_id or workflow_id(version), task_queue=TASK_QUEUE, result_type=dict
    )


def main() -> None:
    """Release a version, and print the result."""
    parser = argparse.ArgumentParser(description="Release a version through Temporal.")
    parser.add_argument("version", help="the version to release, for example 2.4")
    version = parser.parse_args().version

    async def run() -> None:
        """Start the run, and wait for its result."""
        handle = await start(await connect(), version)
        print(f"started {handle.id}", flush=True)
        print(await handle.result())

    asyncio.run(run())


if __name__ == "__main__":
    main()
