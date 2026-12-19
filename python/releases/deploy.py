"""Release steps for a versioned worker deployment: make a version current, see what each one still runs.

    python -m releases.deploy current v2      send new invoices to version 2
    python -m releases.deploy status          the versions and whether they have drained

The same steps from the Temporal CLI: ``bin/temporal worker deployment set-current-version`` and ``describe``.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import asyncio
import time

from temporalio.api.enums.v1 import VersionDrainageStatus
from temporalio.api.workflowservice.v1 import (
    DescribeWorkerDeploymentRequest,
    SetWorkerDeploymentCurrentVersionRequest,
)
from temporalio.client import Client
from temporalio.service import RPCError

from tour.shared import connect

from .shared import BUILDS, DEPLOYMENT


async def set_current(client: Client, build_id: str, wait_seconds: float = 30, deployment: str = DEPLOYMENT) -> None:
    """Send new invoices to this version. Waits for its workers to have registered: the service refuses before.

    Args:
        client: The connection to Temporal.
        build_id: The version that new invoices start on.
        wait_seconds: How long to wait for the version's workers to register.
        deployment: The worker deployment the version belongs to. The workers of another language are a deployment of
            their own, ``invoices-java`` for Java.
    """
    deadline = time.monotonic() + wait_seconds
    request = SetWorkerDeploymentCurrentVersionRequest(
        namespace=client.namespace, deployment_name=deployment, build_id=build_id, identity="release"
    )
    while True:
        try:
            await client.workflow_service.set_worker_deployment_current_version(request)
            return
        except RPCError:
            if time.monotonic() > deadline:
                raise
            await asyncio.sleep(0.5)


async def versions(client: Client, deployment: str = DEPLOYMENT) -> list[dict[str, str]]:
    """Each version with its role: current, draining (still has running invoices), or drained (can be stopped).

    Args:
        client: The connection to Temporal.
        deployment: The worker deployment to describe.

    Returns:
        One entry for each version, with its build id and role.
    """
    request = DescribeWorkerDeploymentRequest(namespace=client.namespace, deployment_name=deployment)
    info = (await client.workflow_service.describe_worker_deployment(request)).worker_deployment_info
    current = info.routing_config.current_deployment_version.build_id
    rows = []
    for summary in info.version_summaries:
        build = summary.deployment_version.build_id
        drainage = VersionDrainageStatus.Name(summary.drainage_status).removeprefix("VERSION_DRAINAGE_STATUS_")
        role = "current" if build == current else drainage.lower().replace("unspecified", "inactive")
        rows.append({"version": build, "role": role})
    return sorted(rows, key=lambda row: row["version"])


async def still_running(client: Client, build_id: str, deployment: str = DEPLOYMENT) -> int:
    """How many processes are still pinned to a version. Its workers may be stopped when this reaches zero.

    Args:
        client: The connection to Temporal.
        build_id: The version to ask about.
        deployment: The worker deployment the version belongs to.

    Returns:
        The number of processes pinned to it.
    """
    query = f"TemporalWorkerDeploymentVersion = '{deployment}:{build_id}' AND ExecutionStatus = 'Running'"
    return (await client.count_workflows(query)).count


async def main() -> None:
    """Run one release step from the command line."""
    parser = argparse.ArgumentParser(description="Release steps for the invoice workers.")
    parser.add_argument("step", choices=["current", "status"])
    parser.add_argument("build", nargs="?", choices=BUILDS)
    args = parser.parse_args()
    client = await connect()
    if args.step == "current":
        if not args.build:
            parser.error("name the version: v1 or v2")
        await set_current(client, args.build)
    for row in await versions(client):
        print(f"{row['version']}: {row['role']}")


if __name__ == "__main__":
    asyncio.run(main())
