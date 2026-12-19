"""The script's functions as activities: one line each, around the function as it is.

A function takes its time and blocks while it does, so it runs on a thread of its own while the activity heartbeats:
a worker that dies is noticed in seconds, and the step is run again on another one.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

from temporalio import activity

from blocks.work import heartbeats

from . import release


async def _run(function: Callable[..., Any], *arguments: Any) -> Any:
    """Run one of the script's functions on a thread of its own, heartbeating meanwhile."""
    async with heartbeats():
        return await asyncio.to_thread(function, *arguments)


@activity.defn
async def build(version: str) -> str:
    """Build the package: ``release.build``.

    Args:
        version: The version to build.

    Returns:
        The package's file name.
    """
    return str(await _run(release.build, version))


@activity.defn
async def check(package: str) -> int:
    """Run the checks: ``release.check``.

    Args:
        package: The package to check.

    Returns:
        How many checks passed.
    """
    return int(await _run(release.check, package))


@activity.defn
async def deploy(package: str, region: str) -> None:
    """Roll it out to one region: ``release.deploy``.

    Args:
        package: The package to roll out.
        region: The region to roll it out to.
    """
    await _run(release.deploy, package, region)


@activity.defn
async def announce(version: str, regions: int) -> None:
    """Tell the team: ``release.announce``.

    Args:
        version: The version that was released.
        regions: How many regions run it.
    """
    await _run(release.announce, version, regions)


ALL: list[Callable[..., Any]] = [build, check, deploy, announce]
"""Every activity a worker on the script's task queue must register."""
