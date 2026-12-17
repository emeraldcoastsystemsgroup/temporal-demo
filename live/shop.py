"""The shop's checkout in the demonstration's Kubernetes: what runs, what it says, and the three changes allowed.

Every change can be asked for twice. ``release`` does nothing when that version runs already, ``roll_back`` names the
version to take back, and ``restart`` carries a key, so a step that is tried again after a crash does no harm.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import json
import re
import time
from collections import Counter
from dataclasses import asdict
from datetime import datetime
from typing import Any

import httpx

from blocks.kubernetes import Kubernetes

from .shared import Release

SERVICE = "checkout"
"""The service, and its deployment."""

RECORD = "demo/releases"
"""The note on the deployment that lists its releases."""

RELEASES_KEPT = 6
ROLLOUT_SECONDS = 60
"""How long new pods get to start."""

TAX_RELEASE = "1.5.0"
"""The version that needs a setting production does not have."""

ALARM_SECONDS = 15
"""How long a fault that was just made may take to show."""


class Shop:
    """The checkout service, through an account that can change this one deployment and nothing else."""

    def __init__(self) -> None:
        """Prepare the connection."""
        self.cluster = Kubernetes("shop")

    async def __aenter__(self) -> Shop:
        """Open the connection for the length of a block."""
        return self

    async def __aexit__(self, *_: object) -> None:
        """Close the connection."""
        await self.cluster.close()

    # ------------------------------------------------------------------------------------------------ looking

    async def releases(self) -> list[Release]:
        """List the releases that were not taken back, newest first. The first one runs now."""
        return _releases(await self.cluster.deployment(SERVICE))

    async def settings(self) -> list[str]:
        """Name the settings that production has. Their values stay where they are."""
        return sorted(_settings(await self.cluster.deployment(SERVICE)))

    async def failures(self, orders: int) -> int:
        """Place test orders, and count those that fail.

        Args:
            orders: How many to place, one after the other.

        Returns:
            How many were not answered with a total.
        """
        failed = 0
        for _ in range(orders):
            try:
                await self.cluster.call(SERVICE, "POST", "/checkout", json={})
            except httpx.HTTPStatusError:
                failed += 1
        return failed

    async def log(self) -> list[str]:
        """Read the service's last lines. A line that repeats is listed once, with the number of times."""
        return condense(await self.cluster.log(SERVICE))

    # ------------------------------------------------------------------------------------------------ changing

    async def release(self, version: str, by: str) -> None:
        """Make this version the one that runs, and wait until it does.

        Args:
            version: The version.
            by: Who releases it.
        """
        releases = await self.releases()
        if releases[0].version != version:
            await self._run([Release(version, time.time(), by), *releases])
        await self.settled()

    async def roll_back(self, version: str) -> str:
        """Take back a version: the one before it runs again.

        Args:
            version: The version to take back. Nothing is changed when it does not run any more.

        Returns:
            The version that runs now.

        Raises:
            LookupError: There is no earlier release.
        """
        releases = await self.releases()
        if releases[0].version == version:
            if len(releases) < 2:
                raise LookupError(f"there is no release before {version}")
            releases = releases[1:]
            await self._run(releases)
        await self.settled()
        return releases[0].version

    async def restart(self, key: str) -> None:
        """Replace the running pods by new ones of the same version, and wait until they run.

        Args:
            key: The name of this restart. The same key again changes nothing.
        """
        stamp = {"metadata": {"annotations": {"demo/restart": key}}}
        await self.cluster.change(SERVICE, {"spec": {"template": stamp}})
        await self.settled()

    async def repair(self) -> None:
        """Make the checkout work again, as it did before anything happened to it."""
        releases = await self.releases()
        while releases[0].version == TAX_RELEASE and len(releases) > 1:
            await self.roll_back(TAX_RELEASE)
            releases = await self.releases()
        if await self.failures(1):
            await self.restart(f"page/{time.time()}")

    async def break_down(self, by_release: bool) -> None:
        """Make the checkout fail, and wait until a customer gets an error.

        Args:
            by_release: Ship a version that needs a setting production does not have. Otherwise jam the connections.

        Raises:
            TimeoutError: The fault did not show.
        """
        await self.repair()
        if by_release:
            await self.release(TAX_RELEASE, "a person, by hand")
        else:
            await self.jam()
        deadline = time.monotonic() + ALARM_SECONDS
        while not await self.failures(1):
            if time.monotonic() > deadline:
                raise TimeoutError("the checkout still works: press the button again")
            await asyncio.sleep(0.3)

    async def jam(self) -> None:
        """Use up the service's database connections: the fault to practise on."""
        await self.cluster.call(SERVICE, "POST", "/jam")

    async def settled(self) -> None:
        """Wait until only the version that should run does.

        Raises:
            TimeoutError: The new pods did not start in time.
        """
        deadline = time.monotonic() + ROLLOUT_SECONDS
        while time.monotonic() < deadline:
            if await self.cluster.rolled_out(SERVICE):
                return
            await asyncio.sleep(0.3)
        raise TimeoutError(f"{SERVICE} did not start in {ROLLOUT_SECONDS} s")

    async def _run(self, releases: list[Release]) -> None:
        """Run the first of these releases, and write all of them on the deployment, in one change."""
        container = {"name": "main", "env": [{"name": "RELEASE", "value": releases[0].version}]}
        note = json.dumps([asdict(release) for release in releases[:RELEASES_KEPT]])
        await self.cluster.change(
            SERVICE,
            {"metadata": {"annotations": {RECORD: note}}, "spec": {"template": {"spec": {"containers": [container]}}}},
        )


# ------------------------------------------------------------------------------------------------ reading


def _settings(deployment: dict[str, Any]) -> dict[str, str]:
    """Read the settings of the service's container."""
    container = deployment["spec"]["template"]["spec"]["containers"][0]
    return {item["name"]: item.get("value", "") for item in container["env"]}


def _releases(deployment: dict[str, Any]) -> list[Release]:
    """Read the note with the releases. Without one, or when it is out of date, what runs is the only release known."""
    running = _settings(deployment)["RELEASE"]
    noted = json.loads(deployment["metadata"].get("annotations", {}).get(RECORD, "[]"))
    releases = [Release(**item) for item in noted]
    if releases and releases[0].version == running:
        return releases
    made = datetime.fromisoformat(deployment["metadata"]["creationTimestamp"]).timestamp()
    return [Release(running, made, "the first installation")]


def condense(lines: list[str]) -> list[str]:
    """List every different line once, the most frequent first, with how often it came.

    Args:
        lines: The lines of a log.

    Returns:
        Such as "14 times: ERROR checkout failed".
    """
    counts = Counter(line.strip() for line in lines if re.match(r"(INFO|ERROR) ", line))
    return [f"{count} times: {line}" if count > 1 else line for line, count in counts.most_common()]


def next_fix(releases: list[Release]) -> str:
    """Find the number of the next small change: 1.4.2 after 1.4.1.

    Args:
        releases: The releases so far.

    Returns:
        The version.
    """
    patches = [int(release.version.split(".")[2]) for release in releases if release.version.startswith("1.4.")]
    return f"1.4.{max(patches, default=0) + 1}"
