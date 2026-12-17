"""The faults below the programs: containers of the Temporal Service that lose power, and a network that splits.

Both act on the demonstration's own containers only, by name.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import time

DATABASE, HISTORY, MATCHING, FRONTEND = (
    "temporal-postgresql",
    "temporal-history",
    "temporal-matching",
    "temporal-frontend",
)
"""The containers of ``cluster/docker-compose.yml``."""

NODE = "temporal-k3s"
"""The container that Kubernetes runs in."""

TEMPORAL_PORT = "7233"


async def docker(*words: str) -> str:
    """Run a docker command.

    Args:
        *words: The words after ``docker``.

    Returns:
        What it printed.

    Raises:
        RuntimeError: It failed.
    """
    process = await asyncio.create_subprocess_exec(
        "docker", *words, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
    )
    said, problem = await process.communicate()
    if process.returncode:
        raise RuntimeError(f"docker {' '.join(words[:3])} failed: {problem.decode().strip()}")
    return said.decode().strip()


async def power_off(*names: str) -> None:
    """Kill containers as a power cut does: at once, and without a chance to finish anything.

    Args:
        *names: The containers.
    """
    await docker("kill", "--signal", "KILL", *names)


async def power_on(*names: str, timeout: float = 60) -> None:
    """Start containers again, and wait until the database, if it is one of them, takes connections.

    Args:
        *names: The containers.
        timeout: How long the database gets, in seconds.

    Raises:
        TimeoutError: The database did not come back.
    """
    await docker("start", *names)
    deadline = time.monotonic() + timeout
    while DATABASE in names:
        try:
            await docker("exec", DATABASE, "pg_isready", "-q", "-U", "temporal")
            return
        except RuntimeError:
            if time.monotonic() > deadline:
                raise TimeoutError(f"{DATABASE} did not come back in {timeout:g} s") from None
            await asyncio.sleep(0.5)


async def cut() -> None:
    """Cut the network between Kubernetes and Temporal: every packet in that direction disappears, without an error."""
    await heal()
    await docker("exec", NODE, "iptables", "-I", *await _rule())


async def heal() -> None:
    """Connect the network again. It does nothing when it is connected."""
    rule = await _rule()
    while True:
        try:
            await docker("exec", NODE, "iptables", "-D", *rule)
        except RuntimeError:  # there is no such rule, or no such one any more
            return


async def _rule() -> list[str]:
    """Write the rule that drops what is on its way from a pod to Temporal."""
    inside = '{{(index .NetworkSettings.Networks "temporal-network").IPAddress}}'
    address = await docker("inspect", FRONTEND, "--format", inside)
    return ["FORWARD", "-d", address, "-p", "tcp", "--dport", TEMPORAL_PORT, "-j", "DROP"]
