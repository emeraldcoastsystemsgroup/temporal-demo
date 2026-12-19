"""A release script, as many teams have one: ``python -m script.release 2.4``.

Nothing here knows about Temporal. If the computer stops in the middle, somebody has to find out which regions are
done; released through ``start.py``, with ``worker.py`` running, each step is an activity and the release goes on
by itself.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

LOG = Path(__file__).resolve().parent / "state" / "release.log"
"""What was done, one line for each finished step, in place of real systems that changed."""

REGIONS = ("us-east", "eu-west", "ap-south")

SECONDS = 1.0
"""How long each pretend step takes."""


def release(version: str) -> dict[str, object]:
    """Release a version: build it, check it, roll it out region by region, and tell the team.

    Args:
        version: The version to release.

    Returns:
        The version, its regions and the number of checks that passed.
    """
    package = build(version)
    passed = check(package)
    if passed < 200:
        raise SystemExit(f"only {passed} checks passed: {version} is not released")
    for region in REGIONS:
        deploy(package, region)
    announce(version, len(REGIONS))
    return {"version": version, "regions": list(REGIONS), "checks": passed}


def build(version: str) -> str:
    """Build the package.

    Args:
        version: The version to build.

    Returns:
        The package's file name.
    """
    _do(f"build {version}")
    return f"shop-{version}.tar"


def check(package: str) -> int:
    """Run the checks.

    Args:
        package: The package to check.

    Returns:
        How many checks passed.
    """
    _do(f"check {package}")
    return 214


def deploy(package: str, region: str) -> None:
    """Roll it out.

    Args:
        package: The package to roll out.
        region: The region to roll it out to.
    """
    _do(f"deploy {package} to {region}")


def announce(version: str, regions: int) -> None:
    """Tell the team.

    Args:
        version: The version that was released.
        regions: How many regions run it.
    """
    _do(f"announce {version} in {regions} regions")


def _do(what: str) -> None:
    """Take a moment, and note it down."""
    time.sleep(SECONDS)
    LOG.parent.mkdir(exist_ok=True)
    with LOG.open("a") as log:
        log.write(f"{what}\n")
    print(what, flush=True)


if __name__ == "__main__":
    print(release(sys.argv[1]))
