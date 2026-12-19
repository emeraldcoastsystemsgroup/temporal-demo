"""``ReleaseScriptWorkflow``: the release script's order and its one rule, as a workflow.

``release.release`` builds, checks, rolls out region by region and tells the team. This is the same order, step by
step, each step an activity around the script's own function. A worker that dies in the middle of the loop takes
nothing with it: another one goes on at the region where it stopped, and no region is rolled out twice.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from typing import Any

from temporalio import workflow
from temporalio.exceptions import ApplicationError

with workflow.unsafe.imports_passed_through():
    from blocks.policy import step_options

    from .activities import announce, build, check, deploy
    from .release import REGIONS, SECONDS
    from .shared import FEWEST_CHECKS

STEP_SECONDS = SECONDS + 5
"""How long one step of the script may take."""


@workflow.defn(name="ReleaseScriptWorkflow")
class ReleaseScriptWorkflow:
    """One release of one version, as the script does it."""

    @workflow.run
    async def run(self, version: str) -> dict[str, Any]:
        """Release a version: build it, check it, roll it out region by region, and tell the team.

        Args:
            version: The version to release.

        Returns:
            The version, its regions and the number of checks that passed, as the script returns them.

        Raises:
            ApplicationError: Too few checks passed: the script's own rule, and the run ends there.
        """
        package = await workflow.execute_activity(build, version, **step_options(STEP_SECONDS, f"build {version}"))
        passed = await workflow.execute_activity(check, package, **step_options(STEP_SECONDS, f"check {package}"))
        if passed < FEWEST_CHECKS:
            raise ApplicationError(
                f"only {passed} checks passed: {version} is not released", type="NotReleased", non_retryable=True
            )
        for region in REGIONS:
            label = f"deploy {package} to {region}"
            await workflow.execute_activity(deploy, args=[package, region], **step_options(STEP_SECONDS, label))
        label = f"announce {version} in {len(REGIONS)} regions"
        await workflow.execute_activity(announce, args=[version, len(REGIONS)], **step_options(STEP_SECONDS, label))
        return {"version": version, "regions": list(REGIONS), "checks": passed}
