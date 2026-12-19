"""What the release workflow, its activities, its worker and its starter share.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

TASK_QUEUE = "script"
"""The task queue the release script's worker polls."""

WORKFLOW = "ReleaseScriptWorkflow"
"""The workflow's name, the same in every language."""

FEWEST_CHECKS = 200
"""The script's one rule: a version with fewer passed checks than this is not released."""


def workflow_id(version: str) -> str:
    """Name the run of one version: ``script-release-2.4``.

    Args:
        version: The version.

    Returns:
        The workflow's id.
    """
    return f"script-release-{version}"
