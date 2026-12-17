"""Will this change break a process that is already running? Replay its history against the new code and see.

    python -m releases.check <workflow id>

A replay runs only workflow code, against recorded results: no activity runs, nothing is sent, and it takes
milliseconds. Run in a pipeline over a sample of real histories, it stops a breaking release before it ships.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import asyncio
import re

from temporalio.client import WorkflowHistory
from temporalio.worker import Replayer

from tour.shared import connect

from . import v1, v2, v2_patched

CANDIDATES: dict[str, type] = {
    "Version 1, unchanged": v1.InvoiceWorkflow,
    "Version 2, dropped in place": v2.InvoiceWorkflow,
    "Version 2, patched": v2_patched.InvoiceWorkflow,
}
"""The versions of the code to try a history against."""


async def replay(history: WorkflowHistory, workflow_class: type) -> str | None:
    """None when the code can continue this process; otherwise the reason it cannot.

    Args:
        history: The process's recorded history.
        workflow_class: The code to try it on.

    Returns:
        None when the code can continue this process, otherwise the reason it cannot.
    """
    result = await Replayer(workflows=[workflow_class]).replay_workflow(history, raise_on_replay_failure=False)
    if result.replay_failure is None:
        return None
    text = str(result.replay_failure)
    found = re.search(r'message: "(.*?)", source', text)  # the one useful sentence of a long nested error
    return found.group(1) if found else text


async def main() -> None:
    """Replay one workflow's history against every candidate."""
    parser = argparse.ArgumentParser(description="Replay a running invoice against each version of the code.")
    parser.add_argument("workflow_id")
    args = parser.parse_args()
    history = await (await connect()).get_workflow_handle(args.workflow_id).fetch_history()
    for name, workflow_class in CANDIDATES.items():
        reason = await replay(history, workflow_class)
        print(f"{name:<30} {'safe' if reason is None else 'BREAKS IT: ' + reason}")


if __name__ == "__main__":
    asyncio.run(main())
