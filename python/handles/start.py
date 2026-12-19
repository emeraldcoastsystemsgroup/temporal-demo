"""Work on a text through its handle: ``python -m handles.start --agent a "text"``.

The caller holds the agent's keys: it seals the text on its own side, starts the workflow with the handle, and opens
the result. Temporal sees the two handles and nothing else. The agent's worker must run
(``python -m handles.worker --agent a``).

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import asyncio

from temporalio.client import Client, WorkflowHandle

from tour.shared import connect

from . import keys, sealed
from .keys import Keyring
from .shared import WORKFLOW, BlobRef, task_queue, workflow_id


async def start(
    client: Client, text: str, keyring: Keyring, queue: str | None = None
) -> WorkflowHandle[object, BlobRef]:
    """Seal a text under an agent and start the workflow with its handle.

    Args:
        client: The connection to Temporal.
        text: The plaintext.
        keyring: The agent's keyring, which the caller holds.
        queue: The task queue to start the run on. None for the agent's own.

    Returns:
        The started run, whose result is the handle of the agent's report.
    """
    task = sealed.put(text.encode(), keyring)
    return await client.start_workflow(
        WORKFLOW,
        task,
        id=workflow_id(task),
        task_queue=queue or task_queue(keyring.agent),
        result_type=BlobRef,
    )


def main() -> None:
    """Seal the text, start the run, and print the result once it is opened."""
    parser = argparse.ArgumentParser(description="Work on a text through its handle.")
    parser.add_argument("--agent", required=True, help="the agent whose data the text is: a, b or another")
    parser.add_argument("--queue", help="the task queue to start the run on; the agent's own when not given")
    parser.add_argument("text", help="the text, which only the agent's worker reads")
    args = parser.parse_args()
    try:
        keyring = keys.load(args.agent)
    except ValueError as wrong:
        parser.error(str(wrong))

    async def run() -> None:
        """Start the run, wait for its result, and open it."""
        handle = await start(await connect(), args.text, keyring, args.queue)
        print(f"started {handle.id}", flush=True)
        print(sealed.get(await handle.result(), keyring).decode())

    asyncio.run(run())


if __name__ == "__main__":
    main()
