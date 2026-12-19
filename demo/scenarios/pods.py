"""More pods for the same work, and every test of the business page in one run.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from typing import Any

from business.start import laptops, new_id, start

from .. import languages, observe
from ..company import QUEUES, USUAL_WORKERS
from .attached import n8n_run, script_run
from .base import Run, Stage
from .business import onboarding, prepare, sale, subscription
from .distributed import power, split
from .failures import finance_offline, lost_reply, messages, refused, service_down, workers_down
from .tickets import incident, webhooks


async def replicas(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Run the same orders with one worker pod, and with four.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    company = await prepare(stage, run)
    pods, count = int(params.get("pods", 1)), int(params.get("count", 40))
    workers = languages.named("general-worker")
    try:
        await company.kubernetes.scale(workers, pods)
        await company.kubernetes.settled(workers, pods)
        run.say(f"{workers} now has replicas: {pods}. Nothing else changed.", "step")
        shipped, invoiced = await _batch(stage, run, count)
    finally:
        await company.kubernetes.scale(workers, USUAL_WORKERS)
    row = [pods, count, f"{shipped:.0f} s", f"{invoiced:.0f} s"]
    stage.pod_results = [*(other for other in stage.pod_results if other[0] != pods), row]
    run.show_table(["Worker pods", "Orders", "All shipped after", "All invoiced after"], sorted(stage.pod_results))
    run.say(
        "The number is one line in k3s/workers.yaml. More pods ship faster. The invoices do not: the finance system "
        "takes one at a time, so they wait in its queue. Add workers where the work waits.",
        "point",
    )


async def _batch(stage: Stage, run: Run, count: int) -> tuple[float, float]:
    """Start many orders. Returns after how many seconds all were shipped, and all were invoiced."""
    batch, began, shipped = new_id("bulk"), time.monotonic(), 0.0
    orders = [laptops(f"{batch}-{number}", 1, delivery_seconds=0.5) for number in range(count)]
    handles = await asyncio.gather(*(start(stage.client, order) for order in orders))
    run.say(f"Started {count} orders.", "step")
    finished = asyncio.gather(*(handle.result() for handle in handles))
    while not finished.done():
        parcels = await stage.company.parcels(batch)
        seconds = time.monotonic() - began
        run.progress = {"done": parcels, "total": count, "unit": "orders shipped", "elapsed": round(seconds, 1),
                        "per_second": round(parcels / seconds, 1)}  # fmt: skip
        if parcels == count:
            shipped = seconds
            queue = await observe.task_queue(stage.client, languages.named(QUEUES["finance"]))
            run.say(f"All {count} are shipped after {seconds:.0f} s. {queue['backlog']} invoices wait in the queue "
                    f"{queue['name']}.", "ok")  # fmt: skip
            break
        await asyncio.sleep(0.3)
    await finished
    return shipped, time.monotonic() - began


Script = Callable[[Stage, Run, dict[str, Any]], Awaitable[None]]

TESTS: list[tuple[str, Script, dict[str, Any]]] = [
    ("An order runs to its invoice", sale, {}),
    ("A customer is opened after a review", onboarding, {"name": "Sam Rivera"}),
    ("Missing documents are asked for", onboarding, {"documents": False}),
    ("A subscription changes plan, loses its card, gets a new one and ends", subscription, {}),
    ("A lost reply does not charge twice", lost_reply, {}),
    ("A refusal is taken back everywhere", refused, {}),
    ("A service is killed", service_down, {"how": "crash"}),
    ("A service has no pods", service_down, {"how": "off"}),
    ("Every worker is killed", workers_down, {"how": "crash"}),
    ("Workers are replaced under way", workers_down, {"how": "release"}),
    ("The finance worker is offline", finance_offline, {}),
    ("A message comes twice", messages, {"how": "twice"}),
    ("A message never comes", messages, {"how": "never"}),
    ("A script is killed in its loop", script_run, {"how": "crash"}),
    ("n8n is killed in the middle", n8n_run, {"how": "crash"}),
    ("n8n cannot reach a service", n8n_run, {"how": "down"}),
    ("The network splits", split, {}),
    ("The database loses power", power, {}),
    ("A ticket repairs the shop", incident, {}),
    ("The ticket system loses an answer", incident, {"how": "lost"}),
    ("The ticket system is off", incident, {"how": "off"}),
    ("A webhook comes four times", webhooks, {"how": "twice"}),
    ("A webhook never comes", webhooks, {"how": "never"}),
]
"""What "Run every test" runs, in this order."""


async def everything(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Run every test, one after another, pressing their buttons, and list the results.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    rows: list[list[Any]] = []
    for number, (name, script, options) in enumerate(TESTS, 1):
        run.say(f"{number} of {len(TESTS)}: {name}", "step")
        part = Run(run.id, run.scenario, name, "", unattended=True)
        began = time.monotonic()
        task = asyncio.ensure_future(script(stage, part, options))
        try:
            while not task.done():
                run.workflow_id = part.workflow_id or run.workflow_id
                await asyncio.sleep(0.3)
            task.result()
            outcome = "passed"
        except Exception as error:  # noqa: BLE001 - the next tests still run
            outcome = f"FAILED: {error}"
        finally:
            task.cancel()
        rows.append([name, outcome, f"{time.monotonic() - began:.0f} s"])
        run.say(f"{name}: {outcome}", "ok" if outcome == "passed" else "error")
        run.show_table(["Test", "Result", "Time"], rows)
    failed = sum(row[1] != "passed" for row in rows)
    if failed:
        raise AssertionError(f"{failed} of {len(rows)} tests failed")
    run.say(f"All {len(rows)} passed. After each one, the systems were asked what they hold.", "point")
