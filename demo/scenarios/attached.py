"""Temporal around what is already there: a tool with workflows of its own (n8n), and an ordinary script.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from typing import Any

from business.start import new_id
from script import attach, release

from .. import languages
from .base import Run, Stage
from .business import compare, differences, prepare, press, until_stage

TRIAL_DONE = {"customers": ["pending"], "inventory": ["reserved"], "notices": 2}


async def n8n_run(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Run an unchanged n8n workflow with Temporal attached: normally, with n8n killed, or with a service away.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    languages.of("n8n")  # n8n's own pod starts these runs; the run says so where another language was chosen
    company = await prepare(stage, run)
    await company.kubernetes.settled("n8n", 1)
    process, how = new_id("trial"), params.get("how", "")
    if how == "down":
        await company.fault("notices", "down")
        run.say("The e-mail service answers 503.", "error")
    await company.request_trial(process, "Pat Lee", 1200, covered=how != "alone")
    run.say("Pat Lee asks for a trial laptop. The request went to n8n's own web address.", "step")
    if how == "alone":
        await _kill_n8n(stage, run, process)
        await asyncio.sleep(1)
        await company.kubernetes.settled("n8n", 1)
        run.say("n8n is back. Waiting 6 s more, to see whether it goes on.")
        await asyncio.sleep(6)
        if not await differences(stage, run, process, TRIAL_DONE):
            raise AssertionError("n8n had finished before it was killed; try again")
        run.say("The run is gone. A laptop is reserved, and nobody was told. With Temporal attached, the same kill "
                "loses nothing.", "point")  # fmt: skip
        return
    run.workflow_id = process
    following = asyncio.create_task(stage.follow(run, process))
    if how == "crash":
        await _kill_n8n(stage, run, process)
    if how == "down":
        await until_stage(stage, process, "account manager")
        await press(run, "up", "Bring the e-mail service back")
        await company.fault("notices", "")
        run.say("The e-mail service answers again.", "ok")
    await following
    await compare(stage, run, process, TRIAL_DONE)
    run.say({
        "crash": "n8n got the same request again, with the recorded outputs. The nodes that were done did not run a "
                 "second time; the run went on where it was.",
        "down": "Alone, n8n would have ended this run with an error. Temporal ran the node again until it worked.",
    }.get(how, "Every node is a step in Temporal, with its output. Neither n8n nor the workflow in it was changed."),
        "point")  # fmt: skip


async def _kill_n8n(stage: Stage, run: Run, process: str) -> None:
    """Kill n8n as soon as the device is reserved, while the workflow in it waits 3 seconds."""
    while not (await stage.company.facts(process)).get("inventory"):
        await asyncio.sleep(0.2)
    pod = next(pod for pod in await stage.company.kubernetes.pods() if pod.app == "n8n")
    await stage.company.kubernetes.crash(pod.name)
    run.say("The laptop is reserved. Killed n8n (kill -9).", "error")


async def script_run(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Run an unchanged release script through Temporal, and kill its worker in the middle.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    stage.workers_ready(run, "script")
    written = languages.of("script")
    script = written.program("script")[1]  # the script as this language's worker names it
    process = new_id("script")
    version = process.removeprefix("script-")
    # The job holds the arguments and the first step, which the Python wrapper reads from the Python script; the
    # worker of the chosen language then runs its own copy of the script, which comes to the same steps.
    await attach.start(stage.client, languages.FIRST.program("script")[1], process, version)
    run.workflow_id = process
    file = f"{written.key}/{script.partition(':')[0].replace('.', '/')}.{written.extension}"
    run.say(f"Started {file} for version {version}. The file knows nothing about Temporal.", "step")
    following = asyncio.create_task(stage.follow(run, process))
    if params.get("how") == "crash":
        killed = await stage.crash_worker_running(process, "eu-west", "script")
        run.say(f"Killed the process that ran the script ({killed.name}, kill -9), in the middle of its loop.", "error")
    await following
    lines = [line for line in release.LOG.read_text().splitlines() if version in line]
    run.show_table(["What the script did", "Times"], [[line, lines.count(line)] for line in dict.fromkeys(lines)])
    expected = 3 + len(release.REGIONS)
    if len(lines) != expected:
        raise AssertionError(f"the script did {len(lines)} things instead of {expected}")
    run.say("The wrapper found the script's functions by itself. For each step the script runs from the top; what is "
            "done returns its recorded result.", "point")  # fmt: skip
