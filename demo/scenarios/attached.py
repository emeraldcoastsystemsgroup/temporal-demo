"""Temporal beside what is already there: a tool with workflows of its own (n8n), and an ordinary script.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from typing import Any

import n8n.shared
from business.start import new_id
from script import attach, release

from .. import languages
from .base import Run, Stage
from .business import compare, differences, prepare, press, until_stage

TRIAL_DONE = {"customers": ["pending"], "inventory": ["reserved"], "notices": 2}


async def n8n_run(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Let n8n hand a trial request to Temporal: normally, with n8n and the worker killed, or with a service away.

    n8n receives the request on its webhook and starts ``TrialRequestWorkflow`` with its own HTTP Request node. The
    button without Temporal sends it to a second n8n workflow that makes the same calls with n8n's own nodes.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    written = languages.of("n8n")
    company = await prepare(stage, run)
    await company.kubernetes.settled("n8n", 1)
    process, how = new_id("trial"), params.get("how", "")
    if how == "down":
        await company.fault("notices", "down")
        run.say("The e-mail service answers 503.", "error")
    queue = languages.named(n8n.shared.TASK_QUEUE)
    await company.request_trial(process, "Pat Lee", 1200, covered=how != "alone", queue=queue)
    if how == "alone":
        run.say("Pat Lee asks for a trial laptop. The request went to n8n's own web address, to the workflow that "
                "makes the calls itself.", "step")  # fmt: skip
    else:
        run.say(f"Pat Lee asks for a trial laptop. n8n took the request and started the process in Temporal, on "
                f"{queue}: {written.title} carries it out.", "step")  # fmt: skip
    if how == "alone":
        await _kill_n8n(stage, run, process)
        await asyncio.sleep(1)
        await company.kubernetes.settled("n8n", 1)
        run.say("n8n is back. Waiting 6 s more, to see whether it goes on.")
        await asyncio.sleep(6)
        if not await differences(stage, run, process, TRIAL_DONE):
            raise AssertionError("n8n had finished before it was killed; try again")
        run.say("The run is gone. A laptop is reserved, and nobody was told. When n8n hands the request to Temporal, "
                "the same kill loses nothing.", "point")  # fmt: skip
        return
    run.workflow_id = process
    following = asyncio.create_task(stage.follow(run, process))
    if how == "crash":
        await _kill_n8n(stage, run, process)
        await _kill_worker(stage, run, written.suffix)
    if how == "down":
        await until_stage(stage, process, "account manager")
        await press(run, "up", "Bring the e-mail service back")
        await company.fault("notices", "")
        run.say("The e-mail service answers again.", "ok")
    await following
    await compare(stage, run, process, TRIAL_DONE)
    run.say({
        "crash": "The process did not live in n8n or in the worker: it lives in Temporal. The new worker went on at "
                 "the step where the first one stopped, and nothing was done twice.",
        "down": "Alone, n8n would have ended this run with an error. Temporal asked the e-mail service again until it "
                "answered.",
    }.get(how, "n8n started the process with two of its own nodes, a webhook and an HTTP Request. Every step is a "
               "Temporal activity, with its result in the history."),
        "point")  # fmt: skip


async def _kill_n8n(stage: Stage, run: Run, process: str) -> None:
    """Kill n8n as soon as the device is reserved, while the process waits 3 seconds."""
    while not (await stage.company.facts(process)).get("inventory"):
        await asyncio.sleep(0.2)
    pod = next(pod for pod in await stage.company.kubernetes.pods() if pod.app == "n8n")
    await stage.company.kubernetes.crash(pod.name)
    run.say("The laptop is reserved. Killed n8n (kill -9).", "error")


async def _kill_worker(stage: Stage, run: Run, suffix: str) -> None:
    """Kill the pod of the worker that carries out the process, while the process waits 3 seconds."""
    pod = next(pod for pod in await stage.company.kubernetes.pods() if pod.app == f"n8n-worker{suffix}")
    await stage.company.kubernetes.crash(pod.name)
    run.say(f"Killed the worker that carries out the process ({pod.name}, kill -9). Kubernetes starts another.",
            "error")  # fmt: skip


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
