"""Run the agent's harnesses, each in a sandbox: ``python -m agent.harness``.

A harness owns the agentic loop: it builds the context, calls the model, runs the tools the model asks for, and goes
round until the model has answered. ``harnesses.py`` has the list. This process keeps them running:

* OpenCode (https://opencode.ai, MIT licence), an open-source coding agent with an API. One process serves every
  conversation. Its settings, and the hooks that put Temporal around its loop, are in ``python/agent/opencode/``.
  Install the pinned version once with ``python -m agent.install``.
* Codex, Cline and Antigravity, programs that are started for each post (``sessions.py``), if they are installed.

The agent writes and runs programs of its own choosing, so every harness gets its own small world (``sandbox.py``):
the system's programs read-only, the conversations' workspaces (``python/agent/state/work``), no network, and none of
your files. Its only way out is ``gateway.py``. Bubblewrap and its sandbox exist on Linux only.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import fcntl
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any, TextIO

import uvicorn
from fastapi import FastAPI

from tour.shared import connect

from . import gateway, models, runner
from .harnesses import installed
from .install import OPENCODE
from .models import Model
from .sandbox import HOME, RULES, RUN, WORK, problem, sandboxed
from .sessions import Sessions
from .shared import GATEWAY_SOCKET, OPENCODE_ID, RUNNER_SOCKET, STATE_DIR, WORKSPACES
from .shop import Shop

SETTINGS = Path(__file__).parent / "opencode"
"""OpenCode's settings and hooks. Its sandbox sees them read-only."""

DATA = STATE_DIR / "home"
"""OpenCode's own data. Its conversations are a database in here."""

API_PASSWORD = "harness"
"""OpenCode insists on a password. What protects its API is the socket file, which only this user can open."""

PROVIDER = "server"
"""What OpenCode calls the place its models come from: the gateway. ``opencode.jsonc`` has its address."""


async def wait_for_models() -> list[Model]:
    """Wait until the default model's server answers, and find out what each model can read.

    Returns:
        The models, the default one first. One whose server does not answer stays in the list: its server may be
        started later.
    """
    while True:
        chosen = models.find("")
        listed = await models.serving(models.offered())
        listed.sort(key=lambda model: model.id != chosen.id)
        if listed[0].up:
            return listed
        print(f"waiting for the model server at {chosen.url}", flush=True)
        await asyncio.sleep(3)


def model_config(offered: Sequence[Model]) -> str:
    """Write the part of OpenCode's settings that depends on the models.

    Args:
        offered: The models, the default one first.

    Returns:
        The settings, as JSON.
    """
    entries: dict[str, Any] = {}
    for model in offered:
        entries[model.id] = {"name": model.name}
        if model.reads:
            entries[model.id]["limit"] = {"context": model.reads, "output": min(16_384, model.reads // 4)}
    return json.dumps({"model": f"{PROVIDER}/{offered[0].id}", "providers": {PROVIDER: {"models": entries}}})


def opencode(offered: Sequence[Model]) -> list[str]:
    """Build the command that starts OpenCode in its sandbox.

    Args:
        offered: The models, the default one first.

    Returns:
        The command and its arguments.
    """
    config = f"{HOME}/.config/opencode"
    files = {SETTINGS / "opencode.jsonc": f"{config}/opencode.jsonc", SETTINGS / "plugins": f"{config}/plugins"}
    variables = {
        "HARNESS_API": "1",
        "SHOP_URL": "http://127.0.0.1:8000/shop",
        "OPENCODE_CONFIG_CONTENT": model_config(offered),
        "OPENCODE_DISABLE_MODELS_FETCH": "1",
    }
    # "--service" makes OpenCode carry on, by itself, with any conversation it was killed in the middle of.
    command = ["/opt/harness", "serve", "--service", "--hostname", "127.0.0.1", "--port", "4096"]
    writable = {DATA: HOME, WORKSPACES: WORK, GATEWAY_SOCKET.parent: RUN}
    return sandboxed(command, OPENCODE, writable, {**files, RULES: f"{config}/AGENTS.md"}, variables)


def prepare() -> None:
    """Make the harnesses' folders, and stop early with a clear message when something is missing."""
    if not installed():
        sys.exit("No harness is installed. Install OpenCode with: python -m agent.install")
    if why := problem():
        sys.exit(why)
    settings = DATA / ".config" / "opencode"
    for folder in (settings, WORKSPACES, GATEWAY_SOCKET.parent):
        folder.mkdir(parents=True, exist_ok=True)
    for private in (STATE_DIR, GATEWAY_SOCKET.parent):
        private.chmod(0o700)
    service = settings / "service.json"
    service.write_text(json.dumps({"password": API_PASSWORD}), encoding="utf-8")
    service.chmod(0o600)


async def take(lock: TextIO) -> None:
    """Make sure this is the only such process here. One that was just killed gets a moment to disappear.

    Args:
        lock: The open lock file.
    """
    for _ in range(20):
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return
        except BlockingIOError:
            await asyncio.sleep(0.2)
    sys.exit("a harness is already running here")


def serve(app: FastAPI, socket: Path) -> uvicorn.Server:
    """Make a web server on a socket file.

    Args:
        app: The web application.
        socket: The file. One that a killed process left behind is replaced.

    Returns:
        The server, not started yet.
    """
    socket.unlink(missing_ok=True)
    return uvicorn.Server(uvicorn.Config(app, uds=str(socket), log_level="warning", timeout_graceful_shutdown=1))


async def run(shop: Shop | None, name: str = "h1") -> None:
    """Run the gateway, the runner and OpenCode until one of them ends.

    Args:
        shop: Carries out the order commands.
        name: This process's name in the log.
    """
    prepare()
    with open(STATE_DIR / "harness.lock", "w", encoding="utf-8") as lock:
        await take(lock)
        offered = await wait_for_models()
        sessions = Sessions()
        servers = [serve(gateway.build(shop, sessions), GATEWAY_SOCKET), serve(runner.build(sessions), RUNNER_SOCKET)]
        harnesses = installed()
        print(f"harness {name}: {', '.join(one.label for one in harnesses)}", flush=True)
        print(f"models: {', '.join(model.id for model in offered)}", flush=True)
        process: asyncio.subprocess.Process | None = None
        if any(one.id == OPENCODE_ID for one in harnesses):
            process = await asyncio.create_subprocess_exec(*opencode(offered))

        async def stop_when_it_ends() -> None:
            """Stop the servers when OpenCode ends: whoever started this process starts all of it again."""
            if process:
                await process.wait()
                for server in servers:
                    server.should_exit = True

        watcher = asyncio.create_task(stop_when_it_ends())
        try:
            await asyncio.gather(*(server.serve() for server in servers))  # until Ctrl-C, SIGTERM, or the end
        finally:
            if process:
                with contextlib.suppress(ProcessLookupError):
                    process.terminate()
            await watcher


async def main() -> None:
    """Run the harness from the command line."""
    parser = argparse.ArgumentParser(description="Run the agent's harnesses, each in its sandbox.")
    parser.add_argument("--name", default="h1", help="a label for this process")
    parser.add_argument("--grace", type=float, default=0, help="accepted like a worker's option; not used")
    args = parser.parse_args()
    await run(Shop(await connect()), args.name)


if __name__ == "__main__":
    asyncio.run(main())
