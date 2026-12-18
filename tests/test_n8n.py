"""``python/n8n/attach.cjs`` around an engine with n8n's two methods, with the real workflow and worker.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import shutil
import socket
import subprocess
import threading
import time
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import pytest
import uvicorn
from fastapi import FastAPI
from temporalio.client import Client, WorkflowFailureError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from n8n.activities import ALL
from n8n.shared import Request, Start
from n8n.workflow import N8nWorkflow

HERE = Path(__file__).parent
ATTACH = HERE.parent / "python" / "n8n" / "attach.cjs"

pytestmark = pytest.mark.skipif(not shutil.which("node"), reason="needs Node.js")


def free_port() -> int:
    """A port nobody uses now."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
        return port


class Engine:
    """The engine's process, with the wrapper loaded into it."""

    def __init__(self, folder: Path, temporal: str, queue: str) -> None:
        """Choose its files and the Temporal Service it talks to."""
        self.log = folder / "nodes.log"
        self.port, self.attached = free_port(), free_port()
        self._environment = {
            "PATH": "/usr/bin:/bin",
            "NODE_OPTIONS": f"--require {ATTACH}",
            "N8N_PORT": str(self.port),
            "ATTACH_PORT": str(self.attached),
            "TEMPORAL_HTTP": temporal,
            "TEMPORAL_TASK_QUEUE": queue,
            "LOG": str(self.log),
        }
        self.process: subprocess.Popen[str] | None = None
        self.output = folder / "engine.txt"

    def start(self, engine: str = "./engine.cjs") -> None:
        """Start it, and wait until it takes requests.

        Args:
            engine: The file that exports the engine's class.

        Raises:
            TimeoutError: It did not answer in ten seconds.
        """
        self.process = subprocess.Popen(
            [shutil.which("node") or "node", str(HERE / "engine" / "main.cjs")],
            env={**self._environment, "ENGINE": engine},
            stdout=self.output.open("a"),
            stderr=subprocess.STDOUT,
            text=True,
        )
        for _ in range(200):
            try:
                httpx.get(f"http://127.0.0.1:{self.port}/healthz/readiness")
                return
            except httpx.TransportError:
                time.sleep(0.05)
        raise TimeoutError(self.output.read_text())

    def crash(self) -> None:
        """``kill -9``."""
        if self.process:
            self.process.kill()
            self.process.wait()

    def request(self, run: str, *nodes: str) -> None:
        """Send what a web shop would send.

        Args:
            run: The id for the run's Temporal workflow.
            *nodes: The nodes the run goes through. Their names say how they behave.
        """
        headers = {"X-Temporal-Workflow": run}
        httpx.post(f"http://127.0.0.1:{self.port}/webhook/x", json={"nodes": nodes}, headers=headers)

    def ran(self) -> list[str]:
        """The nodes that ran, in order."""
        return self.log.read_text().split("\n")[:-1] if self.log.exists() else []

    async def until(self, line: str) -> None:
        """Wait until a node ran.

        Args:
            line: The node's name.

        Raises:
            TimeoutError: It did not run in ten seconds.
        """
        for _ in range(200):
            if line in self.ran():
                return
            await asyncio.sleep(0.05)
        raise TimeoutError(f"{line} did not run: {self.ran()}")


def serve_temporal(client: Client, loop: asyncio.AbstractEventLoop) -> tuple[uvicorn.Server, str]:
    """Serve the one call of Temporal's HTTP interface that the wrapper makes; the test server does not have it.

    Args:
        client: The connection to the test server.
        loop: The loop that the connection belongs to.

    Returns:
        The server and its address.
    """
    api = FastAPI()

    @api.post("/api/v1/namespaces/default/workflows/{workflow_id}")
    def start(workflow_id: str, body: dict[str, Any]) -> dict[str, str]:
        """Start a workflow, as Temporal's HTTP interface does."""
        given = body["input"][0]
        job = Start(Request(**given["request"]), given["node"])
        call = client.start_workflow(N8nWorkflow.run, job, id=workflow_id, task_queue=body["taskQueue"]["name"])
        asyncio.run_coroutine_threadsafe(call, loop).result(10)
        return {}

    server = uvicorn.Server(uvicorn.Config(api, port=0, log_level="warning"))
    threading.Thread(target=server.run, daemon=True).start()
    while not server.started:
        time.sleep(0.01)
    return server, f"http://127.0.0.1:{server.servers[0].sockets[0].getsockname()[1]}"


@pytest.fixture
async def engine(env: WorkflowEnvironment, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Engine]:
    """The engine, and the worker beside it."""
    queue = f"n8n-test-{uuid.uuid4().hex[:8]}"
    server, url = serve_temporal(env.client, asyncio.get_running_loop())
    engine = Engine(tmp_path, url, queue)
    monkeypatch.setenv("N8N_ATTACHED", f"http://127.0.0.1:{engine.attached}")
    await asyncio.to_thread(engine.start)
    async with Worker(env.client, task_queue=queue, workflows=[N8nWorkflow], activities=ALL):
        yield engine
    engine.crash()
    server.should_exit = True


async def result_of(env: WorkflowEnvironment, engine: Engine, run: str) -> Any:
    """Wait for the workflow that the wrapper starts.

    Args:
        env: The test's Temporal Service.
        engine: The engine the run goes through.
        run: The workflow's id.

    Returns:
        The workflow's result.

    Raises:
        TimeoutError: It was not started in time.
    """
    for _ in range(100):
        try:
            return await env.client.get_workflow_handle(run).result()
        except WorkflowFailureError:
            raise
        except Exception:  # noqa: BLE001 - not started yet
            await asyncio.sleep(0.05)
    raise TimeoutError(engine.output.read_text())


async def test_every_node_is_a_step(env: WorkflowEnvironment, engine: Engine) -> None:
    run = f"n8n-{uuid.uuid4().hex[:8]}"
    await asyncio.to_thread(engine.request, run, "a", "b")
    assert await result_of(env, engine, run) == {"state": "completed", "last": "b"}
    assert engine.ran() == ["trigger", "a", "b", "end after b"]


async def test_after_a_crash_finished_nodes_do_not_run_again(env: WorkflowEnvironment, engine: Engine) -> None:
    run = f"n8n-{uuid.uuid4().hex[:8]}"
    await asyncio.to_thread(engine.request, run, "a", "slow", "b")
    await engine.until("a")
    await asyncio.sleep(0.4)  # the slow node is running now
    engine.crash()
    await asyncio.to_thread(engine.start)
    assert await result_of(env, engine, run) == {"state": "completed", "last": "b"}
    assert engine.ran() == ["trigger", "a", "slow", "b", "end after b"]


async def test_a_node_is_tried_again_while_a_system_is_busy(env: WorkflowEnvironment, engine: Engine) -> None:
    run = f"n8n-{uuid.uuid4().hex[:8]}"
    await asyncio.to_thread(engine.request, run, "busy", "b")
    assert await result_of(env, engine, run) == {"state": "completed", "last": "b"}
    assert engine.ran() == ["trigger", "busy", "b", "end after b"]


async def test_a_refusal_ends_the_run_in_both(env: WorkflowEnvironment, engine: Engine) -> None:
    run = f"n8n-{uuid.uuid4().hex[:8]}"
    await asyncio.to_thread(engine.request, run, "a", "refused", "b")
    with pytest.raises(WorkflowFailureError) as failure:
        await result_of(env, engine, run)
    assert "refused: HTTP 422: no" in str(failure.value.cause)
    assert engine.ran() == ["trigger", "a"]
    assert "run failed: no" in engine.output.read_text()


async def test_a_run_can_be_left_alone(engine: Engine) -> None:
    await asyncio.to_thread(engine.request, "none", "a")
    await engine.until("end after a")
    assert "started in Temporal" not in engine.output.read_text()


async def test_an_engine_it_does_not_recognise_runs_as_usual(engine: Engine) -> None:
    engine.crash()
    await asyncio.to_thread(engine.start, "./changed.cjs")
    await asyncio.to_thread(engine.request, "some-run", "a")
    await engine.until("end after a")
    assert "not attached: Engine.runNode has no parameter" in engine.output.read_text()
