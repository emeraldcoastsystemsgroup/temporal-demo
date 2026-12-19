"""Conversations with the agent for the tests, the two scripted models, and a worker process that can be killed.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import uuid
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from temporalio.client import WithStartWorkflowOperation, WorkflowHandle
from temporalio.common import WorkflowIDConflictPolicy
from temporalio.testing import WorkflowEnvironment

from agent.shared import Conversation, conversation_id, post_id
from agent.start import title_memo
from agent.workflows import ConversationWorkflow, PostWorkflow
from demo import chat_store

from .model_server import ModelServer

API_KEY = "secret-key"
"""The key of the first model's server. Neither the history nor the sandbox may ever see it."""


class Models:
    """Two scripted models on servers of their own, and the settings that switch them on."""

    def __init__(self, folder: Path) -> None:
        """Start both servers and write the settings.

        Args:
            folder: Where the settings file goes.
        """
        self.model, self.other = ModelServer("scripted"), ModelServer("other")
        self.settings = folder / "models.env"
        self.settings.write_text(
            f"VLLM_URL={self.model.url}\nVLLM_MODELS={self.model.name} as Scripted\nVLLM_API_KEY={API_KEY}\n"
            f"OLLAMA_URL={self.other.url}\nOLLAMA_MODELS={self.other.name} as Other\nOLLAMA_READS=50000\n"
        )

    def close(self) -> None:
        """Stop both servers."""
        self.model.close()
        self.other.close()


class Chat:
    """One conversation, with the few things a person does in it, done the way the page does them."""

    def __init__(self, env: WorkflowEnvironment, queue: str) -> None:
        """Make a conversation that is not used yet.

        Args:
            env: The test's Temporal Service.
            queue: The agent worker's task queue.
        """
        self.client, self.queue = env.client, queue
        self.id = uuid.uuid4().hex[:10]
        self.posts = 0
        self.workflow: WorkflowHandle[Any, Any] = self.client.get_workflow_handle(conversation_id(self.id))

    @property
    def post_workflow(self) -> WorkflowHandle[PostWorkflow, Any]:
        """The workflow of the newest post."""
        return self.client.get_workflow_handle_for(PostWorkflow.run, post_id(self.id, self.posts))

    async def post(self, text: str, model: str = "") -> None:
        """Post something, without waiting for the answer: one update, which starts the conversation if need be.

        Args:
            text: What the person writes.
            model: The model that should answer. Empty for the default.
        """
        start = WithStartWorkflowOperation(
            ConversationWorkflow.run,
            Conversation(self.id),
            id=conversation_id(self.id),
            task_queue=self.queue,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
            memo=title_memo(text),
        )
        self.posts = await self.client.execute_update_with_start_workflow(
            ConversationWorkflow.post, args=[text, model], start_workflow_operation=start
        )

    async def answered(self, seconds: float = 30) -> dict[str, Any]:
        """The last line of the conversation, once the agent has answered; read the way the page reads it.

        Args:
            seconds: How long to wait.

        Returns:
            The line.
        """

        async def look() -> dict[str, Any] | None:
            """Return the last line once nothing is open in the conversation."""
            conversation = await chat_store.conversation(self.client, self.id)
            assert conversation is not None
            entry: dict[str, Any] = conversation["log"][-1]
            return None if conversation["busy"] else entry

        entry: dict[str, Any] = await until(look, seconds)
        return entry

    async def ask(self, text: str, model: str = "") -> str:
        """Post something and wait for the answer.

        Args:
            text: What the person writes.
            model: The model that should answer. Empty for the default.

        Returns:
            The answer.
        """
        await self.post(text, model)
        entry = await self.answered()
        assert entry["kind"] == "assistant", entry
        return str(entry["text"])

    async def stop(self) -> None:
        """Stop the answer that is on its way, as the page does it."""
        await self.workflow.execute_update(ConversationWorkflow.stop)

    async def steps(self) -> list[dict[str, Any]]:
        """Return what Temporal stored for the newest post."""
        return await chat_store.steps(self.client, self.id, self.posts)

    async def decide(self, choice: str) -> str:
        """Answer the question that the newest post asks a person.

        Args:
            choice: One of the options it gives.

        Returns:
            The question.
        """
        question = await until(lambda: self.post_workflow.query("awaiting"))
        await self.post_workflow.execute_update("decide", choice)
        return str(question["question"])


async def until(check: Callable[[], Awaitable[Any]], seconds: float = 30) -> Any:
    """Ask again and again until the answer is true.

    Args:
        check: What to ask.
        seconds: How long to go on.

    Returns:
        The first answer that is true.

    Raises:
        AssertionError: It did not happen in time.
    """
    for _ in range(int(seconds / 0.05)):
        try:
            if found := await check():
                return found
        except Exception:  # noqa: BLE001 - a workflow that is not there yet is not an answer either
            pass
        await asyncio.sleep(0.05)
    raise AssertionError("it never happened")


START = """import asyncio, sys
from temporalio.client import Client
from temporalio.worker import Worker
from agent import activities

async def main():
    client = await Client.connect(sys.argv[1])
    async with Worker(client, task_queue=sys.argv[2], activities=activities.ALL):
        print("ready", flush=True)
        await asyncio.Event().wait()

asyncio.run(main())
"""
"""A worker that runs only the agent's ordinary steps. The test server moves a step away from a worker that died, but
not a workflow task, so the process that is killed runs no workflows."""


class StepsWorker:
    """The agent's steps in a process of their own, which a test can kill the way a power cut would."""

    def __init__(self, env: WorkflowEnvironment, queue: str, state: Path, settings: Path) -> None:
        """Start it, with the same files and the same models as the test.

        Args:
            env: The test's Temporal Service.
            queue: The task queue.
            state: The agent's state folder.
            settings: The settings file that names the models.
        """
        environment = {**os.environ, "AGENT_STATE": str(state), "ENV_FILE": str(settings)}
        address = env.client.service_client.config.target_host
        self._process = subprocess.Popen(
            [sys.executable, "-u", "-c", START, address, queue],
            env=environment,
            cwd=Path(__file__).parent.parent,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        assert self._process.stdout is not None
        line = self._process.stdout.readline()
        assert line.strip() == "ready", line + self._process.stdout.read()

    def kill(self) -> None:
        """Kill it at once: no goodbye to Temporal, and every sandbox it started dies with it."""
        self._process.kill()
        self._process.wait()
