"""Conversations with the agent, for the tests: the same handful of actions in both views.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

from temporalio.client import WorkflowHandle
from temporalio.testing import WorkflowEnvironment

from agent.shared import INSIDE, Conversation, Entry, Post, conversation_id, handed_over
from agent.workflows import ConversationWorkflow, PostWorkflow
from demo import chat_store


class Chat:
    """One conversation in one view, with the same handful of actions in both."""

    def __init__(self, env: WorkflowEnvironment, queue: str, view: str) -> None:
        """Make a conversation that is not used yet.

        Args:
            env: The test's Temporal Service.
            queue: The worker's task queue.
            view: Where Temporal goes round the agent.
        """
        self.client, self.queue, self.view = env.client, queue, view
        self.id = uuid.uuid4().hex[:10]
        self.posts = 0
        self.workflow: WorkflowHandle[Any, Any]

    async def post(self, text: str, model: str = "", harness: str = "") -> None:
        """Post something, without waiting for the answer.

        Args:
            text: What the person writes.
            model: The model that should answer. Empty for the default.
            harness: The harness that should answer. Empty for the one that comes with the project.
        """
        so_far = await chat_store.conversation(self.client, self.view, self.id) if self.posts else None
        self.posts += 1
        if self.view == INSIDE:
            missed = handed_over([Entry(**entry) for entry in so_far["log"]] if so_far else [], harness)
            post = Post(self.id, self.posts, text, model=model, harness=harness, before=missed)
            self.workflow = await self.client.start_workflow(PostWorkflow.run, post, id=post.id, task_queue=self.queue)
            return
        if self.posts == 1:
            self.workflow = await self.client.start_workflow(
                ConversationWorkflow.run,
                Conversation(self.id),
                id=conversation_id(self.id),
                task_queue=self.queue,
            )
        assert await self.workflow.execute_update(ConversationWorkflow.post, args=[text, model, harness]) == self.posts

    async def answered(self) -> dict[str, Any]:
        """The last line of the conversation, once the agent has answered; read the way the page reads it."""

        async def look() -> dict[str, Any] | None:
            """Return the conversation once nothing is open in it."""
            conversation = await chat_store.conversation(self.client, self.view, self.id)
            assert conversation is not None
            entry: dict[str, Any] = conversation["log"][-1]
            return None if conversation["busy"] else entry

        entry: dict[str, Any] = await until(look)
        return entry

    async def ask(self, text: str, model: str = "", harness: str = "") -> str:
        """Post something and wait for the answer.

        Args:
            text: What the person writes.
            model: The model that should answer. Empty for the default.
            harness: The harness that should answer. Empty for the one that comes with the project.

        Returns:
            The answer.
        """
        await self.post(text, model, harness)
        entry = await self.answered()
        assert entry["kind"] == "assistant", entry
        return str(entry["text"])

    async def stop(self) -> None:
        """Stop the answer that is on its way, as the page does it."""
        if self.view == INSIDE:
            await self.workflow.cancel()
        else:
            await self.workflow.execute_update(ConversationWorkflow.stop)

    async def steps(self) -> list[dict[str, Any]]:
        """Return what Temporal stored for the last post."""
        return await chat_store.steps(self.client, self.workflow.id, self.posts)

    async def decide(self, choice: str) -> str:
        """Answer the agent's question.

        Args:
            choice: One of the options it gives.

        Returns:
            The question.
        """
        question = await until(lambda: self.workflow.query("awaiting"))
        await self.workflow.execute_update("decide", choice)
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
        if found := await check():
            return found
        await asyncio.sleep(0.05)
    raise AssertionError("it never happened")
