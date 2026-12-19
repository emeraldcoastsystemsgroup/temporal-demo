"""Post a message to the agent, from a terminal or from the web page.

    python -m agent.start "Write a program that prints the first ten primes, and run it"
    python -m agent.start --chat 1216101500 "And headsets?"        the next post of a conversation
    python -m agent.start --model ollama-model "Are laptops in stock?"

An agent worker (``python -m agent.worker``) must be running; ``shop order`` and ``shop decide`` also need the
privileged one (``python -m agent.worker --privileged``), and the orders they place an order worker.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import asyncio
import time

from temporalio.client import Client, WithStartWorkflowOperation
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy

from tour.shared import connect, workflow_url

from . import models
from .shared import TASK_QUEUE, Conversation, conversation_id, post_id
from .workflows import ConversationWorkflow

TITLE = "title"
"""The name of the memo's one entry."""

TITLE_LENGTH = 100
"""How many characters of a post it keeps."""


def title_memo(text: str) -> dict[str, str]:
    """Make the memo of a conversation: its first words.

    Temporal returns a workflow's memo with every search result, so a list of conversations needs no other read.

    Args:
        text: What the person wrote first.

    Returns:
        The memo.
    """
    return {TITLE: " ".join(text.split())[:TITLE_LENGTH]}


def new_chat() -> str:
    """Make the number of a new conversation, from the clock."""
    return time.strftime("%m%d%H%M%S")


async def post(client: Client, chat: str, text: str, model: str = "") -> int:
    """Send a post to its conversation's workflow, and start that workflow if it is not running.

    One atomic call, update-with-start: the conversation and its first post arrive together, or not at all. A
    conversation that has ended is not started over.

    Args:
        client: The connection to Temporal.
        chat: The conversation's id.
        text: What the person wrote.
        model: The model that should answer. Empty for the default.

    Returns:
        The post's number.
    """
    start = WithStartWorkflowOperation(
        ConversationWorkflow.run,
        Conversation(chat),
        id=conversation_id(chat),
        task_queue=TASK_QUEUE,
        id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
        id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
        memo=title_memo(text),
    )
    return await client.execute_update_with_start_workflow(
        ConversationWorkflow.post, args=[text, model], start_workflow_operation=start
    )


async def main() -> None:
    """Post one message and print the answer."""
    parser = argparse.ArgumentParser(description="Post one message to the agent.")
    parser.add_argument("text")
    parser.add_argument("--chat", default=None, help="continue this conversation")
    parser.add_argument("--model", default="", help="a model's id; default: the chosen default")
    args = parser.parse_args()
    client = await connect()
    chat, model = args.chat or new_chat(), models.find(args.model).id
    number = await post(client, chat, args.text, model)
    print(f"conversation {chat}: {workflow_url(client.namespace, conversation_id(chat))}")
    print(f"post {number}: {workflow_url(client.namespace, post_id(chat, number))}")
    conversation = client.get_workflow_handle_for(ConversationWorkflow.run, conversation_id(chat))
    while (state := await conversation.query(ConversationWorkflow.state))["busy"]:
        await asyncio.sleep(1)
    print(next(entry["text"] for entry in state["log"] if entry["post"] == number and entry["kind"] != "user"))


if __name__ == "__main__":
    asyncio.run(main())
