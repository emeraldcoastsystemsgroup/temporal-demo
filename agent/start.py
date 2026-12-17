"""Post a message to the agent, from a terminal or from the web page.

    python -m agent.start "Write a program that prints the first ten primes, and run it"
    python -m agent.start --view outside "Are laptops in stock?"
    python -m agent.start --chat 1216101500 --number 2 "And headsets?"      the second post of a conversation
    python -m agent.start --harness codex --model gpt-oss-120b "Are laptops in stock?"

The harness (``python -m agent.harness``) and an agent worker (``python -m agent.worker``) must be running. The
``shop`` commands also need an order worker.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import asyncio
import time

from temporalio.client import Client, WithStartWorkflowOperation, WorkflowHandle
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy

from tour.shared import connect, workflow_url

from . import harnesses, models
from .history import read_post
from .shared import INSIDE, OUTSIDE, TASK_QUEUE, Conversation, Entry, Post, Reply, conversation_id, handed_over
from .workflows import ConversationWorkflow, PostWorkflow

TITLE = "title"
"""The name of the memo's one entry."""

TITLE_LENGTH = 100
"""How many characters of a post it keeps."""


def title_memo(text: str) -> dict[str, str]:
    """Make the memo of a workflow that answers people: its first words.

    Temporal returns a workflow's memo with every search result, so a list of conversations needs no other read.

    Args:
        text: What the person wrote.

    Returns:
        The memo.
    """
    return {TITLE: " ".join(text.split())[:TITLE_LENGTH]}


def new_chat() -> str:
    """Make the number of a new conversation, from the clock."""
    return time.strftime("%m%d%H%M%S")


async def post_inside(client: Client, post: Post) -> WorkflowHandle[PostWorkflow, Reply]:
    """Start a workflow for a post. The same post cannot be started twice.

    Args:
        client: The connection to Temporal.
        post: The post being answered.

    Returns:
        The started workflow's handle.
    """
    return await client.start_workflow(
        PostWorkflow.run,
        post,
        id=post.id,
        task_queue=TASK_QUEUE,
        id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
        memo=title_memo(post.text),
    )


async def post_outside(client: Client, chat: str, text: str, model: str = "", harness: str = "") -> int:
    """Send a post to its conversation's workflow, and start that workflow if it is not running.

    One atomic call, update-with-start: the conversation and its first post arrive together, or not at all. A
    conversation that has ended is not started over.

    Args:
        client: The connection to Temporal.
        chat: The conversation's id.
        text: What the person wrote.
        model: The model that should answer. Empty for the harness's default.
        harness: The harness that should answer. Empty for the one that comes with the project.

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
        ConversationWorkflow.post, args=[text, model, harness], start_workflow_operation=start
    )


async def _said_before(client: Client, chat: str, number: int) -> list[Entry]:
    """Read the earlier posts of a conversation that is seen from inside."""
    log: list[Entry] = []
    for earlier in range(1, number):
        post = await read_post(client, Post(chat, earlier, "").id, earlier)
        log.append(Entry("user", post.text, earlier, harness=post.harness))
        answer = next((step.outcome.response for step in post.activities[::-1] if step.outcome), "")
        log.append(Entry("assistant" if answer else "error", answer, earlier, harness=post.harness))
    return log


async def main() -> None:
    """Post one message and print the response."""
    parser = argparse.ArgumentParser(description="Post one message to the agent.")
    parser.add_argument("text")
    parser.add_argument("--view", choices=[INSIDE, OUTSIDE], default=INSIDE)
    parser.add_argument("--chat", default=None, help="continue this conversation")
    parser.add_argument("--number", type=int, default=1, help="from inside: which post of the conversation this is")
    parser.add_argument("--model", default="", help="a model's id; default: the chosen default")
    parser.add_argument("--harness", default="", help="opencode, codex, cline or antigravity; default: AGENT_HARNESS")
    args = parser.parse_args()
    client = await connect()
    chat, model, harness = args.chat or new_chat(), models.find(args.model).id, harnesses.find(args.harness).id
    if args.view == INSIDE:
        missed = handed_over(await _said_before(client, chat, args.number), harness)
        what = Post(chat, args.number, args.text, model=model, harness=harness, before=missed)
        post = await post_inside(client, what)
        print(f"conversation {chat}: {workflow_url(client.namespace, post.id)}")
        print((await post.result()).text)
        return
    number = await post_outside(client, chat, args.text, model, harness)
    print(f"conversation {chat}: {workflow_url(client.namespace, conversation_id(chat))}")
    conversation = client.get_workflow_handle_for(ConversationWorkflow.run, conversation_id(chat))
    while (state := await conversation.query(ConversationWorkflow.state))["busy"]:
        await asyncio.sleep(1)
    print(next(entry["text"] for entry in state["log"] if entry["post"] == number and entry["kind"] != "user"))


if __name__ == "__main__":
    asyncio.run(main())
