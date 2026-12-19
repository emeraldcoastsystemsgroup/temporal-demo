"""The agent's loop, run by Temporal itself: a conversation, and one workflow for each post.

``ConversationWorkflow`` is the conversation. A person's post arrives by the update ``post``; the conversation starts
a child ``PostWorkflow`` for it, waits for the answer, and keeps what the model has read so far for the next post.

``PostWorkflow`` is the agentic loop: ask the model, run each tool it asks for, give it what came back, and ask again,
until it answers without a tool. Each model call is an activity and each tool is one, so the history has a record of
every step, a crash repeats only the step it cut off, and Temporal's retry policy covers a model that is down.

A tool that changes something in the order system waits for a person first (``HumanTask``), and then runs on a task
queue of its own. Nobody answering is a no, and the model is told so.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.exceptions import ApplicationError, ChildWorkflowError, is_cancelled_exception

from blocks.human import HumanTask
from blocks.policy import STEPS_QUEUE, step_options

with workflow.unsafe.imports_passed_through():
    from . import activities, toolbox
    from .actions import plain
from .shared import (
    APPROVAL_SECONDS,
    DECLINED,
    MAX_TURNS,
    STOPPED,
    STOPPED_TEXT,
    Conversation,
    Entry,
    ModelReply,
    ModelRequest,
    Post,
    Reply,
    ToolCall,
    ToolRequest,
    ToolUse,
    privileged_queue,
)

MODEL_SECONDS, TOOL_SECONDS = 300, 150
"""The longest one model call, and one tool, may take."""

KEEP_ENTRIES = 200
"""How many lines of the conversation the next run of its workflow starts with."""

LABEL_LENGTH = 80
"""How many characters of a tool's input its step's label shows."""


@workflow.defn
class PostWorkflow(HumanTask):
    """One post: the agentic loop, from the person's words to the model's answer."""

    def __init__(self) -> None:
        """Start before the first model call."""
        super().__init__()
        self._stage = "starting"

    @workflow.run
    async def run(self, post: Post) -> Reply:
        """Go round the loop until the model answers without asking for a tool.

        Args:
            post: The post, and the conversation so far.

        Returns:
            The answer, the number of model calls, the tokens, and the conversation with this post in it.

        Raises:
            ApplicationError: The model went round too often without an answer.
        """
        reply = Reply("", 0, context=post.context)
        request = ModelRequest(post.chat, post.number, 1, post.model, post.context, post.text)
        for turn in range(1, MAX_TURNS + 1):
            self._stage = f"turn {turn}: the model"
            request.turn = turn
            said: ModelReply = await workflow.execute_activity(
                activities.call_model, request, **step_options(MODEL_SECONDS, f"Agentic turn {turn}")
            )
            reply.turns, reply.text, reply.context = turn, said.text, said.context
            if said.call:
                reply.tokens_in += said.call.tokens_in
                reply.tokens_out += said.call.tokens_out
            if not said.tools:
                self._stage = "answered"
                return reply
            results = []
            for call in said.tools:
                results.append(await self._use(post, turn, call))
            request = ModelRequest(post.chat, post.number, turn + 1, post.model, said.context, "", results)
        raise ApplicationError(f"stopped after {MAX_TURNS} turns without an answer", type="TooManyTurns")

    async def _use(self, post: Post, turn: int, call: ToolCall) -> ToolUse:
        """Run one tool the model asked for. One that changes something waits for a person first.

        Args:
            post: The post.
            turn: The model call that asked for it.
            call: The call.

        Returns:
            What came back, or that the person declined.
        """
        name, shown = plain(call.name, call.arguments)
        label = f"{name}: {shown}"[:LABEL_LENGTH]
        self._stage = f"turn {turn}: {label}"
        work = ToolRequest(post.chat, call)
        if not toolbox.privileged(call):
            used: ToolUse = await workflow.execute_activity(
                activities.run_tool, work, **step_options(TOOL_SECONDS, f"Tool: {label}")
            )
            return used
        began = workflow.now().timestamp()
        choice = await self.ask_person(
            toolbox.question(call),
            options=["approve", "decline"],
            timeout=timedelta(seconds=APPROVAL_SECONDS),
            on_timeout="decline",
        )
        if choice == "approve":
            options = step_options(TOOL_SECONDS, f"Tool: {label}")
            options["task_queue"] = privileged_queue(options.get("task_queue") or workflow.info().task_queue)
            privileged = activities.BY_COMMAND[toolbox.shop_words(call)[0]]
            used = await workflow.execute_activity(privileged, work, **options)
        else:
            used = ToolUse(name, shown, DECLINED, ok=False, id=call.id)
        used.began, used.seconds = began, workflow.now().timestamp() - began
        return used

    @workflow.query
    def stage(self) -> str:
        """Where the post is now."""
        return self._stage


@workflow.defn
class ConversationWorkflow:
    """The whole conversation. Each post is a child workflow, and the conversation remembers what was said."""

    @workflow.init
    def __init__(self, conversation: Conversation) -> None:
        """Start with what the conversation remembers.

        Args:
            conversation: The posts so far. Empty for a new conversation.
        """
        self._conversation = conversation
        self._waiting: Post | None = None
        self._answering: asyncio.Task[None] | None = None
        self._stopped = False
        self._stage = "waiting for a post"

    @workflow.run
    async def run(self, conversation: Conversation) -> str:
        """Answer one post after another until nobody has written for a day.

        Args:
            conversation: The posts so far. Empty for a new conversation.

        Returns:
            How many posts were answered, in words.
        """
        idle = timedelta(seconds=conversation.idle_timeout_seconds)
        while True:
            try:
                await workflow.wait_condition(
                    lambda: self._waiting is not None, timeout=idle, timeout_summary="Wait for the next post"
                )
            except TimeoutError:
                self._stage = "ended"
                return f"ended after {self._conversation.posts} posts"
            assert self._waiting is not None
            self._answering = asyncio.create_task(self._answer(self._waiting))
            await self._answering
            self._waiting = self._answering = None
            self._stage = "waiting for a post"
            if workflow.info().is_continue_as_new_suggested():  # a long history starts afresh, with the same memory
                await workflow.wait_condition(workflow.all_handlers_finished)
                self._conversation.log = self._conversation.log[-KEEP_ENTRIES:]
                workflow.continue_as_new(self._conversation)

    async def _answer(self, post: Post) -> None:
        """Answer one post with its own workflow. When it fails or is stopped, that is written in the conversation.

        Args:
            post: The post being answered.
        """
        self._stage, self._stopped = f"answering post {post.number}", False
        # A child has a memo of its own: tell it too where this run's steps are asked for (``blocks.policy``).
        elsewhere = workflow.memo_value(STEPS_QUEUE, default=None, type_hint=str)
        try:
            reply = await workflow.execute_child_workflow(
                PostWorkflow.run,
                post,
                id=post.id,
                memo={STEPS_QUEUE: elsewhere} if elsewhere else None,
                static_summary=f"Post {post.number}",
            )
        except (ChildWorkflowError, asyncio.CancelledError) as error:
            if not is_cancelled_exception(error):  # this post failed; the conversation goes on
                self._log("error", _reason(error), post)
                return
            if not self._stopped:  # not this post, but the whole conversation was cancelled
                raise
            self._log(STOPPED, STOPPED_TEXT, post)
            return
        self._conversation.context = reply.context
        self._log("assistant", reply.text, post)

    def _log(self, kind: str, text: str, post: Post) -> None:
        """Add a line to the conversation.

        Args:
            kind: ``user``, ``assistant``, ``error`` or ``stopped``.
            text: What was said.
            post: The post it belongs to.
        """
        self._conversation.log.append(Entry(kind, text, post.number, post.model))

    @workflow.update
    def post(self, text: str, model: str = "") -> int:
        """Accept a person's post. The answer follows in ``state``.

        Args:
            text: What the person wrote.
            model: The model that should answer. Empty for the default.

        Returns:
            The post's number.
        """
        so_far = self._conversation
        so_far.posts += 1
        self._waiting = Post(so_far.chat, so_far.posts, text.strip(), model, so_far.context)
        self._log("user", self._waiting.text, self._waiting)
        return self._waiting.number

    @post.validator
    def _validate_post(self, text: str, model: str = "") -> None:
        """Refuse an empty post, or one that comes while another is being answered.

        Args:
            text: What the person wrote.
            model: The model that should answer.

        Raises:
            ValueError: The post was refused.
        """
        if not text.strip():
            raise ValueError("write something first")
        if self._waiting is not None:
            raise ValueError("the agent is still answering the last post")

    @workflow.update
    def stop(self) -> int:
        """Stop answering the newest post: its workflow is cancelled. The conversation goes on with the next one.

        Returns:
            The post's number.
        """
        assert self._answering is not None  # the validator has seen to it
        self._stopped = True
        self._answering.cancel()
        return self._conversation.posts

    @stop.validator
    def _validate_stop(self) -> None:
        """Refuse when nothing is being answered; then nothing reaches the history.

        Raises:
            ValueError: There is nothing to stop.
        """
        if self._answering is None:
            raise ValueError("no post is being answered")

    @workflow.query
    def stage(self) -> str:
        """Where the conversation is now."""
        return self._stage

    @workflow.query
    def state(self) -> dict[str, Any]:
        """Return the conversation so far, and whether an answer is on its way."""
        return {
            "posts": self._conversation.posts,
            "busy": self._waiting is not None,
            "log": [vars(entry) for entry in self._conversation.log],
        }


def _reason(error: BaseException) -> str:
    """Find the words of the failure that ended a post: the innermost cause that says something."""
    while isinstance(error.__cause__, BaseException) and str(error.__cause__):
        error = error.__cause__
    return str(error)
