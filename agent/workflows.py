"""The same harness, wrapped in two ways. Both workflows store what the model was sent and what it answered.

``PostWorkflow`` looks from inside: it is one post, and every agentic turn is an activity. Temporal sees each trip
round the harness's loop, so it can retry one, time one, count them, and wait between two of them.

``ConversationWorkflow`` looks from outside: it is the whole conversation, and every post is one activity, from the
question to the response. What happens in between is the harness's own business.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.exceptions import ActivityError, ApplicationError, is_cancelled_exception

from blocks.human import HumanTask
from blocks.policy import limited_options, step_options

with workflow.unsafe.imports_passed_through():
    from . import activities
from .shared import (
    APPROVAL_SECONDS,
    MAX_TURNS,
    OUTSIDE,
    STOPPED,
    STOPPED_TEXT,
    Answer,
    Ask,
    Conversation,
    Entry,
    Outcome,
    Post,
    Reply,
    Step,
    handed_over,
)

TURN_SECONDS, POST_SECONDS = 600, 1800
"""The longest one turn, and one whole post, may take."""

STOP_SECONDS, STOP_TRIES = 10, 3
"""How long the harness gets to let go of a post that was stopped, and how often it is asked."""

KEEP_ENTRIES = 200
"""How many lines of the conversation the next run of its workflow starts with."""


class AsksPeople(HumanTask):
    """What both workflows do when a person has a say: the agent needs an agreement, or is told to stop."""

    async def until_decided(self, step: Step, work: Callable[[Step], Awaitable[Outcome]]) -> Outcome:
        """Do the work, asking a person whenever the agent must. While it waits, no worker and no model is busy.

        Args:
            step: The step to carry out.
            work: Carries the step out, as an activity.

        Returns:
            The outcome, once no question is open.
        """
        outcome = await work(step)
        while outcome.status == "asks":
            step.answers = [await self._ask(ask) for ask in outcome.asks]
            outcome = await work(step)
        return outcome

    async def _ask(self, ask: Ask) -> Answer:
        """Ask a person whether the agent may do something.

        Args:
            ask: What the agent wants to do.

        Returns:
            The person's answer. Nobody answering is a no.
        """
        choice = await self.ask_person(
            f"The agent wants to run: {ask.what}",
            options=["approve", "decline"],
            timeout=timedelta(seconds=APPROVAL_SECONDS),
            on_timeout="decline",
        )
        return Answer(ask.id, approved=choice == "approve")

    async def let_go(self, post: Post) -> None:
        """Clean up after a post that was stopped. The harness may be gone, and then there is nothing to stop.

        Args:
            post: The post that is not wanted any more.
        """
        with contextlib.suppress(ActivityError):
            await workflow.execute_activity(
                activities.stop_agent, post, **limited_options(STOP_SECONDS, STOP_TRIES, summary="Stop the agent")
            )


@workflow.defn
class PostWorkflow(AsksPeople):
    """From inside: one post. Each agentic turn is an activity."""

    def __init__(self) -> None:
        """Start before the first turn."""
        super().__init__()
        self._stage = "starting"

    @workflow.run
    async def run(self, post: Post) -> Reply:
        """Answer the post. When the workflow is cancelled, the harness is told to let go of it first.

        Args:
            post: The post being answered.

        Returns:
            The response, the number of turns and the tokens used.
        """
        try:
            return await self._until_answered(post)
        except (ActivityError, asyncio.CancelledError) as error:
            if is_cancelled_exception(error):
                await self.let_go(post)
            raise

    async def _until_answered(self, post: Post) -> Reply:
        """Go round the loop with the harness until it has answered.

        Args:
            post: The post being answered.

        Returns:
            The response, the number of turns and the tokens used.

        Raises:
            ApplicationError: The agent went round too often without an answer.
        """
        reply = Reply("", 0)
        for turn in range(1, MAX_TURNS + 1):
            self._stage = f"turn {turn}"
            outcome = await self.until_decided(Step(post, turn), self._turn)
            reply.turns = turn
            reply.text = outcome.response
            reply.tokens_in += outcome.tokens_in
            reply.tokens_out += outcome.tokens_out
            if outcome.status == "done":
                self._stage = "answered"
                return reply
        raise ApplicationError(f"stopped after {MAX_TURNS} turns without an answer", type="TooManyTurns")

    async def _turn(self, step: Step) -> Outcome:
        """Run one agentic turn as an activity.

        Args:
            step: The step to carry out.

        Returns:
            What the turn gave.
        """
        summary = f"Agentic turn {step.turn}" + (", continued" if step.answers else "")
        return await workflow.execute_activity(
            activities.agentic_turn, step, **step_options(TURN_SECONDS, summary=summary)
        )

    @workflow.query
    def stage(self) -> str:
        """Where the post is now."""
        return self._stage


@workflow.defn
class ConversationWorkflow(AsksPeople):
    """From outside: the whole conversation. Each post is an activity, from the question to the response."""

    @workflow.init
    def __init__(self, conversation: Conversation) -> None:
        """Start with what the conversation remembers.

        Args:
            conversation: The posts so far. Empty for a new conversation.
        """
        super().__init__()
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
        """Answer one post. When it fails or is stopped, that is written in the conversation, which goes on.

        Args:
            post: The post being answered.
        """
        self._stage, self._stopped = f"answering post {post.number}", False
        try:
            outcome = await self.until_decided(Step(post), self._step)
            self._log("assistant", outcome.response, post)
        except (ActivityError, asyncio.CancelledError) as error:
            if not is_cancelled_exception(error):  # this post failed; the conversation goes on
                self._log("error", str(error.__cause__ or error), post)
                return
            await self.let_go(post)
            if not self._stopped:  # not this post, but the whole conversation was cancelled
                raise
            self._log(STOPPED, STOPPED_TEXT, post)

    async def _step(self, step: Step) -> Outcome:
        """Run one post as an activity.

        Args:
            step: The step to carry out.

        Returns:
            The agent's answer, or the question it has for a person.
        """
        summary = f"Post {step.post.number}" + (", continued" if step.answers else "")
        return await workflow.execute_activity(
            activities.answer_post, step, **step_options(POST_SECONDS, summary=summary)
        )

    def _log(self, kind: str, text: str, post: Post) -> None:
        """Add a line to the conversation.

        Args:
            kind: ``user``, ``assistant``, ``error`` or ``stopped``.
            text: What was said.
            post: The post it belongs to.
        """
        self._conversation.log.append(Entry(kind, text, post.number, post.model, post.harness))

    @workflow.update
    def post(self, text: str, model: str = "", harness: str = "") -> int:
        """Accept a person's post. The response follows in ``state``.

        Args:
            text: What the person wrote.
            model: The model that should answer. Empty for the harness's default.
            harness: The harness that should answer. Empty for the one that comes with the project.

        Returns:
            The post's number.
        """
        so_far = self._conversation
        so_far.posts += 1
        missed = handed_over(so_far.log, harness)
        self._waiting = Post(so_far.chat, so_far.posts, text.strip(), OUTSIDE, model, harness, missed)
        self._log("user", self._waiting.text, self._waiting)
        return self._waiting.number

    @post.validator
    def _validate_post(self, text: str, model: str = "", harness: str = "") -> None:
        """Refuse an empty post, or one that comes while another is being answered.

        Args:
            text: What the person wrote.
            model: The model that should answer.
            harness: The harness that should answer.

        Raises:
            ValueError: The post was refused.
        """
        if not text.strip():
            raise ValueError("write something first")
        if self._waiting is not None:
            raise ValueError("the agent is still answering the last post")

    @workflow.update
    def stop(self) -> int:
        """Stop answering the newest post. The conversation goes on with the next one.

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
