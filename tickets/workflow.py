"""A ticket, as code: collect the evidence, get advice, ask in the ticket, fix it, check it, and close the ticket.

It is the incident of the Live code page, with a ticket system in the place of the page. People stay where they work:
they read the ticket, and their comment is the decision.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from functools import partial
from typing import Any

from temporalio import workflow
from temporalio.exceptions import ActivityError

with workflow.unsafe.imports_passed_through():
    from blocks.human import HumanTask
    from blocks.inbox import Inbox
    from blocks.policy import limited_options, step_options
    from connect.shared import Once, use
    from live.advice import HAND_OVER, check, weigh
    from live.shared import Advice, Evidence
    from live.steps import apply_fix, ask_model, checkout_works, list_releases, read_log

    from .door import comment
    from .shared import NEEDS_PERSON, OWNER, PROJECT, ROBOT, URGENT, WAITING, Ticket
    from .sweep import find_unknown

step = partial(step_options, 60)
ask = partial(limited_options, 30, 3)

TRIES = 3
"""How many fixes are tried before a person takes over."""

USUAL = (timedelta(minutes=2), timedelta(minutes=10))
SOON = (timedelta(seconds=15), timedelta(seconds=45))
"""How long without an answer until the workflow looks for itself and reminds people, and until it gives up waiting.
The second pair is for an urgent ticket."""

CLOSED = "closed"
"""The answer of a person who closes the ticket."""


@workflow.defn
class TicketWorkflow(HumanTask, Inbox):
    """One ticket, from its opening to its end."""

    @workflow.init
    def __init__(self, ticket: Ticket) -> None:
        """Keep where the ticket is.

        Args:
            ticket: The ticket.
        """
        super().__init__()
        self._here: dict[str, Any] = {"owner": OWNER, "repo": PROJECT, "index": ticket.number}
        self._written = 0

    @workflow.run
    async def run(self, ticket: Ticket) -> str:
        """Work on the ticket until it is fixed, closed by a person, or a person takes over.

        Args:
            ticket: The ticket.

        Returns:
            How it ended, in one line.
        """
        await self._write(f"Thank you, @{ticket.by}. I am looking at the checkout now.", "Answer the ticket")
        tried: list[str] = []
        while len(tried) < TRIES:
            log, releases = await asyncio.gather(
                workflow.execute_activity(read_log, **step("Read the log")),
                workflow.execute_activity(list_releases, **step("List the releases")),
            )
            evidence = Evidence(log, releases, tried)
            try:
                said = await workflow.execute_activity(ask_model, evidence, **ask("Ask the model"))
            except ActivityError:
                said = None
            now = workflow.time()
            question, choices = weigh(said, evidence, now)
            await self._write(report(evidence, said, question, choices, now), "Put the question into the ticket")

            fix = await self._answer(question, choices)
            if fix == CLOSED:
                return "closed by a person"
            if fix == HAND_OVER:
                break
            await workflow.execute_activity(apply_fix, args=[fix, releases[0].version], **step("Apply the fix"))
            if await workflow.execute_activity(checkout_works, **step("Check production")):
                await self._write(f"Done: {fix}. Ten test orders went through. I close this ticket.", "Report the fix")
                await self._change("Close the ticket", state="closed")
                return f"fixed: {fix}"
            tried.append(fix)
            await self._write(f"Done: {fix}. It did not help. I look again.", "Report that it did not help")
        await self._label(NEEDS_PERSON)
        await self._write(f"@{OWNER}: this one needs a person. I changed nothing more.", "Hand the ticket over")
        return "handed over to a person"

    # ------------------------------------------------------------------------------------------------ the answer

    async def _answer(self, question: str, choices: list[str]) -> str:
        """Wait for a decision: a comment in the ticket, or a button on the page. Whichever comes first counts."""
        now = await use("gitea.issueGetIssue", "How urgent is it?", self._here, keep=["labels"])
        patience, limit = SOON if URGENT in [label["name"] for label in now["labels"]] else USUAL
        asking = asyncio.create_task(self.ask_person(question, choices, limit, HAND_OVER))
        listening = asyncio.create_task(self._listen(choices, patience))
        done, left = await workflow.wait([asking, listening], return_when=asyncio.FIRST_COMPLETED)
        for task in left:
            task.cancel()
        return done[0].result()

    async def _listen(self, choices: list[str], patience: timedelta) -> str:
        """Read the comments until one of them is a decision by somebody who may take it."""
        reminded = False
        while True:
            try:
                await workflow.wait_condition(
                    lambda: bool(self._messages.get("comment") or self._messages.get("closed")),
                    timeout=patience,
                    timeout_summary="look into the ticket, in case a message was lost",
                )
            except TimeoutError:
                if not await self._look() and not reminded:
                    reminded = True
                    await self._label(WAITING)
                    await self._write(f"@{OWNER}: I am still waiting for an answer.", "Remind people")
                continue
            if self._messages.get("closed"):
                return CLOSED
            said = self._messages["comment"].pop(0).data
            choice = chosen(said["text"], choices)
            if choice is None:
                await self._write(f"@{said['by']}: I need one of these: {as_list(choices)}.", "Ask for a clear answer")
            elif not await self._may_decide(said["by"]):
                await self._write(f"@{said['by']}: only somebody who may change this project decides.", "Say no")
            else:
                return choice

    async def _look(self) -> bool:
        """Read the ticket's comments, in case the ticket system could not deliver one.

        Returns:
            Whether there was one that nobody had told us about.
        """
        written = await use("gitea.issueGetComments", "Look for an answer", self._here, keep=["id", "body", "user"])
        found = [comment(one) for one in written if one["user"]["login"] != ROBOT]
        missed = [message for message in found if message.id not in self._seen]
        for message in missed:
            self.message(message)
        return bool(missed)

    async def _may_decide(self, person: str) -> bool:
        """Ask the ticket system whether this person may change the project."""
        where = {"owner": OWNER, "repo": PROJECT, "collaborator": person}
        may = await use("gitea.repoGetRepoPermissions", f"May {person} decide?", where, keep=["permission"])
        return may["permission"] in ("owner", "admin", "write")

    # ------------------------------------------------------------------------------------------------ the ticket

    async def _write(self, text: str, summary: str) -> None:
        """Write a comment, exactly once: an invisible mark in it lets a second attempt find it."""
        self._written += 1
        mark = f"<!-- {workflow.info().workflow_id}/{workflow.info().run_id[:8]}/{self._written} -->"
        once = Once(mark, "gitea.issueGetComments", self._here)
        body = {"body": f"{text}\n\n{mark}"}
        await use("gitea.issueCreateComment", summary, self._here, body=body, keep=["id"], once=once)

    async def _label(self, name: str) -> None:
        """Put a label on the ticket. Twice is the same as once."""
        summary, body = f"Label it: {name}", {"labels": [name]}
        await use("gitea.issueAddLabel", summary, self._here, body=body, keep=["name"], repeatable=True)

    async def _change(self, summary: str, **changes: str) -> None:
        """Change fields of the ticket. Twice is the same as once."""
        await use("gitea.issueEditIssue", summary, self._here, body=changes, keep=["state"], repeatable=True)


@workflow.defn
class SweepWorkflow:
    """Finds open tickets that nobody told Temporal about. A schedule runs it."""

    @workflow.run
    async def run(self) -> list[int]:
        """Look once.

        Returns:
            The tickets that had no workflow and have one now.
        """
        where = {"owner": OWNER, "repo": PROJECT, "state": "open", "type": "issues", "limit": 50}
        parts = ["number", "title", "user", "html_url"]
        listed = await use("gitea.issueListIssues", "List the open tickets", where, keep=parts)
        return await workflow.execute_activity(find_unknown, listed, **step("Start what is missing"))


# ------------------------------------------------------------------------------------------------ plain code


def chosen(text: str, choices: list[str]) -> str | None:
    """Read a decision in a comment. It is one of the choices, and nothing is guessed.

    Args:
        text: The comment. A quoted line does not count.
        choices: What can be chosen. "Yes" stands for the first one.

    Returns:
        The choice, or None when the comment does not begin with one.
    """
    own = " ".join(line for line in text.splitlines() if not line.startswith(">"))
    words = own.lower().strip(" \t/*_`.!").replace("-", " ")
    if words.split()[:1] == ["yes"]:
        return choices[0]
    return next((choice for choice in choices if words.startswith(choice)), None)


def as_list(choices: list[str]) -> str:
    """Write the choices for a comment.

    Args:
        choices: What can be chosen.

    Returns:
        The choices in bold, with commas between them.
    """
    return ", ".join(f"**{choice}**" for choice in choices)


def report(evidence: Evidence, said: Advice | None, question: str, choices: list[str], now: float) -> str:
    """Write what was found, what the model thinks of it, and the question.

    Args:
        evidence: What is known.
        said: The model's advice, or None when it gave none.
        question: What has to be decided.
        choices: What can be chosen, the recommended one first.
        now: The time, in Unix seconds.

    Returns:
        The comment, in Markdown.
    """
    running = evidence.releases[0]
    lines = [
        f"The checkout runs **{running.version}**, released by {running.by}. It wrote:",
        "",
        "```",
        *evidence.log[-6:],
        "```",
    ]
    if said:
        checks = [f"- [{'x' if one.ok else ' '}] {one.text}" for one in check(said, evidence, now)]
        lines += ["", f"A model says: {said.cause} It recommends **{said.fix}**. Checked by plain code:", "", *checks]
    return "\n".join([*lines, "", f"{question} Answer with {as_list(choices)}."])
