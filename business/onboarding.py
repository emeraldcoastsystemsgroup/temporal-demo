"""Opening a new customer, when half of the work is waiting for somebody else.

open the record
side by side:  the identity check, whose answer comes later, with reminders while documents are missing
the sanctions list
unclear?       a person reviews it
side by side:  activate the customer, create the master record in the finance system, say welcome

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import timedelta

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from blocks.human import HumanTask
    from blocks.inbox import Inbox

    from . import activities as do
    from .shared import Application
    from .steps import step

CLEAR_MATCH = 90
"""From this match, in percent, nobody needs to look at the identity check."""


@dataclass
class OnboardingResult:
    """How an application ended: customer or declined, and why."""

    customer_id: str
    state: str
    reason: str = ""


@workflow.defn
class OnboardingWorkflow(HumanTask, Inbox):
    """One application, from the form to an active customer."""

    def __init__(self) -> None:
        """Start with nothing checked."""
        super().__init__()
        self._stage = "received"

    @workflow.run
    async def run(self, who: Application) -> OnboardingResult:
        """Check the applicant, decide, and open or close the record.

        Args:
            who: The applicant.

        Returns:
            Whether the applicant became a customer, and why.
        """
        await step("Open the customer record", do.open_customer, who.customer_id, who.name)
        self._stage = "checking"
        match, listed = await asyncio.gather(
            self._identity(who), step("Look up the sanctions list", do.on_sanctions_list, who.customer_id, who.name)
        )
        self._stage = "deciding"
        if listed:
            return await self._decline(who, "the name is on the sanctions list")
        if match is None:
            return await self._decline(who, "the documents never came")
        if match < CLEAR_MATCH and not await self._reviewed(who, match):
            return await self._decline(who, "declined in the review")

        self._stage = "opening the account"
        await asyncio.gather(
            step("Activate the customer", do.set_customer, who.customer_id, "active"),
            step("Create the finance record", do.post_document, who.customer_id, who.customer_id, "customer", 0.0),
            step("Say welcome", do.tell_customer, who.customer_id, f"Welcome, {who.name}"),
        )
        self._stage = "customer"
        return OnboardingResult(who.customer_id, "customer")

    async def _identity(self, who: Application) -> int | None:
        """Wait for the identity check's match in percent. It is None when the documents never came."""
        state = await step(
            "Start the identity check", do.start_identity_check, who.customer_id, who.name, who.documents
        )
        for reminder in range(who.reminders + 1):
            patience = timedelta(seconds=who.reminder_seconds)
            answer = await self.receive("identity", patience, f"Wait for the identity check ({state})")
            if answer:
                return int(answer.data["match"])
            if reminder < who.reminders:
                text = f"Reminder {reminder + 1}: please upload your documents"
                await step(f"Loop: reminder {reminder + 1} of {who.reminders}", do.tell_customer, who.customer_id, text)
        return None

    async def _reviewed(self, who: Application, match: int) -> bool:
        """Let a person decide about an unclear identity."""
        self._stage = "waiting for a review"
        choice = await self.ask_person(
            f"The identity check of {who.name} is a {match}% match. Accept?",
            ["accept", "decline"],
            timeout=timedelta(seconds=who.review_seconds),
            on_timeout="decline",
        )
        return choice == "accept"

    async def _decline(self, who: Application, why: str) -> OnboardingResult:
        """Close the record and say so."""
        await step("Close the customer record", do.set_customer, who.customer_id, "closed")
        await step("Tell the applicant", do.tell_customer, who.customer_id, "We cannot open an account for you")
        self._stage = "declined"
        return OnboardingResult(who.customer_id, "declined", why)

    @workflow.query
    def stage(self) -> str:
        """Where the application is now, in words."""
        return self._stage
