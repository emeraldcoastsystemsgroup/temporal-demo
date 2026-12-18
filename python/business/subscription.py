"""A subscription: one workflow for each customer, for as long as the customer stays.

    every month:  charge the card; declined? write to the customer and try again: three tries in all
                  post the invoice
                  wait a month, or until something changes

While it runs, people change it with updates: ``change_plan``, ``change_card`` and ``cancel``. Once it is cancelled
or ending, a new plan is refused, and it ends only when every update it accepted has finished.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.exceptions import ActivityError, is_cancelled_exception

with workflow.unsafe.imports_passed_through():
    from . import activities as do
    from .shared import PLANS, Subscription
    from .steps import reason, step


@dataclass
class SubscriptionResult:
    """How a subscription ended: cancelled or suspended, the months it ran and the money collected."""

    subscription_id: str
    state: str
    months: int
    collected: float


@workflow.defn
class SubscriptionWorkflow:
    """One customer's plan, billed every month until it ends."""

    @workflow.init
    def __init__(self, subscription: Subscription) -> None:
        """Start at the first month.

        Args:
            subscription: The plan, the card and the length of a month.
        """
        self._subscription = subscription
        self._stage = "starting"
        self._cancelled = False
        self._ending = False
        self._new_card = False

    @workflow.run
    async def run(self, subscription: Subscription) -> SubscriptionResult:
        """Bill month after month.

        Args:
            subscription: The plan, the card and the length of a month.

        Returns:
            How many months were paid, and how it ended.
        """
        subscription = self._subscription  # the copy that the updates below change
        if not subscription.months:
            await step("Open the customer record", do.open_customer, subscription.subscription_id, subscription.name)
            await step(
                f"Switch the {subscription.plan} plan on",
                do.set_customer,
                subscription.subscription_id,
                subscription.plan,
            )
        while not self._cancelled:
            subscription.months += 1
            if not await self._collect():
                return await self._end()
            self._stage = f"month {subscription.months} is paid"
            month = timedelta(seconds=subscription.month_seconds)
            await self._wait(lambda: self._cancelled, month, f"Wait for month {subscription.months + 1}")
            if workflow.info().is_continue_as_new_suggested() and not self._cancelled:
                await workflow.wait_condition(workflow.all_handlers_finished)
                workflow.continue_as_new(subscription)  # years of history start afresh, with the same subscription
        return await self._end()

    async def _collect(self) -> bool:
        """Charge this month's price and post the invoice. Returns whether the money came in."""
        subscription = self._subscription
        for attempt in range(1, subscription.tries + 1):
            self._stage, self._new_card = f"charging month {subscription.months}", False
            reference, price = f"{subscription.subscription_id}/{subscription.months}", PLANS[subscription.plan]
            try:
                label = f"Loop: month {subscription.months}, charge ${price:,.2f}" + (
                    f", try {attempt}" if attempt > 1 else ""
                )
                await step(label, do.charge_card, subscription.subscription_id, reference, price, subscription.card)
            except ActivityError as error:
                if is_cancelled_exception(error):
                    raise
                self._stage = f"month {subscription.months}: the card was declined"
                text = f"Your card was declined ({reason(error)}). Please give us another one."
                await step("Ask for another card", do.tell_customer, subscription.subscription_id, text)
                if attempt < subscription.tries:
                    grace = timedelta(seconds=subscription.grace_seconds)
                    await self._wait(lambda: self._new_card or self._cancelled, grace, "Wait for another card")
                if self._cancelled:
                    return False
                continue
            subscription.collected += price
            await step("Post the invoice", do.post_document, subscription.subscription_id, reference, "invoice", price)
            return True
        return False

    async def _wait(self, until: Any, at_most: timedelta, summary: str) -> None:
        """Wait for something to happen, or for the time to pass."""
        try:
            await workflow.wait_condition(until, timeout=at_most, timeout_summary=summary)
        except TimeoutError:
            return

    async def _end(self) -> SubscriptionResult:
        """Switch the plan off and say so, once every change that was accepted has finished."""
        self._ending = True
        await workflow.wait_condition(workflow.all_handlers_finished)
        subscription = self._subscription
        state = "cancelled" if self._cancelled else "suspended"
        text = f"Your plan is {state}" + ("" if self._cancelled else ": the card was declined")
        self._stage = state
        await step("Switch the plan off", do.set_customer, subscription.subscription_id, state)
        await step("Tell the customer", do.tell_customer, subscription.subscription_id, text)
        return SubscriptionResult(subscription.subscription_id, state, subscription.months, subscription.collected)

    # ------------------------------------------------------------------------------------------------ changes

    @workflow.update
    async def change_plan(self, plan: str) -> str:
        """Move to another plan. The next month costs its price.

        Args:
            plan: The new plan's name.

        Returns:
            A confirmation for the caller.
        """
        self._subscription.plan = plan
        await step(f"Switch to the {plan} plan", do.set_customer, self._subscription.subscription_id, plan)
        return f"{plan}, ${PLANS[plan]:,.2f} from next month"

    @change_plan.validator
    def _plan_exists(self, plan: str) -> None:
        """Refuse a plan that does not exist, or any plan once the subscription ends; nothing reaches the history.

        Args:
            plan: The plan's name.

        Raises:
            ValueError: There is no such plan, or the subscription is ending.
        """
        if self._cancelled or self._ending:
            raise ValueError("the subscription is ending: its plan can no longer change")
        if plan not in PLANS:
            raise ValueError(f"there is no plan {plan!r}; choose one of {', '.join(PLANS)}")

    @workflow.update
    def change_card(self, card: str) -> str:
        """Pay with another card from now on. A declined month is tried again at once.

        Args:
            card: The new card.

        Returns:
            A confirmation for the caller.
        """
        self._subscription.card, self._new_card = card, True
        return "the new card is used from now on"

    @workflow.update
    def cancel(self) -> str:
        """End the subscription."""
        self._cancelled = True
        return "cancelled"

    @workflow.query
    def stage(self) -> str:
        """Where the subscription is now, in words."""
        return f"{self._stage}; {self._subscription.plan} plan, ${self._subscription.collected:,.2f} collected"
