"""One workflow for each piece of work. What makes it fair is how it is started, not what it does.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from datetime import timedelta

from temporalio import activity, workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError

with workflow.unsafe.imports_passed_through():
    import httpx

    from blocks.policy import STEPS_QUEUE
    from blocks.settings import ROOT

    from .shared import JOB_SECONDS, PARTNER, Job, Quote

TWICE_A_SECOND = RetryPolicy(initial_interval=timedelta(seconds=0.5), backoff_coefficient=1.0)


def _steps_queue() -> str | None:
    """Read from the run's memo which task queue its step is asked for on: see ``blocks.policy.STEPS_QUEUE``.

    Returns:
        The task queue, or None when the memo names none: then the step is asked for on the run's own.
    """
    return workflow.memo_value(STEPS_QUEUE, default=None, type_hint=str)


@activity.defn
async def do_job(job: Job) -> str:
    """Do one job.

    Args:
        job: The job.

    Returns:
        Whose job was done.
    """
    await asyncio.sleep(JOB_SECONDS)
    return f"{job.customer} {job.number}"


@activity.defn
async def ask_partner(quote: Quote) -> float:
    """Ask the partner for a price.

    Args:
        quote: What to ask for.

    Returns:
        The price.

    Raises:
        ApplicationError: The partner has too many requests. Its answer says when to come back.
    """
    async with httpx.AsyncClient(transport=httpx.AsyncHTTPTransport(uds=str(ROOT / PARTNER))) as http:
        answer = await http.post("http://partner/quotes", json={"reference": f"{quote.batch}-{quote.number}"})
    if answer.status_code == httpx.codes.TOO_MANY_REQUESTS:
        wait = timedelta(seconds=float(answer.headers["Retry-After"]))
        raise ApplicationError("the partner has too many requests", type="TooMany", next_retry_delay=wait)
    return float(answer.raise_for_status().json()["price"])


@workflow.defn
class JobWorkflow:
    """One job of one customer."""

    @workflow.run
    async def run(self, job: Job) -> str:
        """Do it.

        Args:
            job: The job.

        Returns:
            Whose job was done.
        """
        return await workflow.execute_activity(
            do_job,
            job,
            start_to_close_timeout=timedelta(seconds=10),
            summary=f"A job for {job.customer}",
            task_queue=_steps_queue(),
        )


@workflow.defn
class QuoteWorkflow:
    """One price."""

    @workflow.run
    async def run(self, quote: Quote) -> float:
        """Ask until there is an answer.

        Args:
            quote: What to ask for.

        Returns:
            The price.
        """
        return await workflow.execute_activity(
            ask_partner,
            quote,
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=TWICE_A_SECOND,
            summary="Ask the partner for a price",
            task_queue=_steps_queue(),
        )
