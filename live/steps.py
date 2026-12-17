"""The activities of a release and an incident: each one thing done to, or asked about, the shop's checkout.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import contextlib
import time
from collections.abc import AsyncIterator, Callable
from typing import Any

import httpx
from temporalio import activity
from temporalio.exceptions import ApplicationError

from blocks.work import heartbeats, pause
from services import checkout

from . import advice
from .shared import Advice, Evidence, Release, Review
from .shop import Shop

LEAST_SECONDS = 2.5
"""A step takes at least this long, so that people can follow it and press a button in the middle of it."""

TEST_SETTINGS = {"CURRENCY": "USD", "TAX_RATE": "0.07"}
"""What the tests run with. TAX_RATE is here, and not in production: the oldest story there is."""

TEST_ORDERS = 10
"""How many test orders decide whether the checkout works."""


@contextlib.asynccontextmanager
async def unhurried() -> AsyncIterator[None]:
    """Heartbeat while the block runs, and stretch it to ``LEAST_SECONDS`` when it was quicker."""
    began = time.monotonic()
    async with heartbeats():
        yield
    await pause(max(0.0, LEAST_SECONDS - (time.monotonic() - began)))


# ------------------------------------------------------------------------------------------------ a release


@activity.defn
async def run_tests(version: str) -> str:
    """Start the new version with the test settings, and try it.

    A test that fails is an answer, not an outage: trying again gives the same answer, so the release stops.

    Args:
        version: The version to test.

    Returns:
        What was checked.

    Raises:
        ApplicationError: A test failed. It is not tried again.
    """
    async with unhurried():
        try:
            service = httpx.ASGITransport(app=checkout.build({**TEST_SETTINGS, "RELEASE": version}))
            async with httpx.AsyncClient(transport=service, base_url="http://test") as http:
                assert (await http.get("/healthz")).json()["release"] == version, "it runs another version"
                answer = await http.post("/checkout", json={"prices": [10.0, 5.0]})
                assert answer.status_code == 200, answer.text
                assert answer.json()["total"] >= 15.0, answer.text
        except (AssertionError, ValueError) as failed:
            raise ApplicationError(f"a test failed: {failed}", type="TestFailed", non_retryable=True) from None
    return "2 tests passed"


@activity.defn
async def review_release(version: str) -> Review:
    """Ask the model to compare the change with production's settings.

    Args:
        version: The version to review.

    Returns:
        The risk, and one sentence of advice.
    """
    async with unhurried(), Shop() as shop:
        change = advice.as_change(version, checkout.change(version), await shop.settings())
        return Review(**await advice.ask(advice.REVIEW_PROMPT, change, advice.REVIEW_SHAPE))


@activity.defn
async def deploy(version: str) -> str:
    """Run this version in production.

    Args:
        version: The version.

    Returns:
        What runs now.
    """
    async with unhurried(), Shop() as shop:
        await shop.release(version, "the pipeline")
    return f"{version} runs"


@activity.defn
async def roll_back(version: str) -> str:
    """Take this version back, and run the one before it.

    Args:
        version: The version to take back.

    Returns:
        The version that runs now.
    """
    async with unhurried(), Shop() as shop:
        return await shop.roll_back(version)


# ------------------------------------------------------------------------------------------------ an incident


@activity.defn
async def read_log() -> list[str]:
    """Place a few test orders, and read what the service wrote about them.

    Returns:
        Every different line once, with how often it came.
    """
    async with unhurried(), Shop() as shop:
        await shop.failures(3)
        return await shop.log()


@activity.defn
async def list_releases() -> list[Release]:
    """List what was released, when, and by whom.

    Returns:
        The releases, newest first. The first one runs now.
    """
    async with unhurried(), Shop() as shop:
        return await shop.releases()


@activity.defn
async def ask_model(evidence: Evidence) -> Advice:
    """Ask the model what to do about the incident.

    Args:
        evidence: What is known.

    Returns:
        The likely cause, the line that shows it, and one of the fixes that exist.
    """
    async with unhurried():
        text = advice.as_text(evidence, time.time())
        return Advice(**await advice.ask(advice.INCIDENT_PROMPT, text, advice.ADVICE_SHAPE))


@activity.defn
async def apply_fix(fix: str, version: str) -> str:
    """Carry out one of the fixes that exist.

    Args:
        fix: The fix that a person chose.
        version: The version that ran when the evidence was collected.

    Returns:
        What was done.

    Raises:
        ApplicationError: There is no such fix. Asking again would not make one.
    """
    async with unhurried(), Shop() as shop:
        if fix == advice.ROLL_BACK:
            return f"rolled back to {await shop.roll_back(version)}"
        if fix == advice.RESTART:
            this = activity.info()
            await shop.restart(f"{this.workflow_run_id}/{this.activity_id}")  # tried again, it is the same restart
            return "restarted"
    raise ApplicationError(f"there is no fix {fix!r}", type="NoSuchFix", non_retryable=True)


# ------------------------------------------------------------------------------------------------ both


@activity.defn
async def checkout_works() -> bool:
    """Place test orders in production, and see whether every one of them is answered.

    Returns:
        True when none fails.
    """
    async with unhurried(), Shop() as shop:
        return await shop.failures(TEST_ORDERS) == 0


ALL: list[Callable[..., Any]] = [
    run_tests,
    review_release,
    deploy,
    roll_back,
    read_log,
    list_releases,
    ask_model,
    apply_fix,
    checkout_works,
]
"""Every activity, for the worker."""
