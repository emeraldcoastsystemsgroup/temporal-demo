"""What the Live code page can show: an order, a release or an incident, each with its buttons and its outside world.

``LiveDesk`` does what they have in common. A story adds how a run starts, what can be switched off around it, whether
customers are served, and what is worth saying under the chart.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import httpx
from temporalio.client import Client

from agent.shared import MODEL_DOWN
from blocks.kubernetes import NotRunningError
from live.advice import check
from live.shared import PROGRAMS, STEP_SECONDS, TASK_TIMEOUT, Advice, Evidence, Program, Release
from live.shop import Shop, next_fix
from tour import shared
from tour.activities import ledger_entry
from tour.shared import Order

from .live_chart import Exchange

TAX_RELEASE = "1.5.0"
"""The version that needs a setting production does not have."""

ALARM_SECONDS = 15
"""How long a fault that was just made may take to show."""


@dataclass
class Switch:
    """Something outside the workflow that can be switched off. While its file exists, it is off."""

    name: str
    path: Path

    @property
    def is_off(self) -> bool:
        """Whether it is switched off now."""
        return self.path.exists()

    def set(self, off: bool) -> None:
        """Switch it off or on.

        Args:
            off: Whether it should be off.
        """
        if off:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.path.touch()
        else:
            self.path.unlink(missing_ok=True)


class Story:
    """One program of the page. The three below say what is special about each."""

    program: Program
    noun = ""
    """What one run is called."""
    subtitle = ""
    buttons: tuple[tuple[str, str], ...] = ()
    """What can be started: the choice and the button's text."""

    def __init__(self, client: Client) -> None:
        """Keep the connection.

        Args:
            client: The connection to Temporal.
        """
        self._client = client

    @property
    def switch(self) -> Switch:
        """What can be switched off around this program."""
        raise NotImplementedError

    async def start(self, choice: str) -> tuple[str, str]:
        """Start a run.

        Args:
            choice: Which button was pressed.

        Returns:
            The run's id, and its title for the list.
        """
        raise NotImplementedError

    async def serves(self) -> bool | None:
        """Try what a customer does.

        Returns:
            Whether it works, or None when this program has no customers or nobody can tell.
        """
        return None

    def note(self, run_id: str, failed: float) -> tuple[str, str] | None:
        """Say what the outside world knows, for the line under the chart.

        Args:
            run_id: The run.
            failed: For how many seconds customers got errors during it.

        Returns:
            Who says it and what, or None.
        """
        return None

    def advice(self, exchanges: dict[str, Exchange]) -> dict[str, Any] | None:
        """Say what a model recommended in a run, with the checks on it.

        Args:
            exchanges: What each step was given and what it answered, by its name.

        Returns:
            What it said and the checks, or None when no model was asked.
        """
        return None

    async def close(self) -> None:
        """Close the story's own connections."""

    async def _begin(self, run_id: str, title: str, *args: Any) -> tuple[str, str]:
        """Start the workflow."""
        await self._client.start_workflow(
            self.program.workflow,
            args=args,
            id=run_id,
            task_queue=self.program.queue,
            task_timeout=TASK_TIMEOUT,
            static_summary=title,
        )
        return run_id, title


def _stamp(prefix: str) -> str:
    """Make an id that nothing else has: the time to the hundredth of a second."""
    return f"{prefix}-{datetime.now():%m%d%H%M%S%f}"[:-4]


class OrderStory(Story):
    """An order, and the pretend bank and carrier around it."""

    program = PROGRAMS["order"]
    noun = "order"
    subtitle = "A workflow is ordinary code. Break anything: the order still finishes"
    buttons = (("120", "Order $120"), ("5000", "Order $5,000"))

    @property
    def switch(self) -> Switch:
        """The carrier."""
        return Switch("carrier", shared.CARRIER_DOWN)

    async def start(self, choice: str) -> tuple[str, str]:
        """Place an order.

        Args:
            choice: The order's total in dollars.

        Returns:
            The order's id, and its amount.
        """
        amount = float(choice)
        run_id = _stamp("live")
        return await self._begin(run_id, f"${amount:,.0f}", Order(run_id, "pat@example.com", amount, STEP_SECONDS))

    def note(self, run_id: str, failed: float) -> tuple[str, str] | None:
        """Say what the bank has in its books.

        Args:
            run_id: The order.
            failed: Not used: an order has no customers of its own.

        Returns:
            The bank's line, once it was asked.
        """
        entry = ledger_entry(run_id) or {}
        if not entry.get("charged"):
            return None
        requests = entry.get("requests", 1)
        asked = f"asked {requests} times, charged once" if requests > 1 else "charged once"
        refund = f"; refunded once, ${entry['refunded']:,.2f}" if entry.get("refunded") else ""
        return "Bank", f"{asked}, ${entry['charged']:,.2f}{refund}"


class _ShopStory(Story):
    """What a release and an incident have in common: the real checkout service, and the model."""

    def __init__(self, client: Client) -> None:
        """Prepare the connection to the shop as well.

        Args:
            client: The connection to Temporal.
        """
        super().__init__(client)
        self._shop = Shop()
        self._running = ""

    @property
    def switch(self) -> Switch:
        """The model."""
        return Switch("model", MODEL_DOWN)

    async def serves(self) -> bool | None:
        """Place one test order in production, and look up which version runs.

        Returns:
            Whether the order was taken, or None when Kubernetes does not answer.
        """
        try:
            failed, releases = await asyncio.gather(self._shop.failures(1), self._shop.releases())
        except (NotRunningError, httpx.HTTPError):
            return None
        self._running = releases[0].version
        return failed == 0

    def note(self, run_id: str, failed: float) -> tuple[str, str] | None:
        """Say which version runs, and how long customers got errors.

        Args:
            run_id: Not used: there is one shop.
            failed: For how many seconds customers got errors during the run.

        Returns:
            The shop's line, once the shop was seen.
        """
        if not self._running:
            return None
        served = f"customers got errors for {failed:.1f} s" if failed else "no customer got an error"
        return "Checkout", f"{self._running} runs; {served}"

    async def close(self) -> None:
        """Close the connection to the shop."""
        await self._shop.cluster.close()

    async def _healthy_start(self) -> None:
        """Make sure that the checkout works, as it would before anything happens."""
        releases = await self._shop.releases()
        while releases[0].version == TAX_RELEASE and len(releases) > 1:
            await self._shop.roll_back(TAX_RELEASE)
            releases = await self._shop.releases()
        if await self._shop.failures(1):
            await self._shop.restart(f"page/{time.time()}")


class ReleaseStory(_ShopStory):
    """A release of the checkout service."""

    program = PROGRAMS["release"]
    noun = "release"
    subtitle = "A pipeline is a workflow. Kill it halfway through a deploy: it carries on"
    buttons = (("fix", "Release a small fix"), ("tax", "Release sales tax (1.5.0)"))

    async def start(self, choice: str) -> tuple[str, str]:
        """Release the next small fix, or the version with sales tax.

        Args:
            choice: ``fix`` or ``tax``.

        Returns:
            The release's id, and its version.
        """
        await self._healthy_start()
        version = TAX_RELEASE if choice == "tax" else next_fix(await self._shop.releases())
        return await self._begin(_stamp("release"), version, version)

    def advice(self, exchanges: dict[str, Exchange]) -> dict[str, Any] | None:
        """Say what the model thinks of the change.

        Args:
            exchanges: What each step was given and what it answered, by its name.

        Returns:
            The risk and the advice, or None when the model did not answer yet.
        """
        review = exchanges.get("review_release")
        if not (review and review.answer):
            return None
        return {"says": f"{review.answer['risk']} risk", "why": review.answer["advice"], "checks": []}


class IncidentStory(_ShopStory):
    """An incident of the checkout service."""

    program = PROGRAMS["incident"]
    noun = "incident"
    subtitle = "Fixed steps, a model that only advises, and a person who decides"
    buttons = (("release", "Ship a bad release by hand"), ("jam", "Jam the database connections"))

    async def start(self, choice: str) -> tuple[str, str]:
        """Break the checkout, and open an incident once customers get errors, as a monitoring system would.

        Args:
            choice: ``release`` or ``jam``: what goes wrong.

        Returns:
            The incident's id and its title.

        Raises:
            TimeoutError: The fault did not show.
        """
        await self._healthy_start()
        if choice == "release":
            await self._shop.release(TAX_RELEASE, "a person, by hand")
        else:
            await self._shop.jam()
        deadline = time.monotonic() + ALARM_SECONDS
        while not await self._shop.failures(1):
            if time.monotonic() > deadline:
                raise TimeoutError("the checkout still works: press the button again")
            await asyncio.sleep(0.3)
        return await self._begin(_stamp("incident"), "bad release" if choice == "release" else "jammed")

    def advice(self, exchanges: dict[str, Exchange]) -> dict[str, Any] | None:
        """Say what the model recommends, and which checks that passed.

        Args:
            exchanges: What each step was given and what it answered, by its name.

        Returns:
            The fix, its cause and the checks, or None when the model did not answer yet.
        """
        asked = exchanges.get("ask_model")
        if not (asked and asked.answer):
            return None
        shown = asked.given[0]
        evidence = Evidence(shown["log"], [Release(**one) for one in shown["releases"]], shown["tried"])
        checks = check(Advice(**asked.answer), evidence, asked.at)
        return {
            "says": asked.answer["fix"],
            "why": asked.answer["cause"],
            "checks": [asdict(one) for one in checks],
        }


STORIES: tuple[type[Story], ...] = (OrderStory, ReleaseStory, IncidentStory)
"""The page's tabs, in order."""
