"""Every system the business processes use, wherever it runs: what each one holds, and the faults to switch on.

The microservices are in Kubernetes. The finance system is on this computer, with the only worker that can reach it.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio

import httpx

from blocks.kubernetes import Kubernetes, NotRunningError
from business.shared import FINANCE, GENERAL
from business.systems import location

from . import languages
from .workers import WorkerPool

TITLES = {
    "inventory": "Warehouse",
    "payments": "Payment provider",
    "shipping": "Carrier",
    "customers": "Customer records",
    "identity": "Identity provider",
    "ledger": "Finance system",
    "notices": "E-mail",
}
"""What people call each system."""

IN_CLUSTER = [name for name in TITLES if name != "ledger"]

USUAL_WORKERS = 2
"""How many general workers run when no demonstration changes it: ``replicas`` in ``k3s/workers.yaml``."""

Facts = dict[str, list[dict[str, str]]]


class Company:
    """The systems, and the state a demonstration starts from."""

    def __init__(self, pool: WorkerPool) -> None:
        """Prepare the connections to the systems. Nothing is started yet.

        Args:
            pool: The worker processes on this computer.
        """
        self.kubernetes = Kubernetes()
        self._pool = pool

    async def ready(self) -> list[str]:
        """Bring every system to its normal state. Returns what had to be done, in words."""
        pods = await self.kubernetes.pods()
        done = []
        # The worker pods are those of the language that carries out the business processes for this run.
        workers = {languages.named("general-worker"): USUAL_WORKERS, languages.named("payments-worker"): 1}
        usual = {**workers, **dict.fromkeys(IN_CLUSTER, 1)}
        for app, count in usual.items():
            mine = [pod for pod in pods if pod.app == app]
            if len(mine) != count:
                await self.kubernetes.scale(app, count)
                done.append(f"Set {app} back to {count}.")
            if len(mine) != count or not all(pod.ready for pod in mine):
                await self.kubernetes.settled(app, count)
        await asyncio.gather(*(self.fault(name, "") for name in IN_CLUSTER))
        if self._pool.ensure("ledger"):
            done.append("Started the finance system on this computer, outside the cluster.")
        if self._pool.ensure("finance"):
            done.append("Started the finance worker beside it.")
        return done

    async def fault(self, system: str, mode: str, times: int = 1_000_000) -> None:
        """Switch a fault on or off; see ``services/base.py``.

        Args:
            system: The system that fails.
            mode: The fault. An empty one switches it off.
            times: For how many requests it stays on.
        """
        await self.kubernetes.call(system, "POST", "/faults", json={"mode": mode, "times": times})

    async def facts(self, process: str) -> Facts:
        """Ask every system what it holds about one process.

        Args:
            process: The business process's id.

        Returns:
            What each system holds. One that does not answer is left out.
        """
        names = list(TITLES)
        found = await asyncio.gather(*(self._facts(name, process) for name in names))
        return {name: rows for name, rows in zip(names, found, strict=True) if rows is not None}

    async def _facts(self, system: str, process: str) -> list[dict[str, str]] | None:
        """Ask one system what it holds about one process.

        Args:
            system: The system to ask.
            process: The business process's id.

        Returns:
            What it holds, or None when it does not answer.
        """
        try:
            if system != "ledger":
                rows = await self.kubernetes.call(system, "GET", "/facts", params={"reference": process})
            else:
                transport = httpx.AsyncHTTPTransport(uds=location(system).removeprefix("unix:"))
                async with httpx.AsyncClient(transport=transport, base_url="http://ledger") as http:
                    rows = (await http.get("/facts", params={"reference": process})).raise_for_status().json()
        except (httpx.HTTPError, NotRunningError):
            return None
        return rows  # type: ignore[no-any-return]

    async def parcels(self, batch: str) -> int:
        """Count the orders of a batch that the carrier has.

        Args:
            batch: The start of the orders' ids.

        Returns:
            How many parcels there are.
        """
        return len(await self.kubernetes.call("shipping", "GET", "/facts", params={"reference": f"{batch}-*"}))

    async def request_trial(
        self, reference: str, name: str, value: int, *, covered: bool = True, queue: str = "n8n"
    ) -> None:
        """Send a request to n8n's own web address, as a web shop would.

        Args:
            reference: The request's id, which is also the workflow's.
            name: The customer's name.
            value: The order's value in dollars.
            covered: Whether n8n hands the request to Temporal, or makes the calls with its own nodes.
            queue: The task queue n8n starts the workflow on: its language's.
        """
        body = {"reference": reference, "name": name, "item": "laptop", "value": value}
        path = "/webhook/trial-request" if covered else "/webhook/trial-request-alone"
        await self.kubernetes.call("n8n", "POST", path, json=body, headers={"X-Temporal-Task-Queue": queue})

    async def documents_arrive(self, customer_id: str) -> None:
        """Send an applicant's missing documents to the identity provider.

        Args:
            customer_id: The applicant.
        """
        headers = {"Idempotency-Key": f"documents {customer_id}"}
        await self.kubernetes.call("identity", "POST", "/documents", json={"reference": customer_id}, headers=headers)


QUEUES = {"general-worker": GENERAL, "finance": FINANCE}
"""The task queue of each kind of worker the demonstrations switch off, as Python names it; see
``languages.named``."""
