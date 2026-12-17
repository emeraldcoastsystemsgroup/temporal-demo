"""The microservices as the tests run them: real HTTP on this computer, each with its own database file.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import threading
import time
from pathlib import Path
from typing import Any

import httpx
import uvicorn
from fastapi import FastAPI
from temporalio.client import Client

from services import customers, identity, inventory, ledger, notices, payments, shipping, webhooks
from services.base import Service

KEY = "test-key"


class Company:
    """Every system the business processes use, started in threads."""

    def __init__(self, folder: Path) -> None:
        """Prepare every service.

        Args:
            folder: Where each of them keeps its database.
        """
        self.folder = folder
        self.urls: dict[str, str] = {}
        self._servers: list[uvicorn.Server] = []
        self._services: dict[str, Service] = {}

    def start(self, temporal: Client) -> None:
        """Serve them all, and give the workflows their addresses.

        Args:
            temporal: The connection that the webhook receiver passes messages on with.
        """
        self._serve("webhooks", webhooks.build(temporal))
        services = [module.build(self.folder) for module in (inventory, shipping, customers, identity, notices, ledger)]
        for service in [*services, payments.build(self.folder, KEY)]:
            service.seconds = 0
            service.messages_to = self.urls["webhooks"]
            self._services[service.name] = service
            self._serve(service.name, service.api)

    def _serve(self, name: str, api: FastAPI) -> None:
        """Serve one of them on a free port, in a thread of its own."""
        server = uvicorn.Server(uvicorn.Config(api, port=0, log_level="warning"))
        threading.Thread(target=server.run, daemon=True).start()
        while not server.started:
            time.sleep(0.01)
        self.urls[name] = f"http://127.0.0.1:{server.servers[0].sockets[0].getsockname()[1]}"
        self._servers.append(server)

    def stop(self) -> None:
        """Stop them all."""
        for server in self._servers:
            server.should_exit = True

    def fault(self, system: str, mode: str, times: int = 1_000_000) -> None:
        """Switch a fault on or off.

        Args:
            system: The service.
            mode: One of ``services.base.FAULTS``; an empty one switches it off.
            times: How many requests it lasts.
        """
        httpx.post(f"{self.urls[system]}/faults", json={"mode": mode, "times": times}).raise_for_status()

    def slow(self, system: str, seconds: float) -> None:
        """Make one system take its time over every request.

        Args:
            system: The service.
            seconds: How long it takes.
        """
        self._services[system].seconds = seconds

    def well(self) -> None:
        """Switch every fault off, and make every system quick again."""
        for service in self._services.values():
            service.seconds = 0
        for system in self.urls:
            if system != "webhooks":
                self.fault(system, "")

    def post(self, system: str, path: str, body: dict[str, Any], key: str = "k") -> httpx.Response:
        """Send one request to a service.

        Args:
            system: The service.
            path: The address of the operation.
            body: The request.
            key: The idempotency key. The same key means the same piece of work.

        Returns:
            The service's response.
        """
        return httpx.post(f"{self.urls[system]}{path}", json=body, headers={"Idempotency-Key": key, "X-Api-Key": KEY})

    def holds(self, system: str, process: str) -> list[tuple[str, str]]:
        """List what one system has about one process.

        Args:
            system: The service.
            process: The process's id.

        Returns:
            What each record is, and its state.
        """
        rows = httpx.get(f"{self.urls[system]}/facts", params={"reference": process}).raise_for_status().json()
        return [(row["what"], row["state"]) for row in rows]
