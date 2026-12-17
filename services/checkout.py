"""The checkout of a shop: the one service that the live release and the live incident act on.

Which version it is comes from the setting ``RELEASE``. Version 1.5 adds sales tax and reads a setting that nobody
made in production, ``TAX_RATE``. Its tests pass, because the tests have that setting.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

# No "from __future__ import annotations" here: the web framework reads the types of the functions made below.

import inspect
import os
from collections.abc import Callable, Mapping

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel

CONNECTIONS = 10
"""How many database connections the service may use at once."""

Settings = Mapping[str, str]


def total(prices: list[float], settings: Settings) -> float:
    """Add up the prices, rounded to whole cents.

    Args:
        prices: The prices in the basket.
        settings: The service's settings.

    Returns:
        The total.
    """
    return round(sum(prices), 2)


def total_with_tax(prices: list[float], settings: Settings) -> float:
    """Add up the prices and the sales tax.

    Args:
        prices: The prices in the basket.
        settings: The service's settings.

    Returns:
        The total.
    """
    return round(sum(prices) * (1 + float(settings["TAX_RATE"])), 2)


def pricing(release: str) -> Callable[[list[float], Settings], float]:
    """Find the function that a version uses to add up a basket.

    Args:
        release: The version, such as 1.5.0.

    Returns:
        The function.
    """
    major, minor = (int(part) for part in release.split(".")[:2])
    return total_with_tax if (major, minor) >= (1, 5) else total


def change(release: str) -> str:
    """Show what a version changed: the line of code that adds up a basket.

    Args:
        release: The version.

    Returns:
        The line.
    """
    return inspect.getsource(pricing(release)).strip().splitlines()[-1].strip()


class Basket(BaseModel):
    """What a customer wants to pay for."""

    prices: list[float] = [19.99, 5.0]


class Connections:
    """The service's database connections. One that is never given back is lost until the service starts again."""

    def __init__(self) -> None:
        """Start with every connection free."""
        self.in_use = 0

    def check(self) -> None:
        """Make sure that a connection is free.

        Raises:
            RuntimeError: All of them are in use.
        """
        if self.in_use >= CONNECTIONS:
            raise RuntimeError(f"connection pool exhausted, {self.in_use} of {CONNECTIONS} in use, none given back")


def build(settings: Settings | None = None) -> FastAPI:
    """Make the service.

    Args:
        settings: Its settings. The default is the process's environment.

    Returns:
        The web application.
    """
    settings = os.environ if settings is None else settings
    release = settings.get("RELEASE", "1.4.0")
    add_up, connections = pricing(release), Connections()
    api = FastAPI(title="checkout")
    print(f"INFO checkout {release} started", flush=True)

    @api.get("/healthz")
    def healthz() -> dict[str, str]:
        """Whether the process runs, for Kubernetes. It does not say whether customers can pay."""
        return {"service": "checkout", "release": release}

    @api.post("/checkout")
    def checkout(basket: Basket) -> JSONResponse:
        """Take one customer's order.

        Args:
            basket: The prices in it.

        Returns:
            The total, or a 500 with nothing but "internal error". The reason goes to the log.
        """
        try:
            connections.check()
            answer = {"total": add_up(basket.prices, settings), "currency": settings.get("CURRENCY", "USD")}
        except Exception as error:  # noqa: BLE001  any fault must be logged, and must not stop the service
            print(f"ERROR checkout failed: {type(error).__name__}: {error}", flush=True)
            return JSONResponse({"error": "internal error"}, 500)
        return JSONResponse(answer)

    @api.post("/jam")
    def jam() -> dict[str, int]:
        """Take every connection and never give one back: the fault to practise on. A restart ends it."""
        connections.in_use = CONNECTIONS
        return {"in_use": connections.in_use}

    return api
