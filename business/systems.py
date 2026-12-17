"""How a worker calls another system, and which failures are worth another try.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import httpx
from temporalio import activity
from temporalio.exceptions import ApplicationError

from blocks.work import heartbeats

PATIENCE = httpx.Timeout(5, connect=2)
"""How long one call may take. After that nobody knows whether the work was done; the next try finds out."""

TRY_AGAIN = {408, 425, 429, 500, 502, 503, 504}
"""Answers that say "not now". Everything else from 400 up is a decision, and asking again will not change it."""


LEDGER = f"unix:{Path(__file__).resolve().parent.parent / 'services' / 'state' / 'ledger.sock'}"
"""The finance system listens on a socket file: only a worker on its own computer can reach it."""


def location(system: str) -> str:
    """Where a system is: what ``<SYSTEM>_URL`` says, or else its name in the cluster.

    Args:
        system: The system's name, such as ``inventory``.

    Returns:
        Its base address.
    """
    return os.environ.get(f"{system.upper()}_URL", LEDGER if system == "ledger" else f"http://{system}")


def _http(system: str) -> httpx.AsyncClient:
    """Make a client for one system. An address that starts with ``unix:`` is a socket file on this computer."""
    url = location(system)
    if url.startswith("unix:"):
        transport = httpx.AsyncHTTPTransport(uds=url.removeprefix("unix:"))
        return httpx.AsyncClient(transport=transport, base_url=f"http://{system}", timeout=PATIENCE)
    return httpx.AsyncClient(base_url=url, timeout=PATIENCE)


async def call(
    system: str, method: str, path: str, body: dict[str, Any] | None = None, *, key: str = "", secret: str = ""
) -> dict[str, Any]:
    """Make one call to one system and return its answer.

    ``key`` is the request's idempotency key: a system that has seen it answers again without doing the work again.
    Left out, it names this step of this run, which is enough for retries. Payments and documents pass the business
    reference instead, so that not even a process started twice can charge twice.

    Args:
        system: The system to call.
        method: The HTTP method.
        path: The path on that system.
        body: The JSON body, if any.
        key: The idempotency key: the same key asks for the same work, which is done once.
        secret: The API key, for a system that needs one.

    Returns:
        The system's answer.
    """
    info = activity.info()
    headers = {"Idempotency-Key": key or f"{info.workflow_run_id}/{info.activity_id}"}
    if secret:
        headers["X-Api-Key"] = secret
    try:
        async with heartbeats(), _http(system) as http:
            response = await http.request(method, path, json=body, headers=headers)
    except httpx.HTTPError as error:
        problem = str(error) or type(error).__name__
        raise ApplicationError(f"{system} cannot be reached: {problem}", type="Unreachable") from None
    if response.status_code in TRY_AGAIN:
        raise ApplicationError(f"{system} answered {response.status_code}", type="Unavailable")
    answer: dict[str, Any] = response.json()
    if response.is_error:
        refusal = ApplicationError(answer["message"], type=answer["error"], non_retryable=True)
        say(f"{system} says no: {answer['message']}")
        raise refusal
    repeated = " (it had done this already)" if response.headers.get("idempotent-replay") else ""
    say(f"{system} {path}: {answer}{repeated}")
    return answer


def say(text: str) -> None:
    """One line on the worker's console, with the process and the attempt.

    Args:
        text: What to print.
    """
    info = activity.info()
    attempt = f" (attempt {info.attempt})" if info.attempt > 1 else ""
    print(f"{info.workflow_id}  {text}{attempt}", flush=True)
