"""The one activity that carries out every operation of every product, under the operation's own name.

It knows what a retry may do, because the description says how each operation is called:

* GET, HEAD, PUT and DELETE are sent again until there is an answer.
* POST and PATCH are not, unless the workflow says how to look whether the first attempt did it (``Once``), or that
  doing it twice changes nothing.
* A refusal (4xx) is final. "Too many requests" is not: the product says when to come back, and that is when the next
  attempt is made.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import Any

import httpx
from temporalio import activity
from temporalio.common import RawValue
from temporalio.exceptions import ApplicationError

from .describe import Operation
from .products import STATE, Product, products
from .shared import Call, Once

LOSE_REPLY = STATE / "lose-reply"
"""While this file exists, the next answer to a POST is lost after the product did the work. For the demonstration."""

NOT_FINAL = (408, 425, 429)
"""Refusals that a later attempt may not get."""

PAGES, PAGE = 20, 50
"""How far back a second attempt looks, and how many things it reads at a time."""


@activity.defn(dynamic=True)
async def call_product(args: Sequence[RawValue]) -> Any:
    """Carry out the operation that the activity is named after.

    Args:
        args: One ``Call``.

    Returns:
        The answer, or the parts of it that the caller wants to keep.

    Raises:
        ApplicationError: The product refused, or nobody can tell whether an earlier attempt did it.
    """
    this = activity.info()
    call: Call = activity.payload_converter().from_payload(args[0].payload, Call)
    product, operation = await _find(this.activity_type)
    try:
        path, query = operation.request(call.arguments)
    except ValueError as error:
        raise ApplicationError(str(error), type="WrongArguments", non_retryable=True) from None
    try:
        async with product.connection() as http:
            if this.attempt > 1 and not (operation.repeatable or call.repeatable):
                done = await _done_before(product, http, operation, call.once)
                if done is not None:
                    activity.logger.info("an earlier attempt did it")
                    return _kept(done, call.keep)
            answer = await http.request(operation.method, path, params=query, json=call.body)
    except httpx.TransportError as error:  # its own history is too long for the Temporal Service
        what = f"{type(error).__name__} {error}".rstrip()
        raise ApplicationError(f"{product.name} gave no answer: {what}", type="NoAnswer") from None
    if answer.is_error:
        raise refusal(product, answer)
    if not operation.repeatable and LOSE_REPLY.exists():
        LOSE_REPLY.unlink()
        raise ConnectionError(f"{product.name} did it, but its answer was lost")
    return _kept(answer.json() if answer.content else None, call.keep)


async def _find(activity_type: str) -> tuple[Product, Operation]:
    """Look up what ``gitea.issueCreateComment`` means."""
    name, _, operation = activity_type.partition(".")
    product = products().get(name)
    found = (await product.operations()).get(operation) if product else None
    if product is None or found is None:
        raise ApplicationError(f"nothing is called {activity_type}", type="NoSuchOperation", non_retryable=True)
    return product, found


async def _done_before(
    product: Product, http: httpx.AsyncClient, wanted: Operation, once: Once | None
) -> dict[str, Any] | None:
    """Look for what an earlier attempt made.

    Args:
        product: The product.
        http: The connection to it.
        wanted: The operation that is to be done once.
        once: What to look for, and where.

    Returns:
        It, or None when there is nothing.

    Raises:
        ApplicationError: Nobody said how to look, so it is not done again.
    """
    if once is None:
        raise ApplicationError(
            f"{wanted.name} may have been done by an earlier attempt, and nothing says how to look",
            type="MayBeDone",
            non_retryable=True,
        )
    operation = (await product.operations())[once.find.partition(".")[2]]
    paged = "page" in operation.query
    for page in range(1, PAGES + 1):
        path, query = operation.request({**once.within, **({"page": page, "limit": PAGE} if paged else {})})
        answer = await http.request(operation.method, path, params=query)
        if answer.is_error:
            raise refusal(product, answer)
        listed: list[dict[str, Any]] = answer.json() or []
        for entry in listed:
            if once.mark in str(entry.get(once.part) or ""):
                return entry
        if not paged or len(listed) < PAGE:
            break
    return None


def refusal(product: Product, answer: httpx.Response) -> ApplicationError:
    """Turn a product's refusal into an error that says whether and when trying again makes sense.

    Args:
        product: The product.
        answer: Its answer.

    Returns:
        The error.
    """
    status = answer.status_code
    return ApplicationError(
        f"{product.name} answered HTTP {status}: {answer.text[:300]}",
        type=f"Http{status}",
        non_retryable=status < httpx.codes.INTERNAL_SERVER_ERROR and status not in NOT_FINAL,
        next_retry_delay=_wait(answer.headers.get("Retry-After", "")),
    )


def _wait(written: str) -> timedelta | None:
    """Read a ``Retry-After`` header: seconds, or a date."""
    if written.isdigit():
        return timedelta(seconds=int(written))
    try:
        return max(parsedate_to_datetime(written) - datetime.now(UTC), timedelta())
    except (TypeError, ValueError):
        return None


def _kept(answer: Any, keep: list[str]) -> Any:
    """Cut an answer down to the parts that are worth a place in the history."""
    if not keep:
        return answer
    if isinstance(answer, list):
        return [_kept(entry, keep) for entry in answer]
    return {name: answer[name] for name in keep if name in answer} if isinstance(answer, dict) else answer
