"""A partner's service that answers a few requests a second and refuses the rest, as most do.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

# No "from __future__ import annotations" here: the web framework reads the types of the functions made below.

import time
from collections import deque
from typing import Any

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel

PER_SECOND = 5
"""How many requests it answers in any second."""


class Wanted(BaseModel):
    """What somebody wants a price for."""

    reference: str


def build() -> FastAPI:
    """Make the service. It remembers everything in memory: a new process has seen nobody."""
    api = FastAPI(title="partner")
    answered: deque[float] = deque(maxlen=PER_SECOND)
    seen = {"answered": 0, "refused": 0}

    @api.post("/quotes")
    async def quote(body: Wanted) -> Any:
        """Give a price, or say when to come back."""
        now = time.monotonic()
        if len(answered) == PER_SECOND and now - answered[0] < 1:
            seen["refused"] += 1
            return JSONResponse({"error": "too many requests"}, 429, {"Retry-After": "1"})
        answered.append(now)
        seen["answered"] += 1
        return {"reference": body.reference, "price": 10.0}

    @api.get("/seen")
    async def counts() -> dict[str, int]:
        """Say how many requests were answered and refused."""
        return seen

    return api
