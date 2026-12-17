"""A codec server: lets someone who may hold the key read encrypted histories in Temporal's own Web UI.

In the Web UI press the data encoder button (top right) and set the endpoint to ``http://localhost:8400/codec``. The
browser then sends each payload here to be decrypted; the Temporal Service still never sees the key. A real one
checks who is asking first: the browser can pass the person's sign-in token along.

    POST /codec/decode     {"payloads": [...]} in protobuf JSON, returned decrypted
    POST /codec/encode     the reverse, for input typed into the Web UI

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Annotated, Any

from fastapi import APIRouter, Body, HTTPException
from google.protobuf import json_format
from temporalio.api.common.v1 import Payload, Payloads

from payroll.shared import codec

router = APIRouter(prefix="/codec")

JsonBody = Annotated[dict[str, Any], Body()]


def _convert(body: dict[str, Any], change: Callable[[Payload], Payload]) -> dict[str, Any]:
    """Apply ``change`` to every payload in a protobuf-JSON body."""
    try:
        payloads = json_format.Parse(json.dumps(body), Payloads())
        changed = Payloads(payloads=[change(payload) for payload in payloads.payloads])
    except (json_format.ParseError, ValueError) as error:
        raise HTTPException(400, f"cannot convert these payloads: {error}") from error
    return json_format.MessageToDict(changed)


@router.post("/decode")
async def decode(body: JsonBody) -> dict[str, Any]:
    """Decrypt payloads for a reader.

    Args:
        body: The encrypted payloads.

    Returns:
        The readable payloads.
    """
    return _convert(body, codec().open)


@router.post("/encode")
async def encode(body: JsonBody) -> dict[str, Any]:
    """Encrypt payloads typed by a person.

    Args:
        body: The readable payloads.

    Returns:
        The encrypted payloads.
    """
    return _convert(body, codec().seal)
