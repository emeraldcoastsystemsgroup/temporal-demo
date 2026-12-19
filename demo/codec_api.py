"""A codec server: lets someone who may hold the key read encrypted histories in Temporal's own Web UI.

In the Web UI press the data encoder button (top right) and set the endpoint to ``http://localhost:8400/codec``. The
browser then sends each payload here to be decrypted; the Temporal Service still never sees the key.

Who may ask: only this computer, and Temporal's Web UI in a browser on it (``demo/app.py`` refuses the rest). With
``CODEC_TOKEN`` set, a request must also carry ``Authorization: Bearer <CODEC_TOKEN>``, as Temporal's CLI sends it with
``--codec-auth``. Temporal's Web UI passes on only its own sign-in token, so it can use this codec server then only when
it signs people in with the same tokens; in production that is the check: the person's token, from the company's
sign-in, and their right to read that namespace. What a codec does not hide: workflow ids and types, task queues,
times, and search attributes stay readable to whoever can read the namespace.

    POST /codec/decode     {"payloads": [...]} in protobuf JSON, returned decrypted
    POST /codec/encode     the reverse, for input typed into the Web UI

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import hmac
import json
from collections.abc import Callable
from typing import Annotated, Any

from fastapi import APIRouter, Body, Depends, Header, HTTPException
from google.protobuf import json_format
from temporalio.api.common.v1 import Payload, Payloads

from blocks.settings import setting
from payroll.shared import codec


def signed_in(authorization: Annotated[str | None, Header()] = None) -> None:
    """Refuse a request without the codec server's token, when one is set (``CODEC_TOKEN``).

    Args:
        authorization: The request's ``Authorization`` header.

    Raises:
        HTTPException: A token is set, and the request does not carry it.
    """
    wanted = setting("CODEC_TOKEN")
    if wanted and not hmac.compare_digest((authorization or "").encode(), f"Bearer {wanted}".encode()):
        raise HTTPException(401, "this codec server needs the header Authorization: Bearer <CODEC_TOKEN>")


router = APIRouter(prefix="/codec", dependencies=[Depends(signed_in)])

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
