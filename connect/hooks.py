"""What a product sends when something happens: whether it really comes from there, and what it says.

Gitea and GitHub send the same headers, and sign the body with a secret that both sides know.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import hashlib
import hmac
import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

SIGNATURE, EVENT, DELIVERY = "X-Hub-Signature-256", "X-GitHub-Event", "X-GitHub-Delivery"


@dataclass(frozen=True)
class News:
    """One delivery."""

    id: str
    """The sender's number for it, the same when it is sent again."""
    event: str
    """What it is about and what happened, such as ``issues.opened``."""
    data: dict[str, Any]


def sign(secret: str, body: bytes) -> str:
    """Make the signature of a body.

    Args:
        secret: What both sides know.
        body: The body.

    Returns:
        The signature, as the header has it.
    """
    return "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


def open_news(secret: str, headers: Mapping[str, str], body: bytes) -> News:
    """Check a delivery and read it.

    Args:
        secret: What both sides know.
        headers: The request's headers.
        body: Its body, exactly as it came.

    Returns:
        What it says.

    Raises:
        PermissionError: The signature is wrong or missing, or this side has no secret.
    """
    if not secret or not hmac.compare_digest(sign(secret, body), headers.get(SIGNATURE, "")):
        raise PermissionError("the signature does not fit")
    data = json.loads(body)
    event = ".".join(filter(None, (headers.get(EVENT, ""), data.get("action"))))
    return News(headers.get(DELIVERY, ""), event, data)
