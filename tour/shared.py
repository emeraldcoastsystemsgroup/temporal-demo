"""Names, settings and helpers shared by the order worker, the command-line starters and the demo dashboard.

Everything that both sides of a Temporal application must agree on lives here: the task queue name, the
workflow's input type, and how to connect. A worker and a client that disagree on the task queue name never
meet: the client's work waits in a queue no worker polls.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import fcntl
from dataclasses import dataclass
from pathlib import Path

from temporalio.client import Client
from temporalio.converter import DataConverter
from temporalio.envconfig import ClientConfig

TASK_QUEUE = "orders"
"""The task queue orders are started on and workers poll. Created by the service on first use."""

APPROVAL_THRESHOLD = 1000.0
"""Orders at or above this amount (in dollars) wait for a person to approve them."""

STATE_DIR = Path(__file__).parent / "state"
"""Local files that stand in for outside systems. Not part of any workflow's state."""

LEDGER = STATE_DIR / "ledger.json"
"""The pretend bank's record of charges and refunds, keyed by order id."""

CARRIER_DOWN = STATE_DIR / "carrier-down"
"""While this file exists the pretend shipping carrier answers 503, so the shipping step fails and retries."""

ORDER_COUNTER = STATE_DIR / "next-order"
"""Holds the number of the next order id (order-1001, order-1002, ...)."""

WEB_UI = "http://localhost:8233"
"""Temporal's own Web UI for the local cluster."""

DEFAULT_ADDRESS = "localhost:7233"
"""The local cluster's frontend, used when no TEMPORAL_ADDRESS is set."""


@dataclass
class Order:
    """The workflow's input. Temporal stores it as JSON in the first event of the workflow's history.

    Attributes:
        order_id: The business key. Also used as the workflow id and as the bank's idempotency key.
        customer: Where the receipt goes.
        amount: The order total in dollars. At or above APPROVAL_THRESHOLD the order waits for approval.
        step_seconds: How long each pretend API call takes. Below 1 second the steps stay quiet (load tests).
        approval_timeout_seconds: How long to wait for a decision before cancelling the order.

    """

    order_id: str
    customer: str
    amount: float
    step_seconds: float = 5.0
    approval_timeout_seconds: int = 120


async def connect(data_converter: DataConverter | None = None) -> Client:
    """Connect a client to Temporal. ``data_converter`` replaces the default, for example to encrypt payloads.

    With no settings this reaches the local cluster (localhost:7233, namespace "default"). The same code
    reaches Temporal Cloud when TEMPORAL_ADDRESS, TEMPORAL_NAMESPACE and TEMPORAL_API_KEY are set, or a
    TEMPORAL_PROFILE in a temporal.toml file: the SDK's environment configuration reads them.

    Args:
        data_converter: Replaces the default, for example to encrypt payloads.

    Returns:
        The connection.
    """
    config = ClientConfig.load_client_connect_config()
    config.setdefault("target_host", DEFAULT_ADDRESS)
    return await Client.connect(**config, data_converter=data_converter or DataConverter.default)


def next_order_id() -> str:
    """Take the next order id from the counter file, safely across processes.

    The workflow id is the business key, so two starters must never hand out the same number.
    """
    STATE_DIR.mkdir(exist_ok=True)
    with open(ORDER_COUNTER, "a+", encoding="utf-8") as counter:
        fcntl.flock(counter, fcntl.LOCK_EX)
        counter.seek(0)
        text = counter.read().strip()
        number = int(text) if text else 1001
        counter.seek(0)
        counter.truncate()
        counter.write(str(number + 1))
    return f"order-{number}"


def workflow_url(namespace: str, workflow_id: str) -> str:
    """Return the address of the Web UI's page for one workflow.

    Args:
        namespace: The namespace the workflow is in.
        workflow_id: The workflow's id.

    Returns:
        The page's address.
    """
    return f"{WEB_UI}/namespaces/{namespace}/workflows/{workflow_id}"
