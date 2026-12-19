"""What n8n hands to the workflow, and what the workflow and its steps share.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from dataclasses import dataclass

TASK_QUEUE = "n8n"
"""The task queue n8n starts the workflow on. The webhook's request may name another, such as ``n8n-java``."""

WORKFLOW = "TrialRequestWorkflow"
"""The workflow's name, as n8n's HTTP Request node names it."""

MANAGER_ABOVE = 1000
"""A trial worth more than this many dollars is told to the account manager as well."""

WAIT_SECONDS = 3
"""How long the process waits after the device is reserved, as the n8n workflow did."""


@dataclass
class TrialRequest:
    """A customer's request for a trial device, as the web shop sent it to n8n's webhook.

    Attributes:
        reference: The request's id, which is also the workflow's. Each step's idempotency key begins with it,
            and n8n starts the workflow with ``USE_EXISTING``, so a request that is sent twice runs once.
        name: The customer's name.
        item: The device.
        value: The device's value in dollars.
    """

    reference: str
    name: str
    item: str = "laptop"
    value: float = 0
