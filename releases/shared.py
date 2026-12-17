"""What the versions, the worker, the release steps and the dashboard share.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from dataclasses import dataclass

TASK_QUEUE = "invoices"
"""The task queue invoices run on. Both versions' workers poll it."""

DEPLOYMENT = "invoices"
"""The deployment whose versions these are. The service routes each invoice by deployment and build."""

BUILDS = ("v1", "v2")
"""The versions, oldest first. In a pipeline the build id would be the image tag or commit."""


@dataclass
class Invoice:
    """The workflow's input.

    Attributes:
        invoice_id: The business key, also used as the workflow id.
        amount: The total in dollars.
        terms_seconds: How long the customer has to pay. Thirty days in life, seconds here.
        step_seconds: How long each pretend call takes.

    """

    invoice_id: str
    amount: float
    terms_seconds: float = 20.0
    step_seconds: float = 1.0
