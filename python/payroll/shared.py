"""What the payroll worker, its starter and the dashboard share, including the key.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from temporalio.client import Client

from blocks.codec import EncryptionCodec, encrypted_converter, load_codec
from tour.shared import connect

TASK_QUEUE = "payroll"
"""The task queue payroll runs on."""

KEY_FILE = Path(__file__).parent / "state" / "payload.key"
"""The demo's key, made on first use and kept out of the repository. PAYROLL_KEY (base64) overrides it."""


@dataclass
class PayRun:
    """The workflow's input: the kind of data nobody wants on someone else's server.

    ``employee_number`` and the rest are invented.
    """

    run_id: str
    employee: str
    employee_number: str
    bank_account: str
    gross: float
    step_seconds: float = 1.0


def codec() -> EncryptionCodec:
    """Make the codec with this application's keyring: ``PAYROLL_KEY``, ``PAYROLL_KEY_ID``, ``PAYROLL_KEY_RETIRED``."""
    return load_codec("PAYROLL_KEY", KEY_FILE)


async def connect_encrypted() -> Client:
    """Connect a client that encrypts everything it sends and decrypts everything it receives."""
    return await connect(encrypted_converter(codec()))
