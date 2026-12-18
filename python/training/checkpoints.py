"""Checkpoints: each one is a file named after what is in it.

The name is a hash of the adapter and the optimizer's state. Two results follow. A step that is repeated, because its
worker was lost or its reply never arrived, writes the same file under the same name, so repeating it changes nothing.
And two runs that reach the same adapter have a checkpoint of the same name, which is how the tests compare runs.

A workflow keeps the names. The numbers stay here: a real adapter is far too large for a workflow's history.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import hashlib
import json
import os
import uuid
from dataclasses import asdict
from pathlib import Path

from . import shared
from .lora import Adapter


def folder() -> Path:
    """Say where the checkpoints are kept."""
    return shared.STATE_DIR / "checkpoints"


def save(adapter: Adapter) -> str:
    """Write a checkpoint, unless it is there already.

    The file is written under another name and then renamed, so a worker that dies while writing never leaves half a
    checkpoint under a real name.

    Args:
        adapter: The adapter and the optimizer's state.

    Returns:
        The checkpoint's name.
    """
    text = json.dumps(asdict(adapter), sort_keys=True)
    name = hashlib.sha256(text.encode()).hexdigest()[:16]
    target = folder() / f"{name}.json"
    if not target.exists():
        target.parent.mkdir(parents=True, exist_ok=True)
        unfinished = target.with_name(f"{name}.{uuid.uuid4().hex}.part")
        unfinished.write_text(text)
        os.replace(unfinished, target)
    return name


def load(name: str) -> Adapter:
    """Read a checkpoint.

    Args:
        name: The checkpoint's name, from ``save``.

    Returns:
        The adapter and the optimizer's state, exactly as they were saved.
    """
    adapter: Adapter = Adapter(**json.loads((folder() / f"{name}.json").read_text()))
    return adapter
