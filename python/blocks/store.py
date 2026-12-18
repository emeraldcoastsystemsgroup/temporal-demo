"""A small JSON file store, safe across processes, for the pretend outside systems (bank, supplier).

Several workers may write at once; an exclusive file lock keeps their writes from overwriting each other.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import fcntl
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any


def update[T](path: Path, change: Callable[[dict[str, Any]], T]) -> T:
    """Read the file, let ``change`` modify the data, save it, and return what ``change`` returned.

    Args:
        path: The JSON file. It is made when it does not exist.
        change: Changes the data in place.

    Returns:
        Whatever ``change`` returned.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a+", encoding="utf-8") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        handle.seek(0)
        text = handle.read()
        data: dict[str, Any] = json.loads(text) if text.strip() else {}
        result = change(data)
        handle.seek(0)
        handle.truncate()
        json.dump(data, handle, indent=1)
        return result


def read(path: Path) -> dict[str, Any]:
    """Read the whole file under a shared lock. It is empty when the file does not exist.

    Args:
        path: The JSON file.

    Returns:
        The file's data.
    """
    if not path.exists():
        return {}
    with open(path, encoding="utf-8") as handle:
        fcntl.flock(handle, fcntl.LOCK_SH)
        text = handle.read()
    data: dict[str, Any] = json.loads(text) if text.strip() else {}
    return data
