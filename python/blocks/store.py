"""A small JSON file store, safe across processes, for the pretend outside systems (bank, supplier).

Several workers may write at once, of either language; a lock keeps their writes from overwriting each other. The lock
is on a file of its own beside the data, ``<name>.lock``, and is of the kind that Java can take as well: the Java
workers' ``blocks.Store`` takes the same one.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import fcntl
import json
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

_one_thread: dict[Path, threading.Lock] = {}
"""For each file, what one thread of this program holds at a time: the file lock below is the whole program's."""

_making = threading.Lock()
"""Held while a file gets its entry in ``_one_thread``."""


@contextmanager
def locked(path: Path) -> Iterator[None]:
    """Hold a file's lock while the block runs: no other thread and no other program reads or changes the file.

    Args:
        path: The file that is read or changed. Its folder is made when it does not exist.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    with _making:
        one_thread = _one_thread.setdefault(path.resolve(), threading.Lock())
    with one_thread, open(path.with_name(f"{path.name}.lock"), "a", encoding="utf-8") as beside:
        fcntl.lockf(beside, fcntl.LOCK_EX)  # given back when the file is closed
        yield


def update[T](path: Path, change: Callable[[dict[str, Any]], T]) -> T:
    """Read the file, let ``change`` modify the data, save it, and return what ``change`` returned.

    Args:
        path: The JSON file. It is made when it does not exist.
        change: Changes the data in place.

    Returns:
        Whatever ``change`` returned.
    """
    with locked(path):
        data = _parse(path)
        result = change(data)
        path.write_text(json.dumps(data, indent=1), encoding="utf-8")
        return result


def read(path: Path) -> dict[str, Any]:
    """Read the whole file under its lock. It is empty when the file does not exist.

    Args:
        path: The JSON file.

    Returns:
        The file's data.
    """
    if not path.exists():
        return {}
    with locked(path):
        return _parse(path)


def _parse(path: Path) -> dict[str, Any]:
    """Read the file's data. A file that is not there, or is empty, has none."""
    text = path.read_text(encoding="utf-8") if path.exists() else ""
    data: dict[str, Any] = json.loads(text) if text.strip() else {}
    return data
