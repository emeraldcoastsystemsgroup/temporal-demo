"""Record the event histories that every later version of the workflows must still replay.

    python -m tools.record_histories            record them again from the code as it is now

A replay test that only replays a history the same code has just made proves that the code agrees with itself. What
protects running workflows is a history recorded by the code that is in production, kept in the repository, and
replayed against every new version: ``tests/test_histories.py`` does that with each file in ``tests/histories``.

Each file is named for its workflow and the project's version that recorded it, such as ``order-1.0.0.json``. Record
them when a version is released, and keep the older ones: a workflow that started on 1.0.0 may still be running.

The recordings come from the tests named ``test_record_...``, which run each workflow on the SDK's test server and
save its history when ``RECORD_HISTORIES=1``. Before a history is saved, what it says about the computer that made
it is taken out: worker identities, the host's and the user's names, and file paths.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import base64
import getpass
import json
import os
import re
import socket
import subprocess
import sys
from pathlib import Path
from typing import Any

from temporalio.client import WorkflowHistory

from tools import headers

FOLDER = headers.ROOT / "tests" / "histories"
"""Where the recorded histories are kept."""

SWITCH = "RECORD_HISTORIES"
"""The environment variable that makes the ``test_record_...`` tests save what they ran."""

IDENTITY = "worker"
"""What every worker's and client's identity becomes."""

PATHS = re.compile(r"/(?:home|tmp|Users|root|var/folders)/[^\s\"'\\]*")
"""A file path that would show whose computer this was."""


def recording() -> bool:
    """Tell whether this test run records histories."""
    return os.environ.get(SWITCH) == "1"


def file_for(name: str, version: str | None = None) -> Path:
    """Name the file of one workflow's history.

    Args:
        name: The workflow's short name, such as ``order``.
        version: The project's version. The default is the current one.

    Returns:
        The file.
    """
    return FOLDER / f"{name}-{version or headers.project()[1]}.json"


def private_words() -> list[str]:
    """List what would tell whose computer a history comes from, longest first."""
    words = {socket.gethostname(), socket.getfqdn(), getpass.getuser(), str(Path.home()), str(headers.ROOT)}
    return sorted((word for word in words if len(word) > 2), key=len, reverse=True)


def clean_text(text: str, words: list[str]) -> str:
    """Take paths and private names out of a piece of text.

    Args:
        text: The text.
        words: The names to remove.

    Returns:
        The text without them.
    """
    for word in words:
        text = re.sub(rf"(?<![\w.-]){re.escape(word)}(?![\w-])", "host", text)
    return PATHS.sub("/path", text)


def scrub(value: Any, words: list[str]) -> Any:
    """Take what identifies a computer out of a history in JSON, payloads included.

    Args:
        value: A part of the history: a dict, a list or a value.
        words: The names to remove.

    Returns:
        The same part, cleaned.
    """
    if isinstance(value, dict):
        if {"metadata", "data"} <= value.keys():
            return {**scrub_payload(value, words), "metadata": value["metadata"]}
        return {
            key: IDENTITY if key == "identity" else "" if key == "stackTrace" else scrub(item, words)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [scrub(item, words) for item in value]
    if isinstance(value, str):
        return clean_text(value, words)
    return value


def scrub_payload(payload: dict[str, Any], words: list[str]) -> dict[str, Any]:
    """Clean the JSON inside one payload. A payload that is not JSON is left as it is.

    Args:
        payload: The payload, as protobuf JSON: base64 metadata and data.
        words: The names to remove.

    Returns:
        The payload with cleaned data.
    """
    encoding = base64.b64decode(payload["metadata"].get("encoding", "")).decode(errors="replace")
    if encoding != "json/plain":
        return payload
    text = clean_text(base64.b64decode(payload["data"]).decode(), words)
    return {**payload, "data": base64.b64encode(text.encode()).decode()}


def save(name: str, history: WorkflowHistory) -> Path:
    """Save one workflow's history, cleaned, for the current version.

    Args:
        name: The workflow's short name.
        history: Its history.

    Returns:
        The file it was written to.
    """
    FOLDER.mkdir(parents=True, exist_ok=True)
    cleaned = scrub(json.loads(history.to_json()), private_words())
    target = file_for(name)
    target.write_text(json.dumps(cleaned, indent=1) + "\n", encoding="utf-8")
    return target


def recorded(name: str) -> list[WorkflowHistory]:
    """Read every recorded history of one workflow, of every version.

    Args:
        name: The workflow's short name.

    Returns:
        The histories, oldest version first.
    """
    files = sorted(FOLDER.glob(f"{name}-[0-9]*.json"))
    return [WorkflowHistory.from_json(file.stem, file.read_text(encoding="utf-8")) for file in files]


def main() -> int:
    """Run the recording tests with the switch on, and list what they wrote.

    Returns:
        The tests' exit code.
    """
    argparse.ArgumentParser(description="Record the workflow histories that later versions must replay.").parse_args()
    command = [sys.executable, "-m", "pytest", "-q", "-k", "test_record_", "-p", "no:cacheprovider"]
    finished = subprocess.run(command, cwd=headers.ROOT, env={**os.environ, SWITCH: "1"}, check=False)
    for file in sorted(FOLDER.glob(f"*-{headers.project()[1]}.json")):
        print(file.relative_to(headers.ROOT))
    return finished.returncode


if __name__ == "__main__":
    sys.exit(main())
