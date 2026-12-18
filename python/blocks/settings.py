"""The application's settings: the ``.env`` file in the project's folder.

A variable of the environment wins over the file, so one run can be different: ``AGENT_HARNESS=codex python -m demo``.
The file is read again when it changes. Its values are not put in the environment: every program this application
starts would inherit the keys, and only the gateway needs them.

``.env`` is not in the repository. ``.env.example`` is, and says what each setting does; ``python -m tools.make_env``
fills one in from keys you already have.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import dotenv_values, set_key

ROOT = Path(__file__).resolve().parent.parent
if ROOT.name == "python":
    # The repository keeps this package in python/. The image for Kubernetes has it at the top (k3s/Dockerfile).
    ROOT = ROOT.parent

_read: dict[tuple[Path, int], dict[str, str]] = {}
"""The file's values, by its path and the time it was saved. Only the newest is kept."""


def env_file() -> Path:
    """Find the settings file. ``ENV_FILE`` names another one."""
    return Path(os.environ.get("ENV_FILE") or ROOT / ".env")


def setting(name: str, default: str = "") -> str:
    """Read one setting.

    Args:
        name: Its name.
        default: What it is when nobody has set it.

    Returns:
        The environment's value, else the file's, else the default.
    """
    return os.environ.get(name) or _values().get(name) or default


def listed(name: str) -> list[str]:
    """Read a setting that holds several values, with commas between them.

    Args:
        name: Its name.

    Returns:
        The values, without the spaces around them.
    """
    return [entry.strip() for entry in setting(name).split(",") if entry.strip()]


def save(values: dict[str, str]) -> None:
    """Write settings into the file. Its other lines and its comments stay, and only this computer's user may read it.

    Args:
        values: The new values, by the setting's name.
    """
    path = env_file()
    path.touch(mode=0o600)
    for name, value in values.items():
        set_key(path, name, value, quote_mode="auto")
    path.chmod(0o600)


def _values() -> dict[str, str]:
    """Read the file, if it has changed since the last time."""
    path = env_file()
    try:
        version = path, path.stat().st_mtime_ns
    except OSError:
        return {}
    if version not in _read:
        _read.clear()
        _read[version] = {name: value or "" for name, value in dotenv_values(path, interpolate=False).items()}
    return _read[version]
