"""The agent harnesses a conversation can use, and where each one's program is.

A harness is the program around the model: it builds the context, calls the model, runs the tools it asks for, and goes
round again. All of them reach their models through ``gateway.py``, so any of them can use any model.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import shutil
from dataclasses import dataclass
from pathlib import Path

from blocks.settings import setting

from .install import OPENCODE
from .shared import OPENCODE_ID


@dataclass(frozen=True)
class Harness:
    """One agent harness."""

    id: str
    label: str
    command: str
    """What people type to start it."""
    inside: str = ""
    """Where npm's package keeps the program itself, seen from the script that people start."""
    get: str = ""
    """How to install it."""

    @property
    def setting(self) -> str:
        """The name of the setting that says where its program is."""
        return f"{self.id.upper()}_PATH"

    @property
    def program(self) -> Path | None:
        """The program, or None when it is not on this computer."""
        named = setting(self.setting)
        found = named or (str(OPENCODE) if self.id == OPENCODE_ID else shutil.which(self.command))
        if not found or not Path(found).exists():
            return None
        path = Path(found).resolve()
        return next((inner for inner in path.parent.glob(self.inside)), path) if self.inside else path


HARNESSES = [
    Harness(OPENCODE_ID, "OpenCode", "opencode", get="python -m agent.install"),
    Harness(
        "codex",
        "Codex",
        "codex",
        "../node_modules/@openai/codex-linux-*/vendor/*/bin/codex",
        "npm install -g @openai/codex",
    ),
    Harness("cline", "Cline", "cline", ".cline", "npm install -g cline"),
    Harness("antigravity", "Antigravity", "agy", get="see antigravity.google/docs/install"),
]
"""Every harness this project can run."""


def installed() -> list[Harness]:
    """List the harnesses whose programs are on this computer."""
    return [harness for harness in HARNESSES if harness.program]


def find(harness_id: str) -> Harness:
    """Find a harness by its id.

    Args:
        harness_id: The harness's id. Empty for the default: ``AGENT_HARNESS``, or the one that comes with the project.

    Returns:
        The harness.

    Raises:
        LookupError: There is none of that name.
    """
    wanted = harness_id or setting("AGENT_HARNESS", OPENCODE_ID)
    found = next((harness for harness in HARNESSES if harness.id == wanted), None)
    if found is None:
        raise LookupError(f"there is no harness {wanted}")
    return found
