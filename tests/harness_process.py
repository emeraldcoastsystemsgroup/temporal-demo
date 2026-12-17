"""The agent harness as a process the tests can start and crash, with its files in a temporary folder.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from agent import sandbox
from agent.install import OPENCODE

from .model_server import ModelServer

API_KEY = "secret-key"
"""The key of the first model's server. The agent must never see it."""


def missing() -> str:
    """Say what this computer lacks for the tests that run the real harness, or nothing.

    Returns:
        The reason to skip them, or an empty text.
    """
    if not OPENCODE.exists():
        return "needs the harness: python -m agent.install"
    return sandbox.problem()


START = "import asyncio, agent.harness; asyncio.run(agent.harness.main())"
"""The same as ``-m agent.harness``. A demonstration that runs at the same time would take that for its own harness."""


class HarnessProcess:
    """``python -m agent.harness``, pointed at two scripted models and at the test server."""

    def __init__(self, folder: Path, model: ModelServer, other: ModelServer, temporal: str) -> None:
        """Choose its files, its models and its Temporal Service."""
        self.model, self.other = model, other
        self.settings = folder / "settings.env"
        self.settings.write_text(
            f"VLLM_URL={model.url}\nVLLM_MODELS={model.name} as Scripted\nVLLM_API_KEY={API_KEY}\n"
            f"OLLAMA_URL={other.url}\nOLLAMA_MODELS={other.name} as Other\nOLLAMA_READS=50000\n"
        )
        self.socket = folder / "run" / "harness.sock"
        self.runner = folder / "runner.sock"
        self.work = folder / "work"
        self.log = folder / "harness.log"
        self._environment = {
            **os.environ,
            "AGENT_STATE": str(folder),
            "ENV_FILE": str(self.settings),
            "TEMPORAL_ADDRESS": temporal,
        }
        self._process: subprocess.Popen[bytes] | None = None

    def start(self) -> None:
        """Start it. The ``harness`` fixture waits until it answers."""
        with self.log.open("ab") as log:
            self._process = subprocess.Popen(
                [sys.executable, "-u", "-c", START],
                env=self._environment,
                cwd=Path(__file__).parent.parent,
                stdout=log,
                stderr=subprocess.STDOUT,
            )

    def crash(self) -> None:
        """Kill it, with everything in its sandbox."""
        assert self._process is not None
        self._process.kill()
        self._process.wait()
