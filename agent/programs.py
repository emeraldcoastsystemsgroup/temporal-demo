"""The harnesses that are command line programs: how to start each one, and how to read what it says.

Each starts once for every post, in its own sandbox, and ends when it has answered. It keeps the conversation in its
home folder, and goes on with it when it is started with the conversation's id. Cline does that only on its own screen,
so it starts afresh each time and gets the earlier posts as text (``shared.FORGETFUL``). The settings are written
before each start, and lead every model call to ``gateway.py``.

Each one's own tools stay its own. ``offers`` names the ones that work in here: without a network, without a person
who answers questions in the middle of a turn, and without helpers whose model calls nobody would see.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import Any, override

from .models import Model
from .sandbox import RULES

PATIENCE_MS = 7 * 24 * 3600 * 1000
"""How long a harness waits for a model, in milliseconds. A call may be held for as long as no worker is running."""

TRIES = 4
"""From outside, how often a harness tries again when the model does not answer. From inside Temporal does that."""

READS = 128_000
"""How much a model is taken to read when its server does not say."""


@dataclass(frozen=True)
class Job:
    """One start of a harness."""

    prompt: str
    model: Model
    address: str
    """Where it finds its models: the gateway's address for this conversation."""
    folder: str
    """The workspace, as the sandbox sees it."""
    thread: str = ""
    """The harness's own id for the conversation, once it has one."""
    held: bool = False
    """Whether Temporal holds each model call, and tries again when one fails (from inside)."""


@dataclass(frozen=True)
class Launch:
    """What it takes to start a harness."""

    arguments: list[str]
    files: dict[str, str] = field(default_factory=dict)
    """Files to write into its home first, by name."""
    variables: dict[str, str] = field(default_factory=dict)
    typed: str = ""
    """What it reads from its standard input."""


class Program:
    """What the harnesses that are programs have in common."""

    offers: frozenset[str] = frozenset()
    """The names of the tools that the model may use."""

    def launch(self, job: Job) -> Launch:
        """Say how to start it.

        Args:
            job: The post, the model and the conversation.

        Returns:
            Its arguments and its settings.
        """
        raise NotImplementedError

    def thread(self, event: dict[str, Any]) -> str:
        """Find the harness's id for the conversation in a line it writes.

        Args:
            event: The line, which is JSON.

        Returns:
            The id, or nothing when the line is about something else.
        """
        return ""

    def trouble(self, event: dict[str, Any]) -> str:
        """Find out from a line it writes why it could not finish.

        Args:
            event: The line, which is JSON.

        Returns:
            The reason, or nothing when the line is about something else.
        """
        raise NotImplementedError

    def result(self, text: str) -> tuple[str, bool]:
        """Take a tool's output out of the wrapping that the model gets it in.

        Args:
            text: What the model is told.

        Returns:
            The output, and whether the tool worked. A command that ran worked, whatever its exit code.
        """
        return text, True


class Codex(Program):
    """Codex: ``codex exec``, with its settings in ``config.toml``."""

    offers = frozenset({"exec_command", "write_stdin"})

    @override
    def launch(self, job: Job) -> Launch:
        """Say how to start it. It reads the prompt from its standard input."""
        tries = 0 if job.held else TRIES
        config = f"""model = {json.dumps(job.model.id)}
model_provider = "gateway"
model_context_window = {job.model.reads or READS}
approval_policy = "never"
sandbox_mode = "danger-full-access" # the sandbox around it is ours
web_search = "disabled"
check_for_update_on_startup = false

[model_providers.gateway]
name = "Gateway"
base_url = "{job.address}/v1"
wire_api = "responses"
request_max_retries = 0
stream_max_retries = {tries}
stream_idle_timeout_ms = {PATIENCE_MS}

[features]
goals = false
plugins = false

[agents]
enabled = false

[skills.bundled]
enabled = false

[analytics]
enabled = false
"""
        words = ["exec", "--json", "--skip-git-repo-check", *(["resume", job.thread] if job.thread else []), "-"]
        files = {".codex/config.toml": config, ".codex/AGENTS.md": RULES.read_text(encoding="utf-8")}
        return Launch(words, files, typed=job.prompt)

    @override
    def thread(self, event: dict[str, Any]) -> str:
        """Find the conversation's id in its first line."""
        return str(event.get("thread_id", "")) if event.get("type") == "thread.started" else ""

    @override
    def trouble(self, event: dict[str, Any]) -> str:
        """Find the reason in the line about the turn that failed."""
        return str((event.get("error") or {}).get("message", "")) if event.get("type") == "turn.failed" else ""

    @override
    def result(self, text: str) -> tuple[str, bool]:
        """Leave out what it says about the process before its output."""
        head, output, rest = text.partition("Output:\n")
        return (rest if output else head), True


class Cline(Program):
    """Cline: ``cline --json``, with its settings in ``providers.json``."""

    offers = frozenset({"read_files", "search_codebase", "run_commands", "editor"})
    PROVIDER = "openai-compatible"

    @override
    def launch(self, job: Job) -> Launch:
        """Say how to start it. The prompt is its last argument. A single word would be a command, so a line ends it."""
        server = {"provider": self.PROVIDER, "apiKey": "none", "model": job.model.id, "baseUrl": f"{job.address}/v1"}
        entry = {"settings": server, "updatedAt": "2026-01-01T00:00:00.000Z", "tokenSource": "manual"}
        providers = {"version": 1, "lastUsedProvider": self.PROVIDER, "modes": {}, "providers": {self.PROVIDER: entry}}
        words = ["--json", "-c", job.folder, "-P", self.PROVIDER, "-m", job.model.id]
        words += ["--retries", "1" if job.held else str(TRIES), "--compaction", "off"]
        files = {
            ".cline/data/settings/providers.json": json.dumps(providers),
            ".agents/AGENTS.md": RULES.read_text(encoding="utf-8"),
        }
        return Launch([*words, "--", f"{job.prompt}\n"], files)

    @override
    def trouble(self, event: dict[str, Any]) -> str:
        """Find the reason in the line about its result."""
        if event.get("type") == "run_result" and event.get("finishReason") == "error":
            return str(event.get("text", "")) or "it gave no reason"
        return ""

    @override
    def result(self, text: str) -> tuple[str, bool]:
        """Read its JSON: one entry for each command or file, with the output and whether it worked."""
        try:
            entries = json.loads(text)
        except ValueError:
            return text, True
        if not isinstance(entries, list) or not all(isinstance(entry, dict) for entry in entries):
            return text, True
        output = "\n".join(str(entry.get("result") or entry.get("error") or "") for entry in entries)
        return output, True


class Antigravity(Program):
    """Antigravity: ``agy -p``, with a model of its own making that leads to the gateway."""

    offers = frozenset({"read_file", "run_command", "manage_task", "write_file", "edit_file"})
    MODEL = "gateway"

    @override
    def launch(self, job: Job) -> Launch:
        """Say how to start it. It speaks Google's API, so it is told that the gateway is Google's."""
        custom = {"modelName": f"gemini-api://{self.MODEL}", "label": "Gateway"}
        settings = {"modelProvider": "gemini", "customModelsConfig": {"customModels": {self.MODEL: custom}}}
        words = ["-p", job.prompt, "--output-format", "stream-json", "--model", self.MODEL]
        words += ["--dangerously-skip-permissions", *(["--conversation", job.thread] if job.thread else [])]
        files = {
            ".gemini/antigravity-cli/settings.json": json.dumps(settings),
            ".gemini/GEMINI.md": RULES.read_text(encoding="utf-8"),
        }
        return Launch(words, files, {"GEMINI_API_KEY": "none", "GOOGLE_GEMINI_BASE_URL": job.address})

    @override
    def thread(self, event: dict[str, Any]) -> str:
        """Find the conversation's id in its first line."""
        return str(event.get("conversation_id", "")) if event.get("event") == "init" else ""

    @override
    def trouble(self, event: dict[str, Any]) -> str:
        """Find the reason in the line about its result."""
        result = event.get("result") or {}
        return str(result.get("error") or result["status"]) if result.get("status", "SUCCESS") != "SUCCESS" else ""

    @override
    def result(self, text: str) -> tuple[str, bool]:
        """Leave out what it says about the command before its output."""
        found = re.search(r"^Command output:\n", text, re.MULTILINE)
        return (text[found.end() :] if found else text), True


PROGRAMS: dict[str, Program] = {"codex": Codex(), "cline": Cline(), "antigravity": Antigravity()}
"""How to use each harness that is a program, by the harness's id."""
