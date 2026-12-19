"""Start, crash, drain and scale real worker processes, and collect what they print.

Workers are ordinary operating-system processes (``python -m tour.worker``), exactly as in production where
each would be a container or a service. The dashboard starts its own, and also finds workers started by hand
in a terminal, so it can crash or stop those too. Their console output is shown only for the ones it started.

A kind of worker may be written in more than one language (``languages.py``): ``python -m tour.worker`` and
``java … tour.Worker`` are both order workers. Each worker here knows its language, and what starts, counts or stops
workers of a kind does so for one language: the one named, else the one the request or the run chose.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import collections
import os
import signal
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, replace
from pathlib import Path

from agent.models import needs_library
from blocks.settings import setting

from . import languages

PROJECT_ROOT = Path(__file__).resolve().parent.parent

COMMANDS = {
    "orders": ["tour.worker"],
    "purchases": ["purchase.worker"],
    "pipeline": ["pipeline.worker"],
    "agent": ["agent.worker"],
    "harness": ["agent.harness"],
    "library": ["agent.library"],
    "invoices-v1": ["releases.worker", "--build", "v1"],
    "invoices-v2": ["releases.worker", "--build", "v2"],
    "payroll": ["payroll.worker"],
    "reports": ["reports.worker"],
    "batch": ["batch.worker"],
    "finance": ["business.worker", "--role", "finance"],
    "script": ["script.attach", "script.release:release"],
    "tickets": ["tickets.worker"],
    "busy-jobs": ["busy.worker", "--part", "jobs"],
    "busy-quotes": ["busy.worker", "--part", "quotes"],
    "live-order": ["live.worker", "--program", "order"],
    "live-release": ["live.worker", "--program", "release"],
    "live-incident": ["live.worker", "--program", "incident"],
    "training": ["training.worker"],
    "training-gpu": ["training.worker", "--gpu"],
    "ledger": ["services", "ledger", "--socket", "services/state/ledger.sock"],
    "partner": ["services", "partner", "--socket", "services/state/partner.sock"],
}
"""Worker kinds: the Python module each one runs, and the options that set it apart from another kind's.

``languages.py`` makes another language's command from the same entry.

Four are not workers but systems that workers talk to, started and crashed the same way: the agent harness, the
service that calls models through Cline's library, the ledger, which is the finance system outside the cluster, and the
partner, whose service takes only a few requests a second.
"""

NAME_PREFIX = {
    "orders": "w",
    "purchases": "b",
    "pipeline": "p",
    "agent": "a",
    "harness": "h",
    "library": "m",
    "invoices-v1": "v1-",
    "invoices-v2": "v2-",
    "payroll": "k",
    "reports": "r",
    "batch": "s",
    "finance": "f",
    "script": "s1-",
    "tickets": "t",
    "busy-jobs": "j",
    "busy-quotes": "q",
    "live-order": "live",
    "live-release": "rel",
    "live-incident": "inc",
    "training": "tr",
    "training-gpu": "g",
    "ledger": "ledger-",
    "partner": "partner-",
}
"""How each kind's workers are named: w1, w2 for orders; a1 for the agent; v2-1 for version 2 of the invoices."""

OWN_PYTHON = {"training-gpu": "TRAINING_PYTHON"}
"""Kinds that need another Python than the dashboard's, and the setting that names it.

The worker that trains a language model needs ``torch`` for this computer's graphics card, which the project's own
environment does not have. ``docs/TRAINING.md`` says how to make one that does. Nothing is looked for where the
setting is empty: a model on the graphics card takes memory that other programs on the card may need, so a person
switches it on.
"""

CONSOLE_LINES = 400
"""How many console lines the dashboard keeps."""


@dataclass
class WorkerProcess:
    """One worker process the dashboard knows about."""

    pid: int
    name: str
    kind: str
    managed: bool
    started: float
    process: subprocess.Popen[str] | None = None
    language: str = languages.DEFAULT
    """The key of the language it is written in."""

    @property
    def alive(self) -> bool:
        """Whether the process is still running."""
        if self.process is not None:
            return self.process.poll() is None
        try:
            os.kill(self.pid, 0)
        except ProcessLookupError:
            return False
        return _cmdline(self.pid) is not None

    def as_dict(self) -> dict[str, object]:
        """Convert to plain data for JSON."""
        return {
            "pid": self.pid,
            "name": self.name,
            "kind": self.kind,
            "language": self.language,
            "language_title": languages.LANGUAGES[self.language].title,
            "managed": self.managed,
            "alive": self.alive,
            "uptime": round(time.time() - self.started),
        }


def _cmdline(pid: int) -> list[str] | None:
    """Read a process's command line. It is None when the process is gone or unreadable."""
    try:
        raw = Path(f"/proc/{pid}/cmdline").read_bytes()
    except OSError:
        return None
    return [part.decode(errors="replace") for part in raw.split(b"\0") if part]


def python_for(kind: str) -> str:
    """Say which Python runs a kind of worker.

    Args:
        kind: The kind of worker.

    Returns:
        The path of the Python: the dashboard's own, unless the kind needs another. It is empty where the kind
        needs another and no setting names one.
    """
    if kind not in OWN_PYTHON:
        return sys.executable
    named = setting(OWN_PYTHON[kind])
    return str(PROJECT_ROOT / named) if named else ""


def _worker_kind(argv: list[str]) -> str | None:
    """Which kind of worker a command line runs, in any language, if it runs one."""
    found = languages.recognise(argv)
    return found[0] if found else None


class WorkerPool:
    """The dashboard's view of worker processes on this computer, and the controls over them."""

    def __init__(self) -> None:
        """Start with no workers of its own and an empty console."""
        self._managed: dict[int, WorkerProcess] = {}
        self._stopping: set[int] = set()
        """The processes asked to stop that may not have ended yet: they no longer count as ready."""
        self._lock = threading.Lock()
        self.console: collections.deque[dict[str, object]] = collections.deque(maxlen=CONSOLE_LINES)

    def live(self) -> list[WorkerProcess]:
        """Every live worker: the dashboard's own and any started by hand."""
        with self._lock:
            live = [worker for worker in self._managed.values() if worker.alive]
        live += self._outside_workers({worker.pid for worker in live})
        return sorted(live, key=lambda worker: (worker.kind, worker.name))

    def _outside_workers(self, known: set[int]) -> list[WorkerProcess]:
        """Workers started in a terminal: found by their command line in /proc."""
        found = []
        for entry in Path("/proc").iterdir():
            if not entry.name.isdigit() or int(entry.name) in known:
                continue
            argv = _cmdline(int(entry.name))
            worker = languages.recognise(argv) if argv else None
            if worker and argv:
                kind, language = worker
                default = f"{NAME_PREFIX[kind]}1"
                name = argv[argv.index("--name") + 1] if "--name" in argv[:-1] else default
                started = entry.stat().st_mtime
                outside = WorkerProcess(int(entry.name), name, kind, managed=False, started=started)
                found.append(replace(outside, language=language))
        return found

    def alike(self, kind: str, language: str | None = None) -> list[WorkerProcess]:
        """List the live workers of one kind in one language, leaving out those asked to stop.

        A worker that was asked to stop runs on for a moment while it drains. Counted, it would keep the next run
        from starting the worker it needs, and that run would wait for a worker that ends a moment later.

        Args:
            kind: The kind of worker.
            language: The language's key. Without one it is the language that carries out this kind for the request
                or the run at hand.

        Returns:
            The workers.
        """
        key = self._language(kind, language).key
        live = self.live()
        with self._lock:
            self._stopping &= {worker.pid for worker in live}
            stopping = set(self._stopping)
        return [
            worker for worker in live if worker.kind == kind and worker.language == key and worker.pid not in stopping
        ]

    def _language(self, kind: str, language: str | None) -> languages.Language:
        """Find the language a call is about: the one it names, else the one that carries out the kind here."""
        return languages.LANGUAGES[languages.known(language)] if language else languages.of(kind)

    def start(self, kind: str = "orders", name: str | None = None, language: str | None = None) -> WorkerProcess:
        """Start a worker process and stream its output into the console.

        Args:
            kind: The kind of worker; a key of ``COMMANDS``.
            name: Its name. Without one it gets the next free name of its kind, whatever the language.
            language: The key of the language to start it in. Without one it is the language that carries out this
                kind for the request or the run at hand.

        Returns:
            The new worker.

        Raises:
            ValueError: There is no such kind, or what it needs is not on this computer: the Python, or its program
                in the language that was named.
        """
        if kind not in COMMANDS:
            raise ValueError(f"unknown worker kind {kind!r}")
        written = self._language(kind, language)
        if name is None:
            taken = {worker.name for worker in self.live()}
            prefix = NAME_PREFIX[kind]
            name = next(f"{prefix}{number}" for number in range(1, 1000) if f"{prefix}{number}" not in taken)
        command = languages.launch(kind, name, written)
        process = subprocess.Popen(
            command.argv,
            cwd=PROJECT_ROOT,
            env={**os.environ, **command.environment},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
            start_new_session=True,  # its own process group: a crash here never touches the dashboard
        )
        worker = WorkerProcess(process.pid, name, kind, True, time.time(), process, written.key)
        with self._lock:
            self._managed[process.pid] = worker
        threading.Thread(target=self._pump, args=(worker,), daemon=True).start()
        self._note(worker, f"started (pid {process.pid})")
        return worker

    def _pump(self, worker: WorkerProcess) -> None:
        """Copy one worker's output into the console until it exits."""
        assert worker.process is not None and worker.process.stdout is not None
        for line in worker.process.stdout:
            self._note(worker, line.rstrip())
        code = worker.process.wait()
        self._note(worker, f"exited (code {code})")

    def _note(self, worker: WorkerProcess, text: str) -> None:
        """Add a line to the console.

        Args:
            worker: The worker it is about.
            text: What to say. Nothing is added when it is empty.
        """
        if text:
            self.console.append({"t": time.time(), "worker": worker.name, "kind": worker.kind, "text": text})

    def find(self, pid: int) -> WorkerProcess:
        """Find a live worker by its process id.

        Args:
            pid: The process id.

        Returns:
            The worker.

        Raises:
            LookupError: No live worker has that id.
        """
        for worker in self.live():
            if worker.pid == pid:
                return worker
        raise LookupError(f"no live worker with pid {pid}")

    def crash(self, pid: int) -> WorkerProcess:
        """Kill a worker with SIGKILL: no cleanup, no goodbye. The service finds out from missing heartbeats.

        Args:
            pid: The process id.

        Returns:
            The worker that was killed.
        """
        worker = self.find(pid)
        os.kill(pid, signal.SIGKILL)
        self._note(worker, "CRASHED: killed with SIGKILL (kill -9)")
        return worker

    def stop(self, pid: int) -> WorkerProcess:
        """Stop a worker with SIGTERM: it stops polling and lets running steps finish.

        Args:
            pid: The process id.

        Returns:
            The worker that was asked to stop.
        """
        worker = self.find(pid)
        os.kill(pid, signal.SIGTERM)
        with self._lock:
            self._stopping.add(pid)
        self._note(worker, "asked to stop (SIGTERM): finishing running steps")
        return worker

    def scale(self, count: int, kind: str = "orders", language: str | None = None) -> list[WorkerProcess]:
        """Make exactly ``count`` workers of this kind run in one language: start more, or drain the newest extras.

        Args:
            count: How many should run.
            kind: The kind of worker.
            language: The language's key. Without one it is the language that carries out this kind for the request
                or the run at hand.

        Returns:
            The workers of this kind and language that run now.
        """
        key = self._language(kind, language).key
        current = self.alike(kind, key)
        for _ in range(count - len(current)):
            self.start(kind, language=key)
        extras = sorted(current, key=lambda worker: (not worker.managed, -worker.started))[
            : max(0, len(current) - count)
        ]
        for worker in extras:
            self.stop(worker.pid)
        return self.alike(kind, key)

    def ensure(self, kind: str = "orders", at_least: int = 1, language: str | None = None) -> int:
        """Start workers of this kind in one language until at least ``at_least`` run; returns how many it started.

        Where the language leaves this kind's steps with the first language, one worker of that is made sure of too.

        Args:
            kind: The kind of worker.
            at_least: How many have to run.
            language: The language's key. Without one it is the language that carries out this kind for the request
                or the run at hand.

        Returns:
            How many were started.
        """
        written = self._language(kind, language)
        missing = max(0, at_least - len(self.alike(kind, written.key)))
        for _ in range(missing):
            self.start(kind, language=written.key)
        if kind in written.beside and not self.alike(kind, languages.DEFAULT):
            self.start(kind, language=languages.DEFAULT)
            missing += 1
        return missing

    def ensure_library(self) -> None:
        """Start the service that calls models through Cline's library, if a model that is switched on needs it."""
        if needs_library():
            self.ensure("library")

    def stop_all(self, kind: str, language: str | None = None) -> None:
        """Drain every worker of one kind in one language.

        Args:
            kind: The kind of worker.
            language: The language's key. Without one it is the language that carries out this kind for the request
                or the run at hand.
        """
        for worker in self.alike(kind, language):
            self.stop(worker.pid)

    def shutdown(self) -> None:
        """Stop the dashboard's own workers when it exits; workers started by hand are left alone."""
        with self._lock:
            managed = [worker for worker in self._managed.values() if worker.alive]
        for worker in managed:
            os.kill(worker.pid, signal.SIGTERM)
        deadline = time.time() + 12
        for worker in managed:
            assert worker.process is not None
            try:
                worker.process.wait(timeout=max(0.1, deadline - time.time()))
            except subprocess.TimeoutExpired:
                worker.process.kill()
