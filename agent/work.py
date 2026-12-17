"""One piece of work that Temporal asks a harness for: one turn from inside, one whole post from outside.

This is the meeting place of two sides that know nothing of each other. A worker calls ``next`` and waits for a
report. The harness's loop waits in ``started`` until a worker has asked, and whoever watches the loop calls ``say``.

``opencode/plugins/temporal.ts`` has the same class for OpenCode, whose hooks watch its loop. For the other harnesses
``sessions.py`` watches from the gateway, where each model call comes by.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from typing import Any

PAUSES = ("asks", "failed")
"""Statuses after which the same piece of work goes on. Every other one ends it."""


class Work:
    """What Temporal asked for, and what has happened so far."""

    def __init__(self, name: str) -> None:
        """Take on a piece of work.

        Args:
            name: Its name, the same for every attempt of one activity.
        """
        self.name = name
        self.context = ""
        self.sent: list[int] = []
        """When each model call was made, in milliseconds since 1970."""
        self.asks: list[dict[str, Any]] = []
        self.running = False
        self.report: dict[str, Any] | None = None
        self._allowed = asyncio.Event()
        self._waiting: list[asyncio.Future[dict[str, Any]]] = []

    def next(self) -> asyncio.Future[dict[str, Any]]:
        """Let the work start, if it has not, and wait for what comes of it.

        A repeated request, from a retried activity, joins the work already going on.

        Returns:
            The next report, once there is one.
        """
        report: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self._waiting.append(report)
        if self.asks:
            self.say("asks")
        elif not self.running:
            self._allowed.set()
        return report

    async def started(self) -> None:
        """Wait until Temporal has asked for the work. The loop calls this before it goes on."""
        await self._allowed.wait()
        self._allowed.clear()
        self.running = True

    def say(self, status: str, error: str = "") -> None:
        """Tell the workers how the work stands.

        Args:
            status: ``more``: the agent wants another turn. ``done``: it has answered. ``asks``: a person must decide.
                ``failed``: the model did not answer, and the turn can be tried again. ``ended``: the harness gave up
                or was stopped.
            error: What went wrong, if something did.
        """
        report = {"status": status, "context": self.context, "sent": self.sent, "error": error, "asks": [*self.asks]}
        if status != "asks":
            self.running = False
        if status not in PAUSES:
            self.report = report
        waiting, self._waiting = self._waiting, []
        for one in waiting:
            if not one.done():  # a worker that has gone does not wait any more
                one.set_result(report)
