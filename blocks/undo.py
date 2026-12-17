"""``Undo``: the steps that take back what a process has done so far, run in reverse when it cannot finish.

Systems that do not share a database cannot share a transaction. Each step leaves an undo step behind instead; this
is the saga pattern. It does so before it starts: a step that was cut off may have changed the other system and never
said so. An undo step must therefore do no harm when there is nothing to undo. The undo steps are activities like any
other, so they too are retried until done.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable


class Undo:
    """A stack of undo steps."""

    def __init__(self) -> None:
        """Start with nothing to undo."""
        self._steps: list[Callable[[], Awaitable[object]]] = []

    def add(self, step: Callable[[], Awaitable[object]]) -> None:
        """Remember how to take back the step that is about to start.

        Args:
            step: Takes the step back when it is called. It does nothing when the step changed nothing.
        """
        self._steps.append(step)

    async def run(self) -> int:
        """Take everything back, the newest first. Returns how many steps were undone."""
        done = 0
        while self._steps:
            await self._steps.pop()()
            done += 1
        return done
