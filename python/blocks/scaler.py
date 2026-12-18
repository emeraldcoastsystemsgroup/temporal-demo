"""How many workers a queue needs, from how much waits in it.

In production KEDA does this: its Temporal scaler reads the same number from the Temporal Service and sets a
Deployment's replicas. The demonstration has the rule here, so that nothing has to be installed and it can be read.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import math
from dataclasses import dataclass


@dataclass
class Scaler:
    """Decides on a number of workers. It adds them at once, and takes them away only after a quiet time."""

    least: int
    most: int
    each: int
    """How many waiting tasks one more worker is for."""
    quiet_seconds: float = 8.0
    _busy_at: float = -math.inf

    def wanted(self, waiting: int, now: float, running: int) -> int:
        """Decide how many workers should run.

        Args:
            waiting: How many tasks wait in the queue.
            now: The time, in seconds on any clock.
            running: How many workers run.

        Returns:
            The number.
        """
        need = min(self.most, max(self.least, math.ceil(waiting / self.each)))
        if need >= running:
            self._busy_at = now
            return need
        return running if now - self._busy_at < self.quiet_seconds else need
