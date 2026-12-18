"""The small trainer: the LoRA in plain Python, driven the way a run drives any trainer.

It needs no library and no graphics card, so the tests use it, and so does a computer that has neither. Each of its
steps waits a moment, as a real step takes time, so that a run can be watched and stopped half way.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import math

from blocks.work import work

from . import checkpoints, lora
from .lora import Adapter, Example
from .shared import Row, TrainingRequest


class Small:
    """A trainer of the adapter in ``lora.py``. A row's loss is the root of the mean squared error of its answer."""

    def __init__(self) -> None:
        """Start with no checkpoint loaded."""
        self._weights: lora.Matrix = []
        self._loaded: Adapter | None = None
        self._now: Adapter | None = None
        self._step: list[Example] = []
        self._seconds = 0.0

    def begin(self, request: TrainingRequest) -> str:
        """Save the adapter as it is before any training.

        Args:
            request: The run. Its seed decides the adapter's first numbers.

        Returns:
            The checkpoint's name.
        """
        return checkpoints.save(lora.begin(request.seed))

    def load(self, request: TrainingRequest, checkpoint: str) -> None:
        """Take up a checkpoint.

        Args:
            request: The run.
            checkpoint: The checkpoint's name.
        """
        self._weights = lora.frozen(request.seed)
        self._loaded = self._now = checkpoints.load(checkpoint)
        self._step, self._seconds = [], request.step_seconds

    def _losses(self, adapter: Adapter | None, rows: list[Example]) -> list[float]:
        """Measure rows against an adapter.

        Args:
            adapter: The adapter.
            rows: The rows.

        Returns:
            The loss of each row.
        """
        assert adapter is not None, "load a checkpoint first"
        return [math.sqrt(lora.row_loss(self._weights, adapter, row)) for row in rows]

    def at_checkpoint(self, rows: list[Row]) -> list[float]:
        """Measure rows against the checkpoint that was loaded. Nothing is learned.

        Args:
            rows: The rows.

        Returns:
            The loss of each row.
        """
        return self._losses(self._loaded, [lora.from_columns(row) for row in rows])

    def forward(self, rows: list[Row]) -> list[float]:
        """Measure a step's rows against the adapter as it is now, and remember them for ``learn``.

        Args:
            rows: The rows of one step.

        Returns:
            The loss of each row.
        """
        self._step = [lora.from_columns(row) for row in rows]
        return self._losses(self._now, self._step)

    def learn(self) -> None:
        """Take one optimizer step on the rows of the last ``forward``, after the time a step is to take."""
        assert self._now is not None, "load a checkpoint first"
        work(self._seconds)
        self._now, _ = lora.train(self._weights, self._now, self._step)

    def save(self) -> str:
        """Save the adapter and the optimizer's state as they are now.

        Returns:
            The checkpoint's name.
        """
        assert self._now is not None, "load a checkpoint first"
        return checkpoints.save(self._now)

    def held_back(self, request: TrainingRequest) -> list[Row]:
        """Give the rows a finished adapter is measured with. No run trains on them.

        Args:
            request: The run. Its seed decides the rows.

        Returns:
            The rows.
        """
        return [lora.as_columns(example) for example in lora.held_back(request.seed)]
