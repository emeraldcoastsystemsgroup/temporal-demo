"""What a trainer has to be able to do, so that a run can go back and forward with it.

A trainer holds a model and an adapter. The steps of a run (``activities.py``) drive it one call at a time, and never
see a weight: they hand it rows and get losses back, and they know checkpoints by their names. Two trainers follow
this: the small one in plain Python (``small.py``), which the tests and a computer without a graphics card use, and
the real one (``gpu.py``), a LoRA on a language model.

A worker has one trainer and uses it for one step at a time.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from typing import Protocol

from .shared import Row, TrainingRequest


class Trainer(Protocol):
    """The calls a run makes to whatever trains."""

    def begin(self, request: TrainingRequest) -> str:
        """Save the adapter as it is before any training.

        Args:
            request: The run. Its seed decides the adapter's first numbers.

        Returns:
            The checkpoint's name.
        """
        ...

    def load(self, request: TrainingRequest, checkpoint: str) -> None:
        """Take up a checkpoint: the adapter and the optimizer's state, exactly as they were saved.

        Args:
            request: The run.
            checkpoint: The checkpoint's name.
        """
        ...

    def at_checkpoint(self, rows: list[Row]) -> list[float]:
        """Measure rows against the checkpoint that was loaded, whatever was learned since. Nothing is learned.

        Args:
            rows: The rows.

        Returns:
            The loss of each row.
        """
        ...

    def forward(self, rows: list[Row]) -> list[float]:
        """Measure a step's rows against the adapter as it is now, and remember them for ``learn``.

        Args:
            rows: The rows of one step. There may be none.

        Returns:
            The loss of each row.
        """
        ...

    def learn(self) -> None:
        """Take one optimizer step on the rows of the last ``forward``. With no rows, only count the step."""
        ...

    def save(self) -> str:
        """Save the adapter and the optimizer's state as they are now.

        Returns:
            The checkpoint's name, made from its contents: the same state always has the same name.
        """
        ...

    def held_back(self, request: TrainingRequest) -> list[Row]:
        """Give the rows a finished adapter is measured with. No run trains on them.

        Args:
            request: The run.

        Returns:
            The rows.
        """
        ...


_chosen: list[Trainer] = []


def use(trainer: Trainer) -> None:
    """Choose the trainer of this worker. A worker that chooses none gets the small one.

    Args:
        trainer: The trainer.
    """
    _chosen[:] = [trainer]


def current() -> Trainer:
    """Give the trainer of this worker."""
    if not _chosen:
        from .small import Small  # the small trainer needs nothing that is not installed

        _chosen.append(Small())
    return _chosen[0]
