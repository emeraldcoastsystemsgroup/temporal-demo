"""What the training workflow, its steps, its workers and its tests share.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

TASK_QUEUE = "training"
"""The task queue training runs are on, and the steps of the small trainer."""

GPU_TASK_QUEUE = "training-gpu"
"""The task queue of the workers that train a real model on a graphics card."""

STATE_DIR = Path(__file__).parent / "state"
"""Where the checkpoints and the tables of data are kept. It stands in for the storage a real run's workers share."""

MOST_LEFT_OUT = 0.25
"""The largest part of the data a run may leave out by itself. Past it the run asks: the fault is not in a few rows."""

SAMPLE = 256
"""How many rows are measured before the first step, to learn what a usual loss is."""

TRIGGER = 2.5
"""A row whose loss is this many spreads above the usual one makes the step look at the rows next to it."""

REACH = 64
"""How many rows to each side of such a row are looked at, at most."""

GAP = 4
"""How many rows in a row that are not far off end a section."""

POOLED = 3
"""Over how many checkpoints the usual loss is averaged. One segment alone has too few rows to know the spread."""

Row = dict[str, Any]
"""One row of the table of data: its ``number``, and whatever columns the trainer reads."""


@dataclass
class Section:
    """Some rows that follow each other in the data."""

    first: int
    count: int

    def rows(self) -> list[int]:
        """List the numbers of its rows."""
        return list(range(self.first, self.first + self.count))


@dataclass
class Fault(Section):
    """A section of the small trainer's data whose answers are wrong: each is shifted by ``shift``."""

    shift: float = 0.0


@dataclass
class Usual:
    """What the loss of a row usually is at one point of a run.

    Attributes:
        loss: The median loss of a row.
        spread: How far the losses of good rows lie from it, as a standard deviation that a few bad rows do not move.

    """

    loss: float
    spread: float


@dataclass
class TrainingRequest:
    """The workflow's input.

    Attributes:
        run_id: The run's name, also used as the workflow id.
        table: The address of the Delta Lake table that holds the data.
        version: The version of the table to train on, or None for the newest one when the run is planned. The run
            keeps to it, whatever is written to the table later, until it is told to use another.
        seed: What the adapter's first numbers and the order of the rows are drawn from.
        rows_per_step: How many rows one training step uses.
        rounds: How many times the run goes through the data (epochs).
        steps_per_checkpoint: How many steps are trained between two checkpoints. It is the most a roll back to the
            last checkpoint repeats, and the most a lost worker costs.
        spike: How far off, in spreads summed over neighbouring rows, a section must be to count as bad.
        leave_out: Sections known to be bad before the run starts. They are never trained on.
        step_seconds: How long one step may take. The small trainer waits this long at each step, so that a run can
            be watched.
        steps_queue: The task queue of the workers that train, or None for the workflow's own queue.
        in_order: Whether the rows are read in the order of the table, as data that arrives over time is read. A
            section is then first used late in the run, and going back past it keeps what was trained before it.
            Otherwise each round shuffles them.

    """

    run_id: str
    table: str
    version: int | None = None
    seed: int = 7
    rows_per_step: int = 8
    rounds: int = 2
    steps_per_checkpoint: int = 5
    spike: float = 10.0
    leave_out: list[Section] = field(default_factory=list)
    step_seconds: float = 0.3
    steps_queue: str | None = None
    in_order: bool = False


@dataclass
class Plan:
    """What is decided once, before the first step, and then only read.

    Attributes:
        version: The version of the table the run was planned on.
        steps: The numbers of the rows each step trains on, in order. Recorded, so that a step repeated after a roll
            back gets the same rows, whatever a random generator would draw today.
        start: The name of the checkpoint before any training.
        usual: What the loss of a row usually is before any training.

    """

    version: int
    steps: list[list[int]]
    start: str
    usual: Usual


@dataclass
class Segment:
    """The steps between two checkpoints, as the worker is asked to train them.

    Attributes:
        request: The run.
        version: The version of the table to read the rows from.
        checkpoint: The name of the checkpoint to start from.
        first: The number of the first step, counted from 1.
        steps: The rows of each step, without the rows the run leaves out.
        usual: What the loss of a row usually is at that checkpoint.
        left_out: The rows the run leaves out. They are no evidence against the rows next to them any more.

    """

    request: TrainingRequest
    version: int
    checkpoint: str
    first: int
    steps: list[list[int]]
    usual: Usual
    left_out: list[int] = field(default_factory=list)


@dataclass
class Trained:
    """What came of a segment.

    Attributes:
        losses: The mean loss of each step that trained on something, in order.
        usual: What the loss of a row usually was in these steps, or None when none of them trained on anything.
        checkpoint: The name of the checkpoint after the last step, or None when a step stopped the segment.
        spike_step: The number of the step that stopped the segment, or None.
        spike_loss: The highest loss of a row in that step, or None when it was infinite or not a number: JSON has no
            word for either.
        bad: The rows of the bad sections that step ran into. Empty when the loss was not a number any more and no
            row explains it.

    """

    losses: list[float]
    usual: Usual | None = None
    checkpoint: str | None = None
    spike_step: int | None = None
    spike_loss: float | None = None
    bad: list[int] = field(default_factory=list)


@dataclass
class Difference:
    """What differs between two versions of the table, by the numbers of the rows.

    Attributes:
        changed: Rows that are in both, with other contents.
        removed: Rows that are only in the older one.
        added: Rows that are only in the newer one.

    """

    changed: list[int] = field(default_factory=list)
    removed: list[int] = field(default_factory=list)
    added: list[int] = field(default_factory=list)


@dataclass
class RollBack:
    """One time the run left rows out, or went on with another version of the data.

    Attributes:
        why: Who found the rows: the run, a person, or a new version of the table.
        rows: The rows left out from then on, or the rows that differ in the new version.
        at_step: How many steps the run had trained when they were found. For rows a person named, the steps kept
            at a checkpoint by then.
        back_to: How many of those steps it kept afterwards: the checkpoint it went on from.

    """

    why: str
    rows: list[int]
    at_step: int
    back_to: int


@dataclass
class TrainingResult:
    """The workflow's result.

    Attributes:
        checkpoint: The name of the finished adapter's checkpoint.
        version: The version of the table it was trained on.
        steps: How many steps made it.
        loss: How wrong it is about the rows that were held back.
        left_out: The rows that were never trained on, or whose training was taken back.
        rollbacks: Each time rows were left out or the data moved, in order.

    """

    checkpoint: str
    version: int
    steps: int
    loss: float
    left_out: list[int]
    rollbacks: list[RollBack]
