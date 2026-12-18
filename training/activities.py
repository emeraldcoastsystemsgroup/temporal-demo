"""The steps of a training run: plan it, train a segment, compare two versions of the data, measure the result.

Each step is told everything it needs and keeps nothing between calls that it could not get back: it reads a version
of the table and a checkpoint, works, and writes a checkpoint. So any worker can take any step, and a step repeated
after a crash gives the same result.

The steps drive a trainer (``trainer.py``) and are the same for every trainer. They know rows by their numbers,
checkpoints by their names and losses as numbers; they never see a weight.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import math
import random
import statistics
import threading
from collections.abc import Callable
from typing import Any

from temporalio import activity
from temporalio.exceptions import ApplicationError

from . import data
from .shared import GAP, REACH, SAMPLE, TRIGGER, Difference, Plan, Row, Segment, Trained, TrainingRequest, Usual
from .trainer import Trainer, current

ONE_AT_A_TIME = threading.Lock()
"""A worker's trainer holds one adapter, so only one step may use it at a time."""

MEASURED_AT_ONCE = 16
"""How many rows are measured in one call when nothing is learned."""


def rows_of(table: str, version: int) -> dict[int, Row]:
    """Read one version of the data, and end the step for good when it is not there.

    A table that cannot be reached for a moment is worth another try, and the retry policy gives it one. A table or a
    version that does not exist is not.

    Args:
        table: The table's address.
        version: The version to read.

    Returns:
        The rows, by their numbers.

    Raises:
        ApplicationError: The table or the version does not exist. The step is not tried again.
    """
    try:
        return data.read(table, version)
    except data.NotThereError as error:
        raise ApplicationError(str(error), type="NotThere", non_retryable=True) from error


def usual_of(losses: list[float]) -> Usual:
    """Say what the loss of a row usually is, from the losses of some rows.

    The median and the median distance from it are used, not the mean and the standard deviation: a few rows that are
    far off must not move what counts as usual.

    Args:
        losses: The losses of the rows. Ones that are not numbers are passed over.

    Returns:
        The usual loss, and the spread of the losses around it.
    """
    finite = [loss for loss in losses if math.isfinite(loss)] or [0.0]
    middle = statistics.median(finite)
    spread = 1.4826 * statistics.median(abs(loss - middle) for loss in finite)
    # Losses that are all the same have no spread; a small one keeps the comparisons below meaningful.
    return Usual(middle, max(spread, 0.01 * abs(middle), 1e-9))


def bad_sections(
    trainer: Trainer,
    rows: dict[int, Row],
    suspects: list[int],
    usual: Usual,
    spike: float,
    known: dict[int, float] | None = None,
) -> list[int]:
    """Decide which of the rows that are far off belong to a bad section, and find the rest of each section.

    One row that is far off proves little: every set of data has rows that are hard. Bad data comes in sections, so
    each suspect is judged together with its neighbours in the table. From the suspect the search walks to both sides
    and adds up how far each row lies above what is usual. A side ends where several rows in a row add nothing. If
    the sum is large the rows up to there are a bad section; if it is small the suspect was only a hard row.

    Every row is measured against the checkpoint the segment started from, without training: what was learned since
    may itself come from a bad row.

    Args:
        trainer: The trainer, with the checkpoint loaded.
        rows: The rows of the table, by their numbers.
        suspects: The rows of a step whose loss was far off, or not a number.
        usual: What the loss of a row usually is.
        spike: How large the sum must be, in spreads, for a section to count as bad.
        known: The losses that were measured against this checkpoint before, by the rows' numbers. What is measured
            here is added, so that the steps of one segment measure no row twice.

    Returns:
        The numbers of the rows of the bad sections, in order.
    """
    cut = usual.loss + usual.spread
    known = {} if known is None else known

    def excess(number: int) -> float | None:
        """Say how far a row lies above what is usual, measuring it and the rows around it when that is not known.

        Args:
            number: The row's number.

        Returns:
            The distance, which is negative for a usual row, or None when the table has no such row.
        """
        if number not in rows:
            return None
        if number not in known:
            # A row that is only hard is settled by the few rows to each side of it, so no more are measured at once.
            near = [other for other in range(number - GAP, number + GAP + 1) if other in rows and other not in known]
            known.update(zip(near, trainer.at_checkpoint([rows[other] for other in near]), strict=True))
            activity.heartbeat()
        return known[number] - cut if math.isfinite(known[number]) else math.inf

    bad: set[int] = set()
    for suspect in suspects:
        own = excess(suspect)
        if suspect in bad or own is None or own <= 0:
            continue
        total, ends = own, []
        for direction in (-1, 1):
            walked = best = 0.0
            end, number, idle = suspect, suspect + direction, 0
            while idle < GAP and abs(number - suspect) <= REACH and (gain := excess(number)) is not None:
                walked += gain
                if walked > best:
                    best, end, idle = walked, number, 0
                else:
                    idle += 1
                number += direction
            total += best
            ends.append(end)
        if total > spike * usual.spread:
            bad.update(number for number in range(ends[0], ends[1] + 1) if number in rows)
    return sorted(bad)


@activity.defn
def plan_training(request: TrainingRequest) -> Plan:
    """Fix the version of the data, decide the order of its rows for every step, and save the untrained adapter.

    The version and the order are decided here, once, and the workflow records them. A step repeated later reads its
    rows from that record, and from that version of the table. Some rows are measured to learn what a usual loss is.

    Args:
        request: The run.

    Returns:
        The version, the rows of each step, the first checkpoint, and the usual loss of a row before training.

    Raises:
        ApplicationError: The table does not exist. The step is not tried again.
    """
    try:
        version = data.newest(request.table) if request.version is None else request.version
    except data.NotThereError as error:
        raise ApplicationError(str(error), type="NotThere", non_retryable=True) from error
    rows = rows_of(request.table, version)
    order = random.Random(f"{request.seed} order")
    steps: list[list[int]] = []
    for _ in range(request.rounds):
        numbers = sorted(rows)
        if not request.in_order:
            order.shuffle(numbers)
        steps += [
            numbers[start : start + request.rows_per_step] for start in range(0, len(numbers), request.rows_per_step)
        ]
    sample = sorted(random.Random(f"{request.seed} sample").sample(sorted(rows), min(len(rows), SAMPLE)))
    trainer, losses = current(), []
    with ONE_AT_A_TIME:
        start = trainer.begin(request)
        trainer.load(request, start)
        for first in range(0, len(sample), MEASURED_AT_ONCE):
            activity.heartbeat()
            losses += trainer.at_checkpoint([rows[number] for number in sample[first : first + MEASURED_AT_ONCE]])
    return Plan(version, steps, start, usual_of(losses))


@activity.defn
def train_steps(segment: Segment) -> Trained:
    """Train the steps between two checkpoints, and stop at a step that runs into a bad section.

    Before a step learns from its rows, their losses are looked at. A row that is far off, or whose loss is not a
    number, is judged with its neighbours (``bad_sections``). The step learns only if no bad section is found. Nothing
    of a stopped segment is saved: the workflow still holds the checkpoint it started from.

    Args:
        segment: The checkpoint to start from, the rows of each step, and what a usual loss is.

    Returns:
        The steps' losses, and either the new checkpoint or the step that stopped the segment and the bad rows.
    """
    request, usual = segment.request, segment.usual
    left_out = set(segment.left_out)
    # A section that is left out ends the search for the next one: what is wrong with it is known and dealt with.
    rows = {number: row for number, row in rows_of(request.table, segment.version).items() if number not in left_out}
    trainer = current()
    means: list[float] = []
    seen: list[float] = []
    known: dict[int, float] = {}
    with ONE_AT_A_TIME:
        trainer.load(request, segment.checkpoint)
        for number, batch in enumerate(segment.steps, start=segment.first):
            activity.heartbeat()
            losses = trainer.forward([rows[row] for row in batch])
            finite = [loss for loss in losses if math.isfinite(loss)]
            suspects = [
                row
                for row, loss in zip(batch, losses, strict=True)
                if not math.isfinite(loss) or loss > usual.loss + TRIGGER * usual.spread
            ]
            if suspects:
                bad = bad_sections(trainer, rows, suspects, usual, request.spike, known)
                if bad or len(finite) < len(losses):
                    worst = max(finite) if len(finite) == len(losses) else None
                    return Trained(means, spike_step=number, spike_loss=worst, bad=bad)
            trainer.learn()
            if losses:
                means.append(statistics.fmean(losses))
                seen += losses
        return Trained(means, usual_of(seen) if seen else None, checkpoint=trainer.save())


@activity.defn
def compare_versions(table: str, older: int, newer: int) -> Difference:
    """Say which rows differ between the version a run has read and the one it is to read from now on.

    Args:
        table: The table's address.
        older: The version the run has read so far.
        newer: The version it is to read.

    Returns:
        The rows that are changed, removed and added.

    Raises:
        ApplicationError: One of the versions does not exist. The step is not tried again.
    """
    try:
        return data.difference(table, older, newer)
    except data.NotThereError as error:
        raise ApplicationError(str(error), type="NotThere", non_retryable=True) from error


@activity.defn
def measure(request: TrainingRequest, checkpoint: str) -> float:
    """Measure a checkpoint with the rows that were held back.

    Args:
        request: The run.
        checkpoint: The checkpoint's name.

    Returns:
        The mean loss over rows that were never trained on.
    """
    trainer, losses = current(), []
    with ONE_AT_A_TIME:
        trainer.load(request, checkpoint)
        rows = trainer.held_back(request)
        for first in range(0, len(rows), MEASURED_AT_ONCE):
            activity.heartbeat()
            losses += trainer.at_checkpoint(rows[first : first + MEASURED_AT_ONCE])
    return statistics.fmean(losses)


ALL: list[Callable[..., Any]] = [plan_training, train_steps, compare_versions, measure]
"""Every activity a training worker must register."""
