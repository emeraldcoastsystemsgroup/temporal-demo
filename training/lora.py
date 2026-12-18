"""A small LoRA, in plain Python: a model whose weights stay as they are, and a small adapter that is trained.

The model is one table of weights. Its answer to a question is ``frozen · question``. The adapter adds a second,
low-rank table ``up · down`` beside it, so the answer becomes ``frozen · question + up · (down · question)``, and only
``up`` and ``down`` learn. That is what LoRA does to each layer of a large model; here there is one layer, and it is
small enough to train in a moment without a library or a graphics card.

Everything is drawn from a seed and computed in a fixed order, so the same steps on the same rows give the same
adapter, to the last bit. The run's checks rely on that. ``table_rows`` draws the rows a table of data is filled with.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import random
from dataclasses import dataclass

from .shared import Fault, Row

Vector = list[float]
Matrix = list[Vector]

INPUTS = 6
"""How many numbers a question has."""

OUTPUTS = 3
"""How many numbers an answer has."""

RANK = 2
"""The adapter's rank: how many numbers a question is squeezed into on its way through the adapter."""

RATE = 0.05
"""The learning rate: how far one step moves the adapter."""

MOMENTUM = 0.8
"""How much of the last step's direction the next one keeps. It is the optimizer's state, saved with the adapter."""

NOISE = 0.1
"""How far a good answer in the data is from the exact one."""

HELD_BACK = 60
"""How many rows are kept apart to measure the adapter with. They are never trained on and never faulty."""

QUESTION = [f"question_{place}" for place in range(1, INPUTS + 1)]
"""The columns of a table that hold a row's question."""

ANSWER = [f"answer_{place}" for place in range(1, OUTPUTS + 1)]
"""The columns that hold its answer."""


@dataclass
class Example:
    """One row of the data as the adapter sees it: a question, and the answer it should learn to give."""

    number: int
    question: Vector
    answer: Vector


@dataclass
class Adapter:
    """Everything a training run has to save to go on from here: the adapter and the optimizer's state.

    Attributes:
        step: How many steps made it.
        down: The table that squeezes a question into ``RANK`` numbers (LoRA's A).
        up: The table that turns those numbers into a change of the answer (LoRA's B).
        down_push: The optimizer's momentum for ``down``.
        up_push: The optimizer's momentum for ``up``.

    """

    step: int
    down: Matrix
    up: Matrix
    down_push: Matrix
    up_push: Matrix


def table(source: random.Random, lines: int, columns: int, spread: float) -> Matrix:
    """Draw a table of numbers.

    Args:
        source: Where the numbers come from.
        lines: How many lines the table has.
        columns: How many numbers each line has.
        spread: How far from zero they lie.

    Returns:
        The table.
    """
    return [[source.gauss(0, spread) for _ in range(columns)] for _ in range(lines)]


def times(matrix: Matrix, vector: Vector) -> Vector:
    """Multiply a table by a list of numbers.

    Args:
        matrix: The table.
        vector: One number for each of its columns.

    Returns:
        One number for each of its lines.
    """
    return [sum(weight * value for weight, value in zip(line, vector, strict=True)) for line in matrix]


def frozen(seed: int) -> Matrix:
    """Make the model's own weights, which training never changes.

    Args:
        seed: What the run's numbers are drawn from.

    Returns:
        The table of weights.
    """
    return table(random.Random(f"{seed} frozen"), OUTPUTS, INPUTS, 1.0)


def rows_from(seed: int, name: str, count: int) -> list[Example]:
    """Draw rows whose answers are what the model should give after training.

    Args:
        seed: What the run's numbers are drawn from.
        name: Which set of rows: each has numbers of its own.
        count: How many rows.

    Returns:
        The rows, numbered from 0.
    """
    weights = frozen(seed)
    goal = random.Random(f"{seed} goal")
    goal_up, goal_down = table(goal, OUTPUTS, RANK, 0.7), table(goal, RANK, INPUTS, 0.7)
    source = random.Random(f"{seed} {name}")
    rows = []
    for number in range(count):
        question = [source.gauss(0, 1) for _ in range(INPUTS)]
        exact = [
            own + change
            for own, change in zip(times(weights, question), times(goal_up, times(goal_down, question)), strict=True)
        ]
        rows.append(Example(number, question, [value + source.gauss(0, NOISE) for value in exact]))
    return rows


def sample(seed: int, count: int, faults: list[Fault]) -> list[Example]:
    """Make rows to train on, with their faults: sections whose answers are shifted.

    Args:
        seed: What the run's numbers are drawn from.
        count: How many rows.
        faults: The sections whose answers are wrong, and by how much.

    Returns:
        The rows, numbered from 0.
    """
    rows = rows_from(seed, "data", count)
    for fault in faults:
        for row in rows[fault.first : fault.first + fault.count]:
            row.answer = [value + fault.shift for value in row.answer]
    return rows


def as_columns(example: Example) -> Row:
    """Lay an example out as a row of a table.

    Args:
        example: The question and the answer.

    Returns:
        The row: its number, and a column for each number of the question and of the answer.
    """
    question = dict(zip(QUESTION, example.question, strict=True))
    return {"number": example.number, **question, **dict(zip(ANSWER, example.answer, strict=True))}


def from_columns(row: Row) -> Example:
    """Read an example back from a row of a table.

    Args:
        row: The row.

    Returns:
        The question and the answer.
    """
    return Example(row["number"], [row[name] for name in QUESTION], [row[name] for name in ANSWER])


def table_rows(seed: int, count: int, faults: list[Fault]) -> list[Row]:
    """Make the rows a table of data is filled with, faults included.

    Args:
        seed: What the run's numbers are drawn from.
        count: How many rows.
        faults: The sections whose answers are wrong, and by how much.

    Returns:
        The rows, numbered from 0.
    """
    return [as_columns(example) for example in sample(seed, count, faults)]


def held_back(seed: int) -> list[Example]:
    """Make the rows the finished adapter is measured with.

    Args:
        seed: What the run's numbers are drawn from.

    Returns:
        The rows. None of them is in the data, and none is faulty.
    """
    return rows_from(seed, "held back", HELD_BACK)


def begin(seed: int) -> Adapter:
    """Make the adapter before any training: ``up`` is zero, so the model answers as it did without one.

    Args:
        seed: What the run's numbers are drawn from.

    Returns:
        The adapter after 0 steps.
    """
    down = table(random.Random(f"{seed} adapter"), RANK, INPUTS, 0.3)
    nothing_up = [[0.0] * RANK for _ in range(OUTPUTS)]
    nothing_down = [[0.0] * INPUTS for _ in range(RANK)]
    return Adapter(0, down, nothing_up, nothing_down, [line[:] for line in nothing_up])


def error_of(weights: Matrix, adapter: Adapter, row: Example) -> tuple[Vector, Vector]:
    """Answer one row's question, and compare with the row's answer.

    Args:
        weights: The model's own weights.
        adapter: The adapter.
        row: The row.

    Returns:
        How far each number of the answer is off, and the question as the adapter squeezed it.
    """
    squeezed = times(adapter.down, row.question)
    given = [
        own + change for own, change in zip(times(weights, row.question), times(adapter.up, squeezed), strict=True)
    ]
    return [value - wanted for value, wanted in zip(given, row.answer, strict=True)], squeezed


def row_loss(weights: Matrix, adapter: Adapter, row: Example) -> float:
    """Measure how wrong the adapter is about one row. Nothing is learned.

    Args:
        weights: The model's own weights.
        adapter: The adapter.
        row: The row.

    Returns:
        The mean squared error of its answer.
    """
    error, _ = error_of(weights, adapter, row)
    return sum(value * value for value in error) / OUTPUTS


def moved(weights: Matrix, push: Matrix, slope: Matrix, scale: float) -> tuple[Matrix, Matrix]:
    """Take one optimizer step on one table.

    Args:
        weights: The table as it is.
        push: The optimizer's momentum for it.
        slope: The sum of the rows' gradients.
        scale: What turns that sum into the gradient of the mean loss.

    Returns:
        The table and the momentum after the step.
    """
    new_push = [
        [MOMENTUM * old + scale * rise for old, rise in zip(old_line, slope_line, strict=True)]
        for old_line, slope_line in zip(push, slope, strict=True)
    ]
    new_weights = [
        [weight - RATE * speed for weight, speed in zip(line, push_line, strict=True)]
        for line, push_line in zip(weights, new_push, strict=True)
    ]
    return new_weights, new_push


def train(weights: Matrix, adapter: Adapter, rows: list[Example]) -> tuple[Adapter, float | None]:
    """Take one training step on a batch of rows.

    Args:
        weights: The model's own weights.
        adapter: The adapter before the step.
        rows: The batch. With no rows the adapter stays as it is, and only its step number goes up.

    Returns:
        The adapter after the step, and the batch's loss before it, or None when the batch was empty.
    """
    if not rows:
        return Adapter(adapter.step + 1, adapter.down, adapter.up, adapter.down_push, adapter.up_push), None
    up_slope = [[0.0] * RANK for _ in range(OUTPUTS)]
    down_slope = [[0.0] * INPUTS for _ in range(RANK)]
    loss = 0.0
    for row in rows:
        error, squeezed = error_of(weights, adapter, row)
        loss += sum(value * value for value in error) / OUTPUTS
        for output, value in enumerate(error):
            for rank in range(RANK):
                up_slope[output][rank] += value * squeezed[rank]
        for rank in range(RANK):
            back = sum(adapter.up[output][rank] * error[output] for output in range(OUTPUTS))
            for place, value in enumerate(row.question):
                down_slope[rank][place] += back * value
    scale = 2 / (len(rows) * OUTPUTS)
    up, up_push = moved(adapter.up, adapter.up_push, up_slope, scale)
    down, down_push = moved(adapter.down, adapter.down_push, down_slope, scale)
    return Adapter(adapter.step + 1, down, up, down_push, up_push), loss / len(rows)
