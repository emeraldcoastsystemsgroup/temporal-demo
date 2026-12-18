"""A training run that goes back: the table of data, the checkpoints, the rule that finds bad sections, and the run.

Checkpoints are named after their contents, so two runs made the same adapter exactly when their checkpoints have the
same name. Most tests here compare a run that had to go back with a run that never trained on the bad rows.

These tests train with the small trainer, which needs no graphics card. The trainer of a language model has tests of
its own in ``test_training_gpu.py``.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import math
import threading
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest
from temporalio import activity
from temporalio.client import WorkflowFailureError, WorkflowHandle, WorkflowUpdateFailedError
from temporalio.testing import ActivityEnvironment, WorkflowEnvironment
from temporalio.worker import Replayer, Worker

from training import activities, checkpoints, data, lora, trainer
from training import shared as training_shared
from training.shared import (
    REACH,
    TRIGGER,
    Difference,
    Fault,
    Row,
    Section,
    Segment,
    Trained,
    TrainingRequest,
    TrainingResult,
    Usual,
)
from training.small import Small
from training.workflows import TrainingWorkflow

from .chats import until

SPOILED = Fault(100, 12, 40.0)
"""A section whose answers are far off: the first step that meets one of its rows finds all of it."""

OFF = Fault(40, 24, 0.2)
"""A section whose answers are a little off: the run never notices."""

MILD = Fault(40, 24, 1.0)
"""A section whose answers are off by less than the adapter is at first: it stands out once the adapter has learned."""

LATE = Fault(100, 1, 6.0)
"""One row that is wrong. It too stands out only later."""

USUAL = Usual(1.0, 0.5)
"""What is usual in the tests of the rule: a row far off has a loss above 2.5, and a bad section sums to more than 5."""


@pytest.fixture(autouse=True)
def checkpoint_folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """Keep each test's checkpoints and tables in a folder of its own, and give each test a trainer of its own."""
    monkeypatch.setattr(training_shared, "STATE_DIR", tmp_path / "training")
    monkeypatch.setattr(trainer, "_chosen", [])
    yield tmp_path / "training" / "checkpoints"


@asynccontextmanager
async def training_worker(env: WorkflowEnvironment, steps: list[Callable[..., Any]]) -> AsyncIterator[str]:
    """Run a training worker on a private task queue.

    Args:
        env: The test's Temporal Service.
        steps: The activities it registers: the real ones, or some replaced by a test.

    Yields:
        The queue's name.
    """
    queue = f"training-test-{uuid.uuid4().hex[:8]}"
    with ThreadPoolExecutor(max_workers=4) as pool:
        async with Worker(
            env.client, task_queue=queue, workflows=[TrainingWorkflow], activities=steps, activity_executor=pool
        ):
            yield queue


@pytest.fixture
async def worker(env: WorkflowEnvironment) -> AsyncIterator[str]:
    """Run a training worker with the real steps for one test; yields the queue's name."""
    async with training_worker(env, activities.ALL) as queue:
        yield queue


def run_of(*faults: Fault, leave_out: list[Section] | None = None) -> TrainingRequest:
    """Make a run that does not wait between steps, and the table of 240 rows it reads.

    Args:
        faults: The sections of its data whose answers are wrong.
        leave_out: The sections it never trains on.

    Returns:
        The request, with a name and a table of its own.
    """
    name = f"training-{uuid.uuid4().hex[:8]}"
    data.write(data.address(name), lora.table_rows(7, 240, list(faults)))
    return TrainingRequest(name, data.address(name), leave_out=leave_out or [], step_seconds=0)


async def start(
    env: WorkflowEnvironment, queue: str, request: TrainingRequest
) -> WorkflowHandle[TrainingWorkflow, TrainingResult]:
    """Start a run.

    Args:
        env: The test's Temporal Service.
        queue: The task queue a training worker listens on.
        request: The run.

    Returns:
        The workflow's handle.
    """
    return await env.client.start_workflow(TrainingWorkflow.run, request, id=request.run_id, task_queue=queue)


async def finished(env: WorkflowEnvironment, queue: str, request: TrainingRequest) -> TrainingResult:
    """Run a training to the end.

    Args:
        env: The test's Temporal Service.
        queue: The task queue a training worker listens on.
        request: The run.

    Returns:
        Its result.
    """
    return await (await start(env, queue, request)).result()


def first_use(request: TrainingRequest, rows: list[int]) -> int:
    """Count the steps a run takes before the first one that trains on one of some rows.

    Args:
        request: The run.
        rows: The rows.

    Returns:
        The number of steps before that one.
    """
    plan = ActivityEnvironment().run(activities.plan_training, request)
    return next(number for number, step in enumerate(plan.steps) if set(step) & set(rows))


class Gate:
    """A ``train_steps`` that holds a run at one segment until the test lets it go, so a test can act in the middle.

    A segment that the run starts again while the gate is shut is held as well. A run that went on by itself could
    end before the test's next message, and a message to a run that has ended gets no answer on the test server.
    """

    def __init__(self, first: int) -> None:
        """Hold the run from the segment that begins with step ``first``."""
        self.first = first
        self.reached = threading.Event()
        self.open = threading.Event()

    def steps(self) -> list[Callable[..., Any]]:
        """List a worker's activities, with the held ``train_steps`` in place of the real one."""

        @activity.defn(name="train_steps")
        def train_steps(segment: Segment) -> Trained:
            """Train the segment, after waiting at the gate once the run has reached it."""
            if segment.first == self.first:
                self.reached.set()
            if self.reached.is_set():
                self.open.wait(timeout=20)
            return activities.train_steps(segment)

        return [train_steps if step is activities.train_steps else step for step in activities.ALL]


async def _is_set(event: threading.Event) -> bool:
    """Tell whether an event has happened, in a form ``until`` can ask again and again."""
    return event.is_set()


async def _answering(handle: WorkflowHandle[TrainingWorkflow, TrainingResult], choice: str) -> TrainingResult:
    """Give the same answer to every question a run asks, until it ends; return its result."""
    while True:
        description = await handle.describe()
        if description.status is not None and description.status.name != "RUNNING":
            return await handle.result()
        if await handle.query(TrainingWorkflow.awaiting):
            await handle.execute_update(TrainingWorkflow.decide, choice)
        await asyncio.sleep(0.05)


# ------------------------------------------------------------------------------------------------ the table


def test_every_change_of_the_table_is_a_version_and_an_older_version_reads_as_it_was() -> None:
    table, rows = data.address("versions"), lora.table_rows(7, 20, [Fault(4, 3, 1.0)])
    assert data.write(table, rows) == 0
    assert data.replace(table, lora.table_rows(7, 7, [])[4:]) == 1
    assert data.remove(table, Section(10, 5)) == 2
    assert data.read(table, 0) == {row["number"]: row for row in rows}
    assert data.read(table, 1) == {row["number"]: row for row in lora.table_rows(7, 20, [])}
    assert sorted(data.read(table, 2)) == [*range(10), *range(15, 20)]
    assert data.difference(table, 0, 2) == Difference(changed=[4, 5, 6], removed=[10, 11, 12, 13, 14])
    assert data.difference(table, 2, 0) == Difference(changed=[4, 5, 6], added=[10, 11, 12, 13, 14])
    assert data.history(table) == [
        "version 0: WRITE, 20 rows",
        "version 1: MERGE, 20 rows",
        "version 2: DELETE, 15 rows",
    ]
    listed = data.versions(table)
    assert [(entry["version"], entry["operation"], entry["rows"]) for entry in listed] == [
        (0, "WRITE", 20),
        (1, "MERGE", 20),
        (2, "DELETE", 15),
    ]
    assert listed[0]["written"] <= listed[1]["written"] <= listed[2]["written"]


def test_a_table_or_a_version_that_does_not_exist_is_said_to_be_not_there() -> None:
    table = data.address("short")
    data.write(table, lora.table_rows(7, 4, []))
    with pytest.raises(data.NotThereError, match="has no version 9"):
        data.read(table, 9)
    with pytest.raises(data.NotThereError, match="there is no table"):
        data.newest(data.address("nothing"))


def test_the_command_that_corrects_a_section_knows_the_right_rows_of_the_small_trainers_table() -> None:
    table = data.address("wrong")
    data.write(table, lora.table_rows(7, 20, [Fault(4, 3, 1.0)]))
    data.replace(table, data.right(table, Section(4, 3), seed=7))
    assert data.read(table, 1) == {row["number"]: row for row in lora.table_rows(7, 20, [])}


# ------------------------------------------------------------------------------------------------ the rule


class Told:
    """A trainer for the rule alone: the loss of a row is whatever its ``loss`` column says, and nothing is learned."""

    def load(self, request: TrainingRequest, checkpoint: str) -> None:
        """Take up a checkpoint, which is nothing here.

        Args:
            request: The run.
            checkpoint: The checkpoint's name.
        """

    def at_checkpoint(self, rows: list[Row]) -> list[float]:
        """Give each row's loss as the table has it.

        Args:
            rows: The rows.

        Returns:
            The loss of each row.
        """
        return [row["loss"] for row in rows]

    forward = at_checkpoint

    def learn(self) -> None:
        """Learn nothing."""

    def save(self) -> str:
        """Give the one name every checkpoint of this trainer has."""
        return "told"


def judged(losses: dict[int, float], suspects: list[int], rows: int = 120, without: int | None = None) -> list[int]:
    """Ask the rule which rows are bad, in a table whose other rows have the usual loss.

    Args:
        losses: The rows that are not usual, and their losses.
        suspects: The rows a step found far off.
        rows: How many rows the table has.
        without: A row that the table does not have.

    Returns:
        The rows of the bad sections.
    """
    table = {number: {"number": number, "loss": losses.get(number, 1.0)} for number in range(rows) if number != without}
    return ActivityEnvironment().run(activities.bad_sections, Told(), table, suspects, USUAL, 10.0)


def test_a_section_is_found_whole_from_any_one_of_its_rows() -> None:
    section = dict.fromkeys(range(50, 62), 6.0)
    assert judged(section, [55]) == judged(section, [50]) == judged(section, [61, 57]) == list(range(50, 62))


def test_a_row_that_is_only_hard_is_not_a_bad_section_and_one_that_is_far_enough_off_is() -> None:
    assert judged({30: 4.0}, [30]) == []
    assert judged({30: 7.0}, [30]) == [30]


def test_a_section_of_rows_that_are_each_a_little_off_is_found_by_what_they_sum_to() -> None:
    section = {**dict.fromkeys(range(40, 64), 2.2), 50: 2.6}
    assert all(loss < USUAL.loss + TRIGGER * USUAL.spread for number, loss in section.items() if number != 50)
    assert judged(section, [50]) == list(range(40, 64))


def test_a_few_good_rows_inside_a_section_do_not_end_it_and_many_do() -> None:
    bad = lambda *numbers: dict.fromkeys(numbers, 6.0)  # noqa: E731
    assert judged(bad(*range(50, 56), *range(58, 62)), [52]) == list(range(50, 62))
    assert judged(bad(*range(50, 56), *range(61, 67)), [52]) == list(range(50, 56))


def test_a_row_whose_loss_is_not_a_number_is_bad_by_itself() -> None:
    assert judged({30: math.nan}, [30]) == [30]
    assert judged({30: math.inf, 31: math.inf}, [30]) == [30, 31]


def test_a_section_ends_where_the_table_has_no_row_and_is_followed_only_so_far() -> None:
    assert judged(dict.fromkeys(range(50, 62), 6.0), [52], without=56) == list(range(50, 56))
    assert judged(dict.fromkeys(range(300), 6.0), [150], rows=300) == list(range(150 - REACH, 150 + REACH + 1))


def test_a_hard_row_next_to_a_section_that_is_left_out_already_is_not_added_to_it() -> None:
    table, section = data.address("told"), list(range(50, 62))
    losses = {**dict.fromkeys(section, 6.0), 48: 3.0}
    data.write(table, [{"number": number, "loss": losses.get(number, 1.0)} for number in range(120)])
    request = TrainingRequest("told", table)
    trainer.use(Told())
    alone = Segment(request, 0, "told", 1, [[48, 1, 2]], USUAL, left_out=section)
    assert ActivityEnvironment().run(activities.train_steps, alone).checkpoint == "told"
    unknown = Segment(request, 0, "told", 1, [[48, 1, 2]], USUAL)
    assert ActivityEnvironment().run(activities.train_steps, unknown).bad == list(range(48, 62)), "its first row, then"


def test_what_is_usual_is_not_moved_by_a_few_rows_that_are_far_off() -> None:
    usual = activities.usual_of([1.0, 1.1, 0.9, 1.2, 0.8, 1.0, 400.0, math.nan, math.inf])
    assert usual.loss == 1.0 and 0.1 < usual.spread < 0.2
    assert activities.usual_of([2.0, 2.0, 2.0]).spread > 0, (
        "rows that are all alike still have a spread to compare with"
    )


# ------------------------------------------------------------------------------------------------ the steps


def test_the_adapter_starts_as_no_change_to_the_model() -> None:
    weights, adapter = lora.frozen(7), lora.begin(7)
    row = lora.held_back(7)[0]
    error, _ = lora.error_of(weights, adapter, row)
    plain = [given - wanted for given, wanted in zip(lora.times(weights, row.question), row.answer, strict=True)]
    assert error == plain


def test_the_plan_fixes_the_version_and_the_rows_of_every_step_and_measures_what_is_usual() -> None:
    clean = ActivityEnvironment().run(activities.plan_training, run_of())
    faulty = ActivityEnvironment().run(activities.plan_training, run_of(SPOILED))
    assert clean.steps == faulty.steps and len(clean.steps) == 60
    assert sorted(row for step in clean.steps[:30] for row in step) == list(range(240)), "each round has every row once"
    assert clean.version == faulty.version == 0
    assert faulty.usual.loss < 1.5 * clean.usual.loss and faulty.usual.spread < 1.5 * clean.usual.spread


def test_a_segment_repeated_after_a_crash_writes_the_same_checkpoint_again(checkpoint_folder: Path) -> None:
    request = run_of()
    plan = ActivityEnvironment().run(activities.plan_training, request)
    segment = Segment(request, plan.version, plan.start, 1, plan.steps[:5], plan.usual)
    first = ActivityEnvironment().run(activities.train_steps, segment)
    again = ActivityEnvironment().run(activities.train_steps, segment)
    assert first.checkpoint == again.checkpoint and first.losses == again.losses and first.usual == again.usual
    assert sorted(file.stem for file in checkpoint_folder.iterdir()) == sorted([plan.start, first.checkpoint])


def test_a_checkpoint_holds_the_optimizer_and_comes_back_exactly() -> None:
    request = run_of()
    plan = ActivityEnvironment().run(activities.plan_training, request)
    trained = ActivityEnvironment().run(
        activities.train_steps, Segment(request, plan.version, plan.start, 1, plan.steps[:5], plan.usual)
    )
    adapter = checkpoints.load(trained.checkpoint)
    assert adapter.step == 5 and any(value for line in adapter.up_push for value in line)
    assert checkpoints.save(adapter) == trained.checkpoint


def test_a_segment_stops_before_it_learns_from_a_bad_section_and_saves_nothing(checkpoint_folder: Path) -> None:
    request = run_of(SPOILED)
    plan = ActivityEnvironment().run(activities.plan_training, request)
    meets = first_use(request, SPOILED.rows()) + 1
    trained = ActivityEnvironment().run(
        activities.train_steps, Segment(request, plan.version, plan.start, 1, plan.steps[:5], plan.usual)
    )
    assert trained.checkpoint is None and trained.spike_step == meets and trained.bad == SPOILED.rows()
    assert len(trained.losses) == meets - 1 and trained.spike_loss > plan.usual.loss + TRIGGER * plan.usual.spread
    assert [file.stem for file in checkpoint_folder.iterdir()] == [plan.start]


# ------------------------------------------------------------------------------------------------ the run


async def test_a_run_on_good_data_learns_and_never_goes_back(env: WorkflowEnvironment, worker: str) -> None:
    request = run_of()
    result = await finished(env, worker, request)
    before = ActivityEnvironment().run(activities.plan_training, request)
    assert result.steps == 60 and result.left_out == [] and result.rollbacks == []
    assert result.loss < 0.15 < 1.0 < ActivityEnvironment().run(activities.measure, request, before.start)


async def test_a_spoiled_section_is_left_out_and_the_adapter_is_the_one_a_run_without_it_makes(
    env: WorkflowEnvironment, worker: str
) -> None:
    result = await finished(env, worker, run_of(SPOILED))
    without = await finished(env, worker, run_of(SPOILED, leave_out=[SPOILED]))
    assert result.left_out == SPOILED.rows()
    assert len(result.rollbacks) == 1, "the whole section was found at the first step that met it"
    change = result.rollbacks[0]
    assert change.rows == SPOILED.rows() and change.why.startswith("the loss of a row is 40.5 at step")
    assert change.back_to % 5 == 0 and change.back_to <= change.at_step < change.back_to + 5
    assert without.rollbacks == []
    assert (result.checkpoint, result.loss) == (without.checkpoint, without.loss)


async def test_a_section_found_late_takes_the_run_back_to_before_its_first_use(
    env: WorkflowEnvironment, worker: str
) -> None:
    request = run_of(MILD)
    result = await finished(env, worker, request)
    without = await finished(env, worker, run_of(MILD, leave_out=[MILD]))
    assert result.left_out == MILD.rows()
    assert len(result.rollbacks) == 1
    change = result.rollbacks[0]
    assert change.at_step >= 20, "at first the adapter is further off than the rows are: their steps were kept"
    assert change.back_to == first_use(request, MILD.rows()) // 5 * 5, "and every step since the first was taken back"
    assert (result.checkpoint, result.loss) == (without.checkpoint, without.loss)


def test_a_plan_in_the_tables_order_takes_the_rows_as_they_come_in_every_round() -> None:
    request = run_of()
    request.in_order = True
    plan = ActivityEnvironment().run(activities.plan_training, request)
    assert plan.steps[:30] == plan.steps[30:] == [list(range(first, first + 8)) for first in range(0, 240, 8)]


async def test_read_in_the_tables_order_a_run_goes_back_only_to_the_checkpoint_before_the_section(
    env: WorkflowEnvironment, worker: str
) -> None:
    request, without = run_of(SPOILED), run_of(SPOILED, leave_out=[SPOILED])
    request.in_order = without.in_order = True
    request.rounds = without.rounds = 1
    handle = await start(env, worker, request)
    result = await handle.result()
    (change,) = result.rollbacks
    # Rows 100 to 111 come in step 13, so twelve steps were trained, and the ten before the last checkpoint stay.
    assert (change.rows, change.at_step, change.back_to) == (SPOILED.rows(), 12, 10)
    assert result.left_out == SPOILED.rows()
    assert result.checkpoint == (await finished(env, worker, without)).checkpoint
    record = await handle.query(TrainingWorkflow.record)
    assert record["table"] == request.table and (record["step"], record["steps"]) == (30, 30)
    assert [step for step, _ in record["checkpoints"]] == list(range(0, 31, 5))
    assert record["checkpoints"][-1][1] == result.checkpoint
    assert record["went_back"] == [
        {"why": change.why, "rows": SPOILED.rows(), "at_step": 12, "back_to": 10},
    ]


async def test_one_wrong_row_is_found_too_with_at_most_a_neighbour(env: WorkflowEnvironment, worker: str) -> None:
    request = run_of(LATE)
    result = await finished(env, worker, request)
    assert LATE.first in result.left_out and len(result.left_out) <= 2
    without = await finished(env, worker, run_of(LATE, leave_out=[Section(result.left_out[0], len(result.left_out))]))
    assert [(change.rows, change.back_to) for change in result.rollbacks] == [
        (result.left_out, first_use(request, result.left_out) // 5 * 5)
    ]
    assert (result.checkpoint, result.loss) == (without.checkpoint, without.loss)


async def test_a_row_whose_loss_is_not_a_number_is_left_out_and_the_run_goes_on(
    env: WorkflowEnvironment, worker: str
) -> None:
    name, rows = f"training-{uuid.uuid4().hex[:8]}", lora.table_rows(7, 240, [])
    rows[100] = {**rows[100], lora.ANSWER[0]: math.inf}
    data.write(data.address(name), rows)
    result = await finished(env, worker, TrainingRequest(name, data.address(name), step_seconds=0))
    assert result.left_out == [100] and result.steps == 60
    assert [change.why.split(" at step")[0] for change in result.rollbacks] == ["the loss of a row is not a number"]


async def test_rows_a_person_names_late_give_the_adapter_of_a_run_that_never_had_them(env: WorkflowEnvironment) -> None:
    gate, request = Gate(first=21), run_of(OFF)
    async with training_worker(env, gate.steps()) as queue:
        handle = await start(env, queue, request)
        assert await until(lambda: _is_set(gate.reached))
        answer = await handle.execute_update(TrainingWorkflow.take_out, Section(OFF.first, OFF.count))
        gate.open.set()
        result = await handle.result()
        without = await finished(env, queue, run_of(OFF, leave_out=[OFF]))
        untouched = await finished(env, queue, run_of(OFF))
        await Replayer(workflows=[TrainingWorkflow]).replay_workflow(await handle.fetch_history())
    back_to = first_use(request, OFF.rows()) // 5 * 5
    assert (
        answer == f"rows 40 to 63 are left out; the run goes back from step 20 to the checkpoint after step {back_to}"
    )
    assert [(change.why, change.at_step, change.back_to) for change in result.rollbacks] == [
        ("a person named them", 20, back_to)
    ]
    assert result.left_out == OFF.rows()
    assert (result.checkpoint, result.loss) == (without.checkpoint, without.loss)
    assert untouched.rollbacks == [] and untouched.checkpoint != result.checkpoint, "the run alone never noticed"


async def test_rows_named_before_any_kept_step_used_them_take_nothing_back(env: WorkflowEnvironment) -> None:
    gate, request = Gate(first=1), run_of(OFF)
    async with training_worker(env, gate.steps()) as queue:
        handle = await start(env, queue, request)
        assert await until(lambda: _is_set(gate.reached))
        answer = await handle.execute_update(TrainingWorkflow.take_out, Section(OFF.first, OFF.count))
        gate.open.set()
        result = await handle.result()
        without = await finished(env, queue, run_of(OFF, leave_out=[OFF]))
    assert answer == "rows 40 to 63 are left out from here on; no step that is kept had trained on them"
    assert [(change.at_step, change.back_to) for change in result.rollbacks] == [(0, 0)]
    assert result.checkpoint == without.checkpoint


async def test_a_section_that_is_not_in_the_data_or_is_left_out_already_is_refused(env: WorkflowEnvironment) -> None:
    gate = Gate(first=1)
    async with training_worker(env, gate.steps()) as queue:
        handle = await start(env, queue, run_of(leave_out=[Section(10, 5)]))
        assert await until(lambda: _is_set(gate.reached))
        for section in (Section(236, 8), Section(-1, 2), Section(5, 0), Section(11, 3)):
            with pytest.raises(WorkflowUpdateFailedError):
                await handle.execute_update(TrainingWorkflow.take_out, section)
        gate.open.set()
        result = await handle.result()
    assert result.left_out == [10, 11, 12, 13, 14] and result.rollbacks == []


async def test_a_run_that_went_back_replays_from_its_history(env: WorkflowEnvironment, worker: str) -> None:
    handle = await start(env, worker, run_of(SPOILED))
    await handle.result()
    await Replayer(workflows=[TrainingWorkflow]).replay_workflow(await handle.fetch_history())


async def test_the_steps_that_train_go_to_the_workers_that_have_a_trainer(env: WorkflowEnvironment) -> None:
    trainers = f"training-test-trainers-{uuid.uuid4().hex[:8]}"
    steps = [activities.plan_training, activities.train_steps, activities.measure]
    request = run_of(SPOILED)
    request.steps_queue = trainers
    with ThreadPoolExecutor(max_workers=4) as pool:
        async with (
            training_worker(env, [activities.compare_versions]) as queue,
            Worker(env.client, task_queue=trainers, activities=steps, activity_executor=pool),
        ):
            handle = await start(env, queue, request)
            result = await asyncio.wait_for(handle.result(), timeout=60)
            history = await handle.fetch_history()
    asked = {
        event.activity_task_scheduled_event_attributes.task_queue.name
        for event in history.events
        if event.HasField("activity_task_scheduled_event_attributes")
    }
    assert asked == {trainers} and result.left_out == SPOILED.rows()


# ------------------------------------------------------------------------------------------------ the data moves


async def test_a_run_keeps_to_its_version_whatever_is_written_to_the_table(env: WorkflowEnvironment) -> None:
    gate, request = Gate(first=21), run_of(OFF)
    async with training_worker(env, gate.steps()) as queue:
        handle = await start(env, queue, request)
        assert await until(lambda: _is_set(gate.reached))
        assert data.remove(request.table, Section(0, 100)) == 1
        gate.open.set()
        result = await handle.result()
        untouched = await finished(env, queue, run_of(OFF))
    assert result.version == 0 and result.rollbacks == []
    assert (result.checkpoint, result.loss) == (untouched.checkpoint, untouched.loss)


async def test_moving_to_the_corrected_version_gives_the_adapter_of_a_run_on_data_that_was_right_all_along(
    env: WorkflowEnvironment,
) -> None:
    gate, request = Gate(first=21), run_of(OFF)
    async with training_worker(env, gate.steps()) as queue:
        handle = await start(env, queue, request)
        assert await until(lambda: _is_set(gate.reached))
        corrected = data.replace(request.table, data.right(request.table, OFF, seed=7))
        answer = await handle.execute_update(TrainingWorkflow.use_version, corrected)
        gate.open.set()
        result = await handle.result()
        right = await finished(env, queue, run_of())
        await Replayer(workflows=[TrainingWorkflow]).replay_workflow(await handle.fetch_history())
    back_to = first_use(request, OFF.rows()) // 5 * 5
    assert answer == (
        "version 1: 24 changed, 0 removed, 0 added; "
        f"the run goes back from step 20 to the checkpoint after step {back_to}"
    )
    assert [(change.why, change.rows, change.at_step, change.back_to) for change in result.rollbacks] == [
        ("the data moved from version 0 to version 1", OFF.rows(), 20, back_to)
    ]
    assert result.version == 1 and result.left_out == []
    assert (result.checkpoint, result.loss) == (right.checkpoint, right.loss)


async def test_rows_the_run_left_out_are_trained_on_again_once_a_version_corrects_them(
    env: WorkflowEnvironment,
) -> None:
    gate, request = Gate(first=21), run_of(SPOILED)
    async with training_worker(env, gate.steps()) as queue:
        handle = await start(env, queue, request)
        assert await until(lambda: _is_set(gate.reached))
        assert (await handle.query(TrainingWorkflow.progress))["left_out"] == SPOILED.rows()
        corrected = data.replace(request.table, data.right(request.table, SPOILED, seed=7))
        await handle.execute_update(TrainingWorkflow.use_version, corrected)
        gate.open.set()
        result = await handle.result()
        right = await finished(env, queue, run_of())
    back_to = first_use(request, SPOILED.rows()) // 5 * 5
    assert [(change.rows, change.at_step, change.back_to) for change in result.rollbacks[1:]] == [
        (SPOILED.rows(), 20, back_to)
    ]
    assert result.version == 1 and result.left_out == [], "the rows are good now, and no step is without them"
    assert (result.checkpoint, result.loss) == (right.checkpoint, right.loss)


async def test_moving_to_a_version_without_a_section_gives_the_adapter_of_a_run_that_left_it_out(
    env: WorkflowEnvironment,
) -> None:
    gate, request = Gate(first=21), run_of(OFF)
    async with training_worker(env, gate.steps()) as queue:
        handle = await start(env, queue, request)
        assert await until(lambda: _is_set(gate.reached))
        answer = await handle.execute_update(TrainingWorkflow.use_version, data.remove(request.table, OFF))
        gate.open.set()
        result = await handle.result()
        without = await finished(env, queue, run_of(OFF, leave_out=[OFF]))
    assert answer.startswith("version 1: 0 changed, 24 removed, 0 added; the run goes back from step 20")
    assert result.version == 1 and result.left_out == [], "the rows are gone from the data, not left out by the run"
    assert (result.checkpoint, result.loss) == (without.checkpoint, without.loss)


async def test_moving_to_another_version_and_back_changes_nothing(env: WorkflowEnvironment) -> None:
    gate, request = Gate(first=21), run_of(OFF)
    async with training_worker(env, gate.steps()) as queue:
        handle = await start(env, queue, request)
        assert await until(lambda: _is_set(gate.reached))
        await handle.execute_update(TrainingWorkflow.use_version, data.remove(request.table, OFF))
        answer = await handle.execute_update(TrainingWorkflow.use_version, 0)
        gate.open.set()
        result = await handle.result()
        untouched = await finished(env, queue, run_of(OFF))
    assert answer.startswith("version 0: 0 changed, 0 removed, 24 added")
    assert result.version == 0 and len(result.rollbacks) == 2
    assert (result.checkpoint, result.loss) == (untouched.checkpoint, untouched.loss)


async def test_a_version_that_does_not_exist_or_is_read_already_is_refused_and_the_run_goes_on(
    env: WorkflowEnvironment,
) -> None:
    gate, request = Gate(first=1), run_of()
    async with training_worker(env, gate.steps()) as queue:
        handle = await start(env, queue, request)
        assert await until(lambda: _is_set(gate.reached))
        for version in (9, 0):
            with pytest.raises(WorkflowUpdateFailedError):
                await handle.execute_update(TrainingWorkflow.use_version, version)
        gate.open.set()
        result = await handle.result()
        untouched = await finished(env, queue, run_of())
    assert result.version == 0 and result.rollbacks == [] and result.checkpoint == untouched.checkpoint


async def test_a_table_that_is_not_there_ends_the_run_at_once(env: WorkflowEnvironment, worker: str) -> None:
    request = TrainingRequest(f"training-{uuid.uuid4().hex[:8]}", data.address("nothing"), step_seconds=0)
    with pytest.raises(WorkflowFailureError) as failure:
        await finished(env, worker, request)
    assert "there is no table" in str(failure.value.cause.cause)


# ------------------------------------------------------------------------------------------------ a person decides


class FallingApart(Small):
    """A small trainer whose adapter falls apart: after twelve steps no loss is a number any more."""

    def forward(self, rows: list[Row]) -> list[float]:
        """Measure a step's rows, and give no number once twelve steps are taken.

        Args:
            rows: The rows of one step.

        Returns:
            The loss of each row, or as many values that are not numbers.
        """
        losses = super().forward(rows)
        assert self._now is not None
        return losses if self._now.step < 12 else [math.nan for _ in losses]


async def test_a_loss_that_is_not_a_number_with_no_row_to_blame_ends_the_run_and_names_the_last_good_checkpoint(
    env: WorkflowEnvironment, worker: str
) -> None:
    trainer.use(FallingApart())
    with pytest.raises(WorkflowFailureError) as failure:
        await finished(env, worker, run_of())
    message = str(failure.value.cause)
    assert "the loss of a row is not a number at step 13, and no row explains it" in message
    assert "the last good checkpoint is" in message and message.endswith("after step 10")


async def test_a_run_that_would_leave_out_too_much_of_the_data_asks_and_stops_when_told(
    env: WorkflowEnvironment, worker: str
) -> None:
    handle = await start(env, worker, run_of(Fault(60, 100, 40.0)))
    question = await until(lambda: handle.query(TrainingWorkflow.awaiting))
    assert question["options"] == ["go on", "stop"] and "more than 25% of the data" in question["question"]
    assert (await handle.query(TrainingWorkflow.progress))["left_out"] == [], "nothing is left out before the answer"
    await handle.execute_update(TrainingWorkflow.decide, "stop")
    with pytest.raises(WorkflowFailureError) as failure:
        await handle.result()
    assert "the last good checkpoint is" in str(failure.value.cause)


async def test_a_run_told_to_go_on_leaves_out_the_large_section_and_ends(env: WorkflowEnvironment, worker: str) -> None:
    handle = await start(env, worker, run_of(Fault(60, 100, 40.0)))
    result = await _answering(handle, "go on")
    assert result.left_out == list(range(60, 160)) and result.steps == 60
