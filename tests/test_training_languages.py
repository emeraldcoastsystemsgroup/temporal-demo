"""The training workflow written in other languages, against the one in Python: the same steps, and the same adapter.

``typescript/training/src/workflows.ts`` holds the workflow in TypeScript, and ``java/training/src/main/java/training``
holds it in Java. Every workflow calls the Python steps, so a run of one and a run of another must end on a checkpoint
of the same name, which is a hash of its contents.

Each test runs once for each language. A language needs its runtime and its built worker: Node.js, with
``npm install`` and ``npm run build`` in ``typescript/training``; Java, with ``gradle installDist`` in
``java/training``. Where either is missing, the tests of that language are skipped and say so.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import dataclasses
import os
import shutil
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from temporalio import activity
from temporalio.client import WorkflowFailureError, WorkflowHandle
from temporalio.converter import value_to_type
from temporalio.testing import WorkflowEnvironment

from training import activities, data
from training.shared import Fault, Section, Segment, Trained, TrainingRequest, TrainingResult
from training.workflows import TrainingWorkflow

from .chats import until
from .test_training import OFF, SPOILED, Gate, checkpoint_folder, finished, run_of, training_worker  # noqa: F401

TYPESCRIPT = Path(__file__).parent.parent / "typescript" / "training"
JAVA = Path(__file__).parent.parent / "java" / "training"
"""The folders that hold the workflow in the other languages."""


@dataclass(frozen=True)
class Language:
    """One language the workflow is written in, besides Python.

    Attributes:
        name: What the language is called.
        program: The program that runs its worker.
        built: A file that is there once the worker is built.
        arguments: What the program is given to run the worker.
        queue: The variable of the environment that names the worker's task queue.
        needs: What to do where the program or the built worker is missing.
    """

    name: str
    program: str
    built: Path
    arguments: tuple[str, ...]
    queue: str
    needs: str

    @property
    def missing(self) -> bool:
        """Whether its worker cannot be run here."""
        return shutil.which(self.program) is None or not self.built.exists()


JAVA_BUILT = JAVA / "build" / "install" / "training-workflow" / "lib"
"""Where ``gradle installDist`` puts the worker in Java and the libraries it needs."""

LANGUAGES = [
    Language(
        "typescript",
        "node",
        TYPESCRIPT / "lib" / "worker.js",
        (str(TYPESCRIPT / "lib" / "worker.js"),),
        "TRAINING_TS_QUEUE",
        "needs Node.js, and `npm install` and `npm run build` in typescript/training",
    ),
    Language(
        "java",
        "java",
        JAVA_BUILT / "training-workflow-1.0.0.jar",
        ("-cp", str(JAVA_BUILT / "*"), "training.TrainingWorker"),
        "TRAINING_JAVA_QUEUE",
        "needs Java, and `gradle installDist` in java/training",
    ),
]
"""The languages, each with the way its worker is started."""


@pytest.fixture(scope="module", params=LANGUAGES, ids=lambda language: language.name)
async def other(request: pytest.FixtureRequest, env: WorkflowEnvironment) -> AsyncIterator[str]:
    """Run the worker of the workflow in one other language for the tests of this file; yields its task queue."""
    language: Language = request.param
    if language.missing:
        pytest.skip(language.needs)
    queue = f"training-{language.name}-test-{uuid.uuid4().hex[:8]}"
    settings = {"TEMPORAL_ADDRESS": env.client.service_client.config.target_host, language.queue: queue}
    process = await asyncio.create_subprocess_exec(
        shutil.which(language.program) or language.program,
        *language.arguments,
        env={**os.environ, **settings},
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    assert process.stdout is not None
    said = b""
    while b"polling task queue" not in said:
        line = await asyncio.wait_for(process.stdout.readline(), 60)
        assert line, f"the worker ended before it listened: {said.decode()}"
        said += line
    rest = asyncio.ensure_future(process.stdout.read())  # what it says later must not fill the pipe
    try:
        yield queue
    finally:
        process.kill()
        await process.wait()
        rest.cancel()


async def start(
    env: WorkflowEnvironment, other: str, steps: str, request: TrainingRequest
) -> WorkflowHandle[Any, TrainingResult]:
    """Start a run of the workflow in the other language.

    Args:
        env: The test's Temporal Service.
        other: The task queue of the worker in that language.
        steps: The task queue of the Python worker that has the steps.
        request: The run.

    Returns:
        The workflow's handle.
    """
    return await env.client.start_workflow(
        "TrainingWorkflow", args=[request, steps], id=request.run_id, task_queue=other, result_type=TrainingResult
    )


async def test_a_bad_section_is_found_and_left_out_exactly_as_the_python_workflow_does_it(
    env: WorkflowEnvironment, other: str
) -> None:
    async with training_worker(env, activities.ALL) as queue:
        handle = await start(env, other, queue, run_of(SPOILED))
        result = await handle.result()
        record = await handle.query("record")
        again = run_of(SPOILED)
        python = await finished(env, queue, again)
        python_record = await env.client.get_workflow_handle(again.run_id).query(TrainingWorkflow.record)
    assert result.left_out == SPOILED.rows() and result.steps == 60
    assert result == python, "the same adapter, the same loss, and the same account of going back"
    assert {**record, "table": ""} == {**python_record, "table": ""}
    assert await handle.query("stage") == "step 60 of 60, on version 0 of the data; 12 rows left out"


async def test_the_trainer_is_told_the_same_numbers_to_the_last_bit(env: WorkflowEnvironment, other: str) -> None:
    told: dict[str, list[tuple[int, float, float]]] = {}

    @activity.defn(name="train_steps")
    def train_steps(segment: Segment) -> Trained:
        """Train the segment, and keep what the workflow said the loss of a row usually is."""
        usual = (segment.first, segment.usual.loss, segment.usual.spread)
        told.setdefault(segment.request.run_id, []).append(usual)
        return activities.train_steps(segment)

    steps = [train_steps if step is activities.train_steps else step for step in activities.ALL]
    async with training_worker(env, steps) as queue:
        ours, theirs = run_of(SPOILED), run_of(SPOILED)
        await (await start(env, other, queue, ours)).result()
        await finished(env, queue, theirs)
    # An average over three checkpoints is where the languages differ: Python's sum keeps what an addition rounds
    # away, and a plain loop does not.
    assert len(told[ours.run_id]) > 12, "segments past the third checkpoint were trained"
    assert told[ours.run_id] == told[theirs.run_id]


async def test_a_loss_of_four_digits_is_written_as_python_writes_it(env: WorkflowEnvironment, other: str) -> None:
    far = Fault(100, 12, 4000.0)
    async with training_worker(env, activities.ALL) as queue:
        result = await (await start(env, other, queue, run_of(far))).result()
        python = await finished(env, queue, run_of(far))
    # JavaScript's and Java's own ways of writing three digits give 4000 or 4.0E3 here.
    assert "e+03 at step" in python.rollbacks[0].why
    assert result == python


async def test_a_field_the_other_language_does_not_know_reaches_the_steps_as_it_came(
    env: WorkflowEnvironment, other: str
) -> None:
    arrived: list[dict[str, Any]] = []

    @activity.defn(name="measure")
    def measure(request: dict[str, Any], checkpoint: str) -> float:
        """Measure the adapter, and keep the request as the workflow handed it on."""
        arrived.append(request)
        return activities.measure(value_to_type(TrainingRequest, request), checkpoint)

    steps = [measure if step is activities.measure else step for step in activities.ALL]
    async with training_worker(env, steps) as queue:
        request = run_of()
        newer = {**dataclasses.asdict(request), "added_later": {"by": "a newer Python side"}}
        result: TrainingResult = await env.client.execute_workflow(
            "TrainingWorkflow", args=[newer, queue], id=request.run_id, task_queue=other, result_type=TrainingResult
        )
    # The last step of the run still gets the field, though the workflow kept the request for sixty steps.
    assert result.steps == 60 and arrived[-1] == newer


async def test_rows_a_person_names_late_give_the_adapter_of_a_python_run_that_never_had_them(
    env: WorkflowEnvironment, other: str
) -> None:
    gate = Gate(first=21)
    async with training_worker(env, gate.steps()) as queue:
        handle = await start(env, other, queue, run_of(OFF))
        assert await asyncio.to_thread(gate.reached.wait, 30)
        answer = await handle.execute_update("take_out", Section(OFF.first, OFF.count))
        gate.open.set()
        result = await handle.result()
        without = await finished(env, queue, run_of(OFF, leave_out=[OFF]))
    assert answer.startswith("rows 40 to 63 are left out; the run goes back from step 20 to the checkpoint after step")
    assert [(change.why, change.at_step) for change in result.rollbacks] == [("a person named them", 20)]
    assert result.left_out == OFF.rows()
    assert (result.checkpoint, result.loss) == (without.checkpoint, without.loss)


async def test_a_corrected_table_gives_the_adapter_of_a_python_run_on_data_that_was_right_all_along(
    env: WorkflowEnvironment, other: str
) -> None:
    gate, request = Gate(first=21), run_of(OFF)
    async with training_worker(env, gate.steps()) as queue:
        handle = await start(env, other, queue, request)
        assert await asyncio.to_thread(gate.reached.wait, 30)
        corrected = data.replace(request.table, data.right(request.table, OFF, seed=7))
        answer = await handle.execute_update("use_version", corrected)
        gate.open.set()
        result = await handle.result()
        right = await finished(env, queue, run_of())
    assert answer.startswith("version 1: 24 changed, 0 removed, 0 added; the run goes back from step 20")
    assert [(change.why, change.rows) for change in result.rollbacks] == [
        ("the data moved from version 0 to version 1", OFF.rows())
    ]
    assert result.version == 1 and result.left_out == []
    assert (result.checkpoint, result.loss) == (right.checkpoint, right.loss)


async def test_a_run_that_would_leave_out_too_much_asks_a_person_and_stops_when_told(
    env: WorkflowEnvironment, other: str
) -> None:
    async with training_worker(env, activities.ALL) as queue:
        handle = await start(env, other, queue, run_of(Fault(60, 100, 40.0)))
        question = await until(lambda: handle.query("awaiting"))
        assert question["options"] == ["go on", "stop"] and "more than 25% of the data" in question["question"]
        assert await handle.execute_update("decide", "stop") == "recorded: stop"
        with pytest.raises(WorkflowFailureError) as failure:
            await handle.result()
    assert "the last good checkpoint is" in str(failure.value.cause)
