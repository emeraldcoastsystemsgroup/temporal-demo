"""A model's training run on a page: bad data found, data corrected, rows taken out, and a trainer that dies.

Every run trains for real. Where ``.env`` names a Python with ``torch``, ``transformers`` and ``peft``
(``demo.workers.OWN_PYTHON``), the trainer is a LoRA on a language model on the graphics card. Where it names none,
the small trainer in plain Python takes the same steps from the same workflow, and the run says so. The graphics card
is not used unless a person has switched it on, because a model loaded onto a card that other programs fill can push
them off it.

The rows are read in the table's order, as data that arrives over time is read. A section that is wrong is then first
used in the middle of a run, and going back past it keeps what was trained before. Where a run had to go back, a
second run is trained that never had the problem, and the two adapters are compared by their names: a checkpoint's
name is a hash of its contents.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from temporalio.client import WorkflowHandle, WorkflowQueryFailedError
from temporalio.service import RPCError

from training import data, dolly, lora
from training.shared import GPU_TASK_QUEUE, Fault, Row, Section, TrainingRequest, TrainingResult
from training.start import start_run
from training.workflows import TrainingWorkflow

from ..workers import OWN_PYTHON, python_for
from .base import Run, Stage

Handle = WorkflowHandle[TrainingWorkflow, TrainingResult]
"""A training run that was started."""

Meanwhile = Callable[[Handle], Awaitable[None]]
"""What happens to a run while it trains: the data is corrected, rows are named, or its trainer is killed."""


@dataclass(frozen=True)
class Size:
    """How large the page's runs are with one trainer, and where their faults lie.

    Attributes:
        kind: The kind of worker that trains.
        queue: The task queue of those workers, or None for the workflow's own.
        rows: How many rows the table has. A step trains on eight of them.
        steps_per_checkpoint: The steps between two checkpoints.
        step_seconds: How long a step may take.
        bad: The section that is far off.
        mild: The section that is a little wrong.
        named: The rows a person takes out.
        late: How many steps are kept when the data is corrected, rows are named or the trainer is killed.

    """

    kind: str
    queue: str | None
    rows: int
    steps_per_checkpoint: int
    step_seconds: float
    bad: Section
    mild: Section
    named: Section
    late: int

    @property
    def text(self) -> bool:
        """Whether the rows are instructions and answers for a language model."""
        return self.queue is not None


REAL = Size("training-gpu", GPU_TASK_QUEUE, 512, 8, 2.0, Section(300, 12), Section(296, 24), Section(280, 24), 48)
"""A LoRA on a language model: 64 steps in the table's order, and a checkpoint every 8."""

SMALL = Size("training", None, 240, 5, 0.5, Section(100, 12), Section(96, 24), Section(100, 24), 20)
"""The small trainer: 30 steps in the table's order, and a checkpoint every 5."""

SWITCH = OWN_PYTHON[REAL.kind]
"""The setting that switches the trainer on the graphics card on, by naming its Python."""

SEED = 7
"""What every run on the page draws its adapter's first numbers from, so that two runs can be compared."""

FAR_OFF, A_LITTLE_OFF = 40.0, 1.0
"""How far the answers of the small trainer's rows are shifted in a section that is wrong."""

WRONG = {
    (True, "bad"): "{count} answers, {rows}, are junk: bytes that were exported as text.",
    (True, "mild"): "{count} answers, {rows}, belong to the row after: an export lost a line.",
    (False, "bad"): "The answers of {rows} are far off.",
    (False, "mild"): "The answers of {rows} are a little off.",
}
"""What is wrong with a section, in words, by whether the rows are text and by the fault."""

AGAIN = "-again"
"""How the name of the run that is trained for comparison ends."""

COLUMNS = ["Run", "Steps trained", "Rows left out", "Adapter", "Loss held back"]
"""The headings of the table a run ends with."""

ASK_WITHIN = 3
"""How long a run may take to answer a question, in seconds. While its worker is dead it does not answer."""

LOADS_WITHIN = 300
"""How long the worker with the graphics card may take to load the model, in seconds."""

REACHED_WITHIN = 600
"""How long a run may take to keep the steps after which something happens to it, in seconds."""

GONE_FOR = 30
"""How long a run may be without a worker that trains, in seconds. Then its demonstration ends and says so."""

_on_the_card: set[str] = set()
"""The runs of this page that use the worker with the graphics card now. It is stopped when the last one ends."""

_stopping: set[int] = set()
"""The workers with the graphics card that were asked to stop and are not gone yet, by their process ids."""


# ------------------------------------------------------------------------------------------------ the trainer


@asynccontextmanager
async def _trainer(stage: Stage, run: Run, params: dict[str, Any]) -> AsyncIterator[Size]:
    """Choose the trainer that is switched on, start its workers, and free the graphics card afterwards."""
    python = python_for(REAL.kind)
    there = bool(python) and Path(python).exists()
    real = there if params.get("real") is None else bool(params["real"])
    size = REAL if real else SMALL
    if "step_seconds" in params:
        size = dataclasses.replace(size, step_seconds=float(params["step_seconds"]))
    stage.workers_ready(run, "training")
    if not real:
        why = ""
        if not python:
            why = f", because the one on the graphics card is switched off: .env names no Python as {SWITCH}"
        elif not there:
            why = f", because no Python with torch, transformers and peft is at {python}"
        run.say(
            f"Trainer: the small one, a LoRA of rank 2 in plain Python{why}. The workflow, its steps and the Delta "
            "Lake table are the same as for a language model; docs/TRAINING.md says how to train one here."
        )
        yield size
        return
    _on_the_card.add(run.id)
    try:
        await _card_ready(stage, run)
        run.say("Trainer: a LoRA on a language model, on this computer's graphics card.")
        yield size
    finally:
        _on_the_card.discard(run.id)
        mine = [worker for worker in stage.pool.live() if worker.kind == REAL.kind and worker.managed]
        if mine and not _on_the_card:
            # The next run must not take a worker that is on its way out for one that trains.
            _stopping.update(worker.pid for worker in mine)
            for worker in mine:
                stage.pool.stop(worker.pid)
            await _gone(stage)
            run.say("Stopped the worker with the graphics card: the card's memory is free again.")


async def _gone(stage: Stage) -> None:
    """Wait until the workers that were asked to stop are gone. One that takes too long is no longer waited for."""
    deadline = time.monotonic() + GONE_FOR
    while time.monotonic() < deadline and _stopping & {worker.pid for worker in stage.pool.live()}:
        await asyncio.sleep(0.2)
    _stopping.clear()


async def _card_ready(stage: Stage, run: Run) -> None:
    """Start the worker with the graphics card if none runs, and wait until it has loaded the model."""
    await _gone(stage)
    began = time.time()
    if not stage.pool.ensure(REAL.kind):
        return
    run.say("Started a worker with the graphics card. It loads the model before it takes a step.", "step")
    told, deadline = False, time.monotonic() + LOADS_WITHIN
    while time.monotonic() < deadline:
        lines = [
            str(line["text"])
            for line in list(stage.pool.console)
            if line["kind"] == REAL.kind and isinstance(line["t"], float) and line["t"] >= began
        ]
        if not told and (loading := [line for line in lines if line.startswith("loading ")]):
            run.say(f"The worker says: {loading[0]}.")
            told = True
        if any("polling task queue" in line for line in lines):
            return
        if not any(worker.kind == REAL.kind for worker in stage.pool.live()):
            said = " / ".join(lines[-3:]) or "it said nothing"
            raise RuntimeError(f"the worker with the graphics card stopped before it could train: {said}")
        await asyncio.sleep(0.5)
    raise TimeoutError(f"the worker with the graphics card did not load the model within {LOADS_WITHIN} s")


# ------------------------------------------------------------------------------------------------ a run


def _span(rows: Section | list[int]) -> str:
    """Name some rows as the page does: ``rows 300 to 311``."""
    numbers = rows.rows() if isinstance(rows, Section) else sorted(rows)
    if not numbers:
        return "no rows"
    if numbers == list(range(numbers[0], numbers[-1] + 1)):
        return f"rows {numbers[0]} to {numbers[-1]}" if len(numbers) > 1 else f"row {numbers[0]}"
    return f"{len(numbers)} rows between row {numbers[0]} and row {numbers[-1]}"


def _rows(size: Size, fault: str) -> list[Row]:
    """Make the rows of a table, with one section wrong when a fault is named."""
    if size.text:
        rows = dolly.rows(size.rows)
        if fault == "bad":
            return dolly.with_junk(rows, size.bad)
        return dolly.with_swapped(rows, size.mild) if fault == "mild" else rows
    faults = {
        "bad": [Fault(size.bad.first, size.bad.count, FAR_OFF)],
        "mild": [Fault(size.mild.first, size.mild.count, A_LITTLE_OFF)],
    }
    return lora.table_rows(SEED, size.rows, faults.get(fault, []))


def _request(size: Size, name: str, table: str, **more: Any) -> TrainingRequest:
    """Make a run of the page's size: one round through the table, in its order."""
    return TrainingRequest(
        name,
        table,
        seed=SEED,
        rounds=1,
        steps_per_checkpoint=size.steps_per_checkpoint,
        step_seconds=size.step_seconds,
        steps_queue=size.queue,
        in_order=True,
        **more,
    )


async def _table(run: Run, size: Size, fault: str = "") -> TrainingRequest:
    """Write a run's table, as the people who look after the data would, and say what is in it."""
    name = f"training-{time.strftime('%H%M%S')}-{uuid.uuid4().hex[:4]}"
    rows = await asyncio.to_thread(_rows, size, fault)
    await asyncio.to_thread(data.write, data.address(name), rows)
    said = f"Wrote {len(rows)} rows to a Delta Lake table. This is its version 0."
    if fault:
        section = size.mild if fault == "mild" else size.bad
        said += " " + WRONG[size.text, fault].format(count=section.count, rows=_span(section))
    run.say(said, "step")
    return _request(size, name, data.address(name))


def _say_found(run: Run, back: dict[str, Any]) -> None:
    """Say what a run found by itself, and how far it went back for it."""
    if not str(back["why"]).startswith("the loss"):
        return  # a person named the rows, or the data moved: the run's own answer was said already
    found = f"The run found a bad section: {back['why']}. It leaves {_span(back['rows'])} out"
    if back["at_step"] == back["back_to"]:
        run.say(f"{found}, and no step has to be trained again.", "warn")
    else:
        again = back["at_step"] - back["back_to"]
        run.say(f"{found}, and trains {again} steps again, from the checkpoint after step {back['back_to']}.", "warn")


class Drawing:
    """A run as the page draws it while it trains: the steps it has kept, and what it found by itself."""

    def __init__(self, run: Run, handle: Handle) -> None:
        """Begin to draw a run that was just started.

        Args:
            run: The run to narrate on the page.
            handle: The training run.
        """
        self.run, self.handle = run, handle
        self.began = time.monotonic()
        self.told = 0

    async def show(self) -> None:
        """Draw how many steps the run has kept, and say what it found since the last time."""
        record = await asyncio.wait_for(self.handle.query(TrainingWorkflow.record), ASK_WITHIN)
        seconds = time.monotonic() - self.began
        self.run.draw(steps_kept=record["step"])
        if record["steps"]:
            self.run.progress = {
                "done": record["step"],
                "total": record["steps"],
                "unit": "steps kept",
                "elapsed": round(seconds, 1),
                "per_second": round(record["step"] / max(seconds, 0.1), 1),
            }
        for back in record["went_back"][self.told :]:
            _say_found(self.run, back)
        self.told = len(record["went_back"])

    async def watch(self, stage: Stage, kind: str) -> None:
        """Draw the run second by second until this is cancelled, and end it when no worker is left to train.

        Args:
            stage: The client, the workers and the helpers that demonstrations share.
            kind: The kind of worker that trains.

        Raises:
            RuntimeError: No worker of that kind has run for a while.
        """
        trained = time.monotonic()
        while True:
            # While its worker is dead, a run does not answer. One of the demonstrations kills it.
            with contextlib.suppress(RPCError, TimeoutError, WorkflowQueryFailedError):
                await self.show()
            if any(worker.kind == kind for worker in stage.pool.live()):
                trained = time.monotonic()
            elif time.monotonic() - trained > GONE_FOR:
                raise RuntimeError(f"no {kind} worker has run for {GONE_FOR} s, so the run waits; its console says why")
            await asyncio.sleep(1)


async def _when_kept(handle: Handle, steps: int) -> None:
    """Wait until a run has kept this many steps."""
    deadline = time.monotonic() + REACHED_WITHIN
    while time.monotonic() < deadline:
        with contextlib.suppress(RPCError, TimeoutError, WorkflowQueryFailedError):
            if (await asyncio.wait_for(handle.query(TrainingWorkflow.progress), ASK_WITHIN))["step"] >= steps:
                return
        await asyncio.sleep(0.2)
    raise TimeoutError(f"the run did not keep {steps} steps within {REACHED_WITHIN} s")


async def _train(
    stage: Stage, run: Run, size: Size, request: TrainingRequest, meanwhile: Meanwhile | None = None
) -> TrainingResult:
    """Start a run, narrate and draw it to its end, and let something happen to it meanwhile."""
    handle = await start_run(stage.client, request)
    run.workflow_id = request.run_id
    drawing = Drawing(run, handle)
    watching: asyncio.Task[Any] = asyncio.create_task(drawing.watch(stage, size.kind))
    waited: set[asyncio.Task[Any]] = {asyncio.create_task(stage.follow(run, request.run_id))}
    if meanwhile:
        waited.add(asyncio.ensure_future(meanwhile(handle)))
    try:
        pending = set(waited)
        while pending:
            done, _ = await asyncio.wait({*pending, watching}, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()  # an error of any of them ends the demonstration
            pending -= done
        result = await handle.result()
    finally:
        for task in [watching, *waited]:
            task.cancel()
        await asyncio.gather(watching, *waited, return_exceptions=True)
    with contextlib.suppress(RPCError, TimeoutError, WorkflowQueryFailedError):
        await drawing.show()
    return result


def _row(label: str, result: TrainingResult) -> list[Any]:
    """Make a run's line of the table: what it cost and what it made."""
    trained = result.steps + sum(back.at_step - back.back_to for back in result.rollbacks)
    return [label, trained, len(result.left_out), result.checkpoint, f"{result.loss:.4f}"]


def _compare(run: Run, first: tuple[str, TrainingResult], second: tuple[str, TrainingResult]) -> None:
    """Show two runs side by side, and fail the demonstration when they made different adapters."""
    run.show_table(COLUMNS, [_row(*first), _row(*second)])
    one, other = first[1].checkpoint, second[1].checkpoint
    if one != other:
        raise AssertionError(f"the two runs made different adapters: {one} and {other}")
    run.say(
        f"Both runs made adapter {one}. A checkpoint's name is a hash of its contents, so the two adapters are the "
        "same, to the last bit.",
        "ok",
    )


# ------------------------------------------------------------------------------------------------ the demonstrations


async def found(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Train on a table with a section that is wrong, and say what the run left out by itself.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    fault = "mild" if params.get("fault") == "mild" else "bad"
    async with _trainer(stage, run, params) as size:
        section = size.mild if fault == "mild" else size.bad
        result = await _train(stage, run, size, await _table(run, size, fault))
    wrong, left_out = set(section.rows()), set(result.left_out)
    caught, good = len(wrong & left_out), len(left_out - wrong)
    run.show_table(COLUMNS, [_row("With the section that is wrong", result)])
    if caught == len(wrong) and not good:
        run.say(f"The run left out {_span(section)}: every row that was wrong, and no other.", "ok")
    elif caught:
        also = f", and {good} good ones with them" if good else ""
        run.say(
            f"The run left out {caught} of the {len(wrong)} rows that were wrong{also}. The others it cannot tell "
            "from rows that are only hard.",
            "warn",
        )
    else:
        also = f" It left out {good} good ones." if good else ""
        run.say(f"The run did not find the section: its rows look like rows that are only hard.{also}", "warn")
    if caught:
        learned = "A step looks at its rows before it learns from them, so the adapter never learned from the rows "
        learned += "that were found. Only what is far off is found this way."
    else:
        learned = "A step compares each row with what is usual before it learns from it, and only what is far off "
        learned += "stands out. These rows cost the adapter little more than right ones."
    run.say(f"{learned} The next two questions are for what a loss does not show.", "point")


async def corrected(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Correct the table while a run trains on it, and compare with a run that read the right rows from the start.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    async with _trainer(stage, run, params) as size:
        request = await _table(run, size, "bad")

        async def correct(handle: Handle) -> None:
            """Write the right answers when the run is well on its way, and tell the run."""
            await _when_kept(handle, size.late)
            right = await asyncio.to_thread(data.right, request.table, size.bad, request.seed)
            version = await asyncio.to_thread(data.replace, request.table, right)
            run.say(
                f"The people who look after the data wrote the right answers for {_span(size.bad)}. The table is at "
                f"version {version} now. The run still reads version {version - 1}.",
                "step",
            )
            answer = await handle.execute_update(TrainingWorkflow.use_version, version)
            run.say(f"The run was told to read version {version}. It answered: {answer}.", "ok")

        first = await _train(stage, run, size, request, correct)
        run.say(f"For comparison, a second run reads version {first.version} from its first step.", "step")
        again = _request(size, request.run_id + AGAIN, request.table, version=first.version)
        second = await _train(stage, run, size, again)
    run.workflow_id = request.run_id  # the process to look at is the one that went back
    _compare(run, ("Corrected while it trained", first), ("Right from the start", second))
    back = first.rollbacks[-1]
    run.say(
        "Delta Lake kept both versions of the table, and can say which rows differ. It does not know which "
        f"checkpoint was built on which rows. The run does: it took back {back.at_step - back.back_to} steps, to the "
        f"last checkpoint before the first changed row, and kept the {back.back_to} before it.",
        "point",
    )


async def named(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Take rows out of a run that has trained on them, and compare with a run that never read them.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    async with _trainer(stage, run, params) as size:
        request = await _table(run, size)

        async def take_out(handle: Handle) -> None:
            """Name the rows when the run has trained on them."""
            await _when_kept(handle, size.late)
            run.say(
                f"A customer withdraws their data: {_span(size.named)} must not be in the adapter. Nothing is wrong "
                "with their answers, so no loss shows it, and the run has trained on them.",
                "step",
            )
            answer = await handle.execute_update(TrainingWorkflow.take_out, size.named)
            run.say(f"The run was told to take them out. It answered: {answer}.", "ok")

        first = await _train(stage, run, size, request, take_out)
        run.say("For comparison, a second run leaves the rows out from its first step.", "step")
        again = _request(size, request.run_id + AGAIN, request.table, version=first.version, leave_out=[size.named])
        second = await _train(stage, run, size, again)
    run.workflow_id = request.run_id  # the process to look at is the one that went back
    _compare(run, ("Rows taken out while it trained", first), ("Never trained on them", second))
    back = first.rollbacks[-1]
    run.say(
        "A table can delete rows. That does not take them out of an adapter that has learned from them. The run "
        f"knows the first step that used one: it dropped the {back.at_step - back.back_to} steps after the checkpoint "
        f"before it, and kept the {back.back_to} before.",
        "point",
    )


async def crashed(stage: Stage, run: Run, params: dict[str, Any]) -> None:
    """Kill the trainer in the middle of a step, and compare with a run that nothing happened to.

    Args:
        stage: The client, the workers and the helpers that demonstrations share.
        run: The run to narrate on the page.
        params: The options of the button that was pressed.
    """
    async with _trainer(stage, run, params) as size:
        request = await _table(run, size)

        async def kill(handle: Handle) -> None:
            """Kill the worker that trains when the run is well on its way."""
            await _when_kept(handle, size.late)
            victim = await stage.crash_worker_running(request.run_id, "train steps", size.kind)
            run.say(
                f"Killed {victim.name} with kill -9 in the middle of a step. What it had trained since the last "
                "checkpoint is gone with it. Another worker was started.",
                "warn",
            )

        first = await _train(stage, run, size, request, kill)
        run.say("For comparison, a second run that nothing happens to.", "step")
        again = _request(size, request.run_id + AGAIN, request.table, version=first.version)
        second = await _train(stage, run, size, again)
    run.workflow_id = request.run_id  # the process to look at is the one whose trainer died
    _compare(run, ("Trainer killed in the middle", first), ("Nothing happened", second))
    run.say(
        "A script with checkpoints, and somebody to start it again, gets here too. Here nobody had to notice, find "
        "the checkpoint or start anything: the heartbeat stopped, Temporal gave the segment to the next worker, and "
        f"it began at the last checkpoint. At most {size.steps_per_checkpoint} steps were trained twice.",
        "point",
    )
