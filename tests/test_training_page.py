"""The training page: its demonstrations, the worker with a graphics card, and what the page shows of a run.

The demonstrations are run here with the small trainer, on the test server. The ones that act in the middle of a run
(correct the table, name rows, kill the trainer) are timed against real steps; ``test_training.py`` tests what the run
does about each of them, with a gate instead of a clock, and ``docs/TRAINING.md`` has what they measured on the page.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import collections
from collections.abc import AsyncIterator, Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import HTTPException
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from demo import training_api
from demo.scenarios import Run, Stage
from demo.scenarios import training as page
from demo.workers import PROJECT_ROOT, WorkerPool, python_for
from training import activities, trainer
from training import shared as training_shared
from training.shared import TASK_QUEUE, RollBack, Section, TrainingResult
from training.workflows import TrainingWorkflow


class Pool:
    """A worker manager that starts nothing: the test's own worker trains."""

    def __init__(self) -> None:
        """Have one training worker, and an empty console."""
        self.console: collections.deque[dict[str, object]] = collections.deque()
        self.asked: list[str] = []

    def ensure(self, kind: str = "orders", at_least: int = 1) -> int:
        """Remember what was asked for, and start nothing.

        Args:
            kind: The kind of worker.
            at_least: How many have to run.

        Returns:
            How many were started: none.
        """
        self.asked.append(kind)
        return 0

    def live(self) -> list[Any]:
        """List the one worker there is."""
        return [SimpleNamespace(kind="training", name="tr1", pid=1, managed=False, language="python")]


@pytest.fixture(autouse=True)
def own_folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Keep each test's checkpoints and tables in a folder of its own, and give each test a trainer of its own."""
    monkeypatch.setattr(training_shared, "STATE_DIR", tmp_path / "training")
    monkeypatch.setattr(trainer, "_chosen", [])
    monkeypatch.setenv("TRAINING_PYTHON", str(tmp_path / "no-such-python"))
    yield


@pytest.fixture
async def stage(env: WorkflowEnvironment) -> AsyncIterator[Stage]:
    """Give the demonstrations a stage on the test server, with a training worker on the queue they start runs on."""
    with ThreadPoolExecutor(max_workers=4) as threads:
        async with Worker(
            env.client,
            task_queue=TASK_QUEUE,
            workflows=[TrainingWorkflow],
            activities=activities.ALL,
            activity_executor=threads,
        ):
            yield Stage(env.client, Pool())  # type: ignore[arg-type]


def a_run() -> Run:
    """Make the run a demonstration narrates on."""
    return Run(id="r1", scenario="train-found", question="q", answer="a")


def result_of(checkpoint: str, rollbacks: list[RollBack] | None = None) -> TrainingResult:
    """Make the result of a run of 30 steps.

    Args:
        checkpoint: The name of its adapter.
        rollbacks: Each time it went back.

    Returns:
        The result.
    """
    return TrainingResult(checkpoint, 0, 30, 0.5, [], rollbacks or [])


async def test_without_a_python_for_the_graphics_card_the_small_trainer_runs_and_the_run_says_so(stage: Stage) -> None:
    run = a_run()
    await page.found(stage, run, {"step_seconds": 0})
    said = [line["text"] for line in run.lines]
    assert said[0].startswith("Trainer: the small one") and "no-such-python" in said[0]
    assert stage.pool.asked == ["training"], "nothing was asked of a graphics card"  # type: ignore[attr-defined]
    assert "The answers of rows 100 to 111 are far off." in said[1]
    assert any("It leaves rows 100 to 111 out, and trains 2 steps again" in line for line in said)
    assert "The run left out rows 100 to 111: every row that was wrong, and no other." in said
    assert run.lines[-1]["kind"] == "point"
    assert run.table and run.table["rows"][0][:3] == ["With the section that is wrong", 32, 12]
    assert run.progress and (run.progress["done"], run.progress["total"]) == (30, 30)
    assert run.chart and run.chart["panels"][0]["title"] == "Steps kept"
    assert run.workflow_id and run.workflow_id.startswith("training-")


async def test_the_graphics_card_is_not_used_unless_a_setting_switches_it_on(
    stage: Stage, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("TRAINING_PYTHON")
    run = a_run()
    await page.found(stage, run, {"step_seconds": 0})
    first = run.lines[0]["text"]
    assert first.startswith("Trainer: the small one")
    assert "is switched off: .env names no Python as TRAINING_PYTHON" in first
    assert stage.pool.asked == ["training"], "nothing was asked of a graphics card"  # type: ignore[attr-defined]
    assert run.lines[-1]["kind"] == "point", "and the run ends as it does with any trainer"


async def test_a_section_that_is_a_little_wrong_is_not_found_and_the_run_says_that_too(stage: Stage) -> None:
    run = a_run()
    await page.found(stage, run, {"step_seconds": 0, "fault": "mild"})
    assert "The answers of rows 96 to 119 are a little off." in run.lines[1]["text"]
    verdict = run.lines[-2]
    assert verdict["kind"] == "warn" and verdict["text"].startswith("The run did not find the section")
    assert run.table and run.table["rows"][0][1:3] == [30, 0]


async def test_the_page_is_told_what_the_table_holds_and_what_the_run_holds(stage: Stage) -> None:
    run = a_run()
    await page.found(stage, run, {"step_seconds": 0})
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(scenarios=SimpleNamespace(stage=stage))))
    held = await training_api.held(request, str(run.workflow_id))  # type: ignore[arg-type]
    assert [(entry["version"], entry["operation"], entry["rows"]) for entry in held["table"]] == [(0, "WRITE", 240)]
    record = held["record"]
    assert (record["step"], record["steps"], record["version"]) == (30, 30, 0)
    assert record["left_out"] == list(range(100, 112))
    assert [step for step, _ in record["checkpoints"]] == [0, 5, 10, 15, 20, 25, 30]
    assert [(back["at_step"], back["back_to"]) for back in record["went_back"]] == [(12, 10)]
    # The run that is trained for comparison reads the same table, and a run nobody knows holds nothing.
    again = await training_api.held(request, f"{run.workflow_id}{page.AGAIN}")  # type: ignore[arg-type]
    assert again["record"] is None and again["table"] == held["table"]
    nothing = await training_api.held(request, "training-never-was")  # type: ignore[arg-type]
    assert nothing == {"run": "training-never-was", "table": [], "record": None}
    with pytest.raises(HTTPException):
        await training_api.held(request, "..")  # type: ignore[arg-type]


def test_two_runs_are_compared_by_the_names_of_their_adapters() -> None:
    run = a_run()
    back = RollBack("a person named them", [100, 101], 20, 10)
    page._compare(run, ("Went back", result_of("abc", [back])), ("Never had them", result_of("abc")))
    assert run.table and [row[:2] for row in run.table["rows"]] == [["Went back", 40], ["Never had them", 30]]
    assert run.lines[-1]["text"].startswith("Both runs made adapter abc.")
    with pytest.raises(AssertionError, match="different adapters: abc and abd"):
        page._compare(run, ("Went back", result_of("abc")), ("Never had them", result_of("abd")))


def test_rows_are_named_as_a_person_would_name_them() -> None:
    assert page._span(Section(300, 12)) == "rows 300 to 311"
    assert page._span([7]) == "row 7"
    assert page._span([3, 4, 9]) == "3 rows between row 3 and row 9"
    assert page._span([]) == "no rows"


def test_the_runs_of_the_page_meet_their_sections_in_the_middle() -> None:
    for size in (page.REAL, page.SMALL):
        steps = size.rows // 8
        for section in (size.bad, size.mild, size.named):
            first = section.first // 8
            kept = first // size.steps_per_checkpoint * size.steps_per_checkpoint
            assert 0 < kept < size.late < steps, "a checkpoint lies before the section, and steps after it are kept"
            assert (section.first + section.count - 1) // 8 < size.late, "the section is trained on by then"


def test_the_worker_with_a_graphics_card_has_a_python_of_its_own(monkeypatch: pytest.MonkeyPatch) -> None:
    assert python_for("training-gpu").endswith("no-such-python"), "the setting names it"
    assert python_for("training") == python_for("orders")
    with pytest.raises(ValueError, match=r"needs the Python at .*no-such-python, which is not there"):
        WorkerPool().start("training-gpu")
    monkeypatch.setenv("TRAINING_PYTHON", ".venv-gpu/bin/python")
    assert python_for("training-gpu") == str(PROJECT_ROOT / ".venv-gpu/bin/python"), "a path from this folder"
    monkeypatch.delenv("TRAINING_PYTHON")
    assert python_for("training-gpu") == "", "nobody named one, and none is looked for"
    with pytest.raises(ValueError, match=r"is switched off: \.env names no Python as TRAINING_PYTHON"):
        WorkerPool().start("training-gpu")
