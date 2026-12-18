"""The trainer of a language model: the same steps give the same adapter, and a run goes back with it.

These tests train Qwen2.5-0.5B-Instruct on rows of databricks-dolly-15k, for a few steps each. They need a graphics
card, the libraries of ``python/training/gpu.py``, and the model and the rows on this computer: a test downloads
nothing. Where one of these is missing the tests are skipped, and say which. ``docs/TRAINING.md`` says how to get them.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import importlib.util
import uuid
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest
from temporalio.testing import ActivityEnvironment, WorkflowEnvironment
from temporalio.worker import Worker

from training import activities, data, dolly, trainer
from training import shared as training_shared
from training.shared import Section, Segment, TrainingRequest, TrainingResult
from training.workflows import TrainingWorkflow

CACHE = Path.home() / ".cache/huggingface/hub"
"""Where the Hugging Face libraries keep what they have downloaded."""

JUNK = Section(40, 12)
"""The rows whose answers are junk in the tests that have a bad section."""


def missing() -> str:
    """Say what this computer lacks to train a language model.

    Returns:
        The reason to skip these tests, or an empty text.
    """
    for library in ("torch", "transformers", "peft"):
        if importlib.util.find_spec(library) is None:
            return f"the trainer of a language model needs {library}, which is not installed here"
    import torch

    if not torch.cuda.is_available():
        return "the trainer of a language model needs a graphics card"
    if not list(CACHE.glob("models--Qwen--Qwen2.5-0.5B-Instruct/snapshots/*/model.safetensors")):
        return "the model Qwen2.5-0.5B-Instruct is not on this computer"
    if not list(CACHE.glob(dolly.CACHED)):
        return "the rows of databricks-dolly-15k are not on this computer"
    return ""


pytestmark = pytest.mark.skipif(bool(missing()), reason=missing() or "all that is needed is here")


@pytest.fixture(scope="module")
def model() -> Any:
    """Load the model onto the graphics card once for all these tests."""
    from training import gpu

    return gpu.Lora()


@pytest.fixture(autouse=True)
def own_state(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, model: Any) -> Iterator[Path]:
    """Keep each test's checkpoints and tables in a folder of its own, and train with the model."""
    monkeypatch.setattr(training_shared, "STATE_DIR", tmp_path / "training")
    monkeypatch.setattr(trainer, "_chosen", [model])
    yield tmp_path / "training" / "checkpoints"


def run_of(rows: int = 160, junk: Section | None = None, leave_out: list[Section] | None = None) -> TrainingRequest:
    """Make a short run, and the table of instructions it reads.

    Args:
        rows: How many rows the table has.
        junk: A section whose answers are junk, or None.
        leave_out: The sections the run never trains on.

    Returns:
        The request: one round, with a checkpoint every four steps.
    """
    name = f"training-{uuid.uuid4().hex[:8]}"
    table = dolly.rows(rows)
    data.write(data.address(name), dolly.with_junk(table, junk) if junk else table)
    return TrainingRequest(
        name, data.address(name), rounds=1, steps_per_checkpoint=4, leave_out=leave_out or [], step_seconds=4
    )


def test_the_first_numbers_of_the_adapter_come_from_the_seed_and_change_nothing_yet(own_state: Path) -> None:
    import torch

    request = run_of(16)
    start = trainer.current().begin(request)
    assert trainer.current().begin(request) == start
    other = TrainingRequest(request.run_id, request.table, seed=8)
    assert trainer.current().begin(other) != start
    adapter = torch.load(own_state / f"{start}.pt", weights_only=True)["adapter"]
    assert len(adapter) == 96 and sum(table.numel() for table in adapter.values()) == 540_672
    assert all(bool((table == 0).all()) == ("lora_B" in name) for name, table in adapter.items())


def test_the_same_steps_from_the_same_checkpoint_give_the_same_adapter() -> None:
    request = run_of()
    plan = ActivityEnvironment().run(activities.plan_training, request)
    segment = Segment(request, plan.version, plan.start, 1, plan.steps[:4], plan.usual)
    first = ActivityEnvironment().run(activities.train_steps, segment)
    again = ActivityEnvironment().run(activities.train_steps, segment)
    assert first.checkpoint is not None and first.checkpoint != plan.start
    assert (first.checkpoint, first.losses, first.usual) == (again.checkpoint, again.losses, again.usual)


def test_training_goes_on_from_a_checkpoint_as_if_it_had_never_stopped_and_the_loss_falls() -> None:
    request = run_of()
    plan = ActivityEnvironment().run(activities.plan_training, request)

    def trained(checkpoint: str, first: int, last: int) -> str:
        """Train some steps from a checkpoint and give the checkpoint after them."""
        segment = Segment(request, plan.version, checkpoint, first + 1, plan.steps[first:last], plan.usual)
        return str(ActivityEnvironment().run(activities.train_steps, segment).checkpoint)

    at_once = trained(plan.start, 0, 12)
    in_parts = trained(trained(trained(plan.start, 0, 4), 4, 8), 8, 12)
    assert in_parts == at_once, "a checkpoint holds the optimizer's state too"
    before = ActivityEnvironment().run(activities.measure, request, plan.start)
    after = ActivityEnvironment().run(activities.measure, request, at_once)
    assert after < before - 0.1, "twelve steps are enough to see it on rows that were held back"


def test_a_section_of_junk_answers_is_found_before_a_step_learns_from_it(own_state: Path) -> None:
    request = run_of(junk=JUNK)
    plan = ActivityEnvironment().run(activities.plan_training, request)
    meets = next(number for number, step in enumerate(plan.steps, start=1) if set(step) & set(JUNK.rows()))
    segment = Segment(request, plan.version, plan.start, 1, plan.steps, plan.usual)
    trained = ActivityEnvironment().run(activities.train_steps, segment)
    assert trained.checkpoint is None and trained.spike_step == meets
    assert set(JUNK.rows()) <= set(trained.bad) and len(trained.bad) <= JUNK.count + 2
    assert [file.stem for file in own_state.iterdir()] == [plan.start]


async def test_a_run_leaves_the_junk_out_and_ends_on_the_adapter_of_a_run_that_never_had_it(
    env: WorkflowEnvironment,
) -> None:
    queue = f"training-test-{uuid.uuid4().hex[:8]}"

    async def finished(request: TrainingRequest) -> TrainingResult:
        """Run a training to the end."""
        return await env.client.execute_workflow(TrainingWorkflow.run, request, id=request.run_id, task_queue=queue)

    with ThreadPoolExecutor(max_workers=1) as pool:
        async with Worker(
            env.client,
            task_queue=queue,
            workflows=[TrainingWorkflow],
            activities=activities.ALL,
            activity_executor=pool,
            max_concurrent_activities=1,
        ):
            result = await finished(run_of(junk=JUNK))
            assert set(JUNK.rows()) <= set(result.left_out) and len(result.left_out) <= JUNK.count + 2
            found = Section(result.left_out[0], len(result.left_out))
            without = await finished(run_of(junk=JUNK, leave_out=[found]))
    assert len(result.rollbacks) == 1 and result.steps == 20
    assert without.rollbacks == [] and (result.checkpoint, result.loss) == (without.checkpoint, without.loss)
