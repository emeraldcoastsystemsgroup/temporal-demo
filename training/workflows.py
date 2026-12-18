"""The training run as a workflow: train a segment, keep its checkpoint, and go back when rows turn out to be bad.

The workflow holds what a training script usually loses: which version of the data it reads, which rows each step
used, which checkpoint came after which step, and which rows are left out. Going back is then a matter of reading:
find the first step that used a bad row, take the last checkpoint before it, and train on from there without the row.
Nothing after that checkpoint is kept, because every later step was built on the bad one.

The same happens when the table of data gets a new version and the run is told to use it: the rows that differ between
the two versions are the ones whose steps are taken back.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import contextlib
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.exceptions import ActivityError, ApplicationError

with workflow.unsafe.imports_passed_through():
    from blocks.human import HumanTask
    from blocks.policy import step_options

    from . import activities
    from .shared import (
        MOST_LEFT_OUT,
        POOLED,
        Plan,
        RollBack,
        Section,
        Segment,
        TrainingRequest,
        TrainingResult,
        Usual,
    )

ANSWER_WITHIN = timedelta(days=1)
"""How long the run waits for a person when it cannot decide by itself. Then it stops, and its checkpoints stay."""


@workflow.defn
class TrainingWorkflow(HumanTask):
    """Train in segments with a checkpoint after each; leave bad rows out, and repeat only the steps built on them."""

    def __init__(self) -> None:
        """Start with nothing trained."""
        super().__init__()
        self._request: TrainingRequest | None = None
        self._plan: Plan | None = None
        self._kept = 0
        self._checkpoints: dict[int, str] = {}
        self._usual: dict[int, Usual] = {}
        self._version = 0
        self._rows: set[int] = set()
        self._left_out: list[int] = []
        self._absent: list[int] = []
        self._rollbacks: list[RollBack] = []
        self._changes = 0
        self._moving = asyncio.Lock()

    @workflow.run
    async def run(self, request: TrainingRequest) -> TrainingResult:
        """Run the training to the end.

        Args:
            request: The run: its data, its size, and how often it saves a checkpoint.

        Returns:
            The finished adapter's checkpoint, how good it is, and what was left out on the way.
        """
        self._request = request
        self._left_out = sorted({row for section in request.leave_out for row in section.rows()})
        plan = await workflow.execute_activity(
            activities.plan_training, request, **self._on_a_trainer(60, "Plan the steps")
        )
        self._checkpoints, self._usual, self._plan = {0: plan.start}, {0: plan.usual}, plan
        self._version, self._rows = plan.version, {row for step in plan.steps for row in step}
        while True:
            await self._train(request, plan)
            changes = self._changes
            loss = await workflow.execute_activity(
                activities.measure,
                args=[request, self._checkpoints[self._kept]],
                **self._on_a_trainer(60, "Measure with the rows held back"),
            )
            # A person who named rows or a version while the adapter was measured takes the run back: it is not
            # finished yet. One who is being answered right now is waited for.
            await workflow.wait_condition(workflow.all_handlers_finished)
            if changes == self._changes:
                return TrainingResult(
                    self._checkpoints[self._kept], self._version, self._kept, loss, self._left_out, self._rollbacks
                )

    def _on_a_trainer(self, seconds: float, summary: str) -> dict[str, Any]:
        """Make the options of a step that needs a trainer: it goes to the workers that have one.

        A step of a large model may be silent for longer than the three seconds other steps get, so a worker is
        taken for lost only after the time of several steps.

        Args:
            seconds: How long one attempt of the step is expected to take.
            summary: The step's label in the history.

        Returns:
            The timeouts, the retry policy, the label and the task queue.
        """
        assert self._request is not None
        options = step_options(seconds, summary)
        silent = timedelta(seconds=5 * self._request.step_seconds)
        options["heartbeat_timeout"] = max(options["heartbeat_timeout"], silent)
        if self._request.steps_queue:
            options["task_queue"] = self._request.steps_queue
        return options

    async def _train(self, request: TrainingRequest, plan: Plan) -> None:
        """Train segment after segment until every step is kept.

        Args:
            request: The run.
            plan: The rows of each step.
        """
        while self._kept < len(plan.steps):
            await self._train_segment(request, plan)

    async def _train_segment(self, request: TrainingRequest, plan: Plan) -> None:
        """Train the steps up to the next checkpoint once: keep them, or leave out the bad section they ran into.

        Args:
            request: The run.
            plan: The rows of each step.
        """
        first, changes = self._kept, self._changes
        last = min(first + request.steps_per_checkpoint, len(plan.steps))
        left_out, skipped = set(self._left_out), {*self._left_out, *self._absent}
        steps = [[row for row in rows if row not in skipped] for rows in plan.steps[first:last]]
        step = workflow.start_activity(
            activities.train_steps,
            Segment(
                request,
                self._version,
                self._checkpoints[first],
                first + 1,
                steps,
                self._usual_at(first),
                sorted(skipped),
            ),
            **self._on_a_trainer(request.step_seconds * len(steps) + 30, f"Loop: train steps {first + 1} to {last}"),
        )
        await workflow.wait_condition(lambda: step.done() or self._changes != changes)
        if self._changes != changes:
            # Rows were named, or the data moved, while the segment trained. It was built on what was: stop it.
            step.cancel()
            with contextlib.suppress(ActivityError):
                await step
            return
        trained = await step
        if trained.checkpoint is not None:
            self._kept, self._checkpoints[last] = last, trained.checkpoint
            self._usual[last] = trained.usual or self._usual[first]
            return

        # A step ran into rows that are far off. It did not learn from them, and nothing of the segment was saved,
        # so the run is already back at its checkpoint.
        assert trained.spike_step is not None
        size = "is not a number" if trained.spike_loss is None else f"is {trained.spike_loss:.3g}"
        found = f"the loss of a row {size} at step {trained.spike_step}"
        if not trained.bad:
            # Nothing to leave out, and nothing to decide: no answer makes such a loss trainable.
            raise ApplicationError(f"{found}, and no row explains it; {self._last_good()}", non_retryable=True)
        if len(left_out | set(trained.bad)) > MOST_LEFT_OUT * len(self._rows):
            await self._ask_to_go_on(
                f"{found.capitalize()}. Leaving out the section it belongs to would leave out more than "
                f"{MOST_LEFT_OUT:.0%} of the data. Go on?"
            )
            if self._changes != changes:
                return
        self._leave_out(trained.bad, found, trained.spike_step - 1)

    def _usual_at(self, step: int) -> Usual:
        """Say what the loss of a row usually is at a checkpoint, from the segments that led up to it.

        The losses of one segment are few, and how far they spread is known only roughly from them. A spread that
        comes out too small makes good rows look bad, so the last few segments are averaged. While the loss falls
        the average lies a little behind, which errs on the side of leaving rows in.

        Args:
            step: The checkpoint, by the number of steps before it.

        Returns:
            The usual loss and the spread.
        """
        recent = [self._usual[kept] for kept in sorted(self._usual) if kept <= step][-POOLED:]
        return Usual(
            sum(usual.loss for usual in recent) / len(recent), sum(usual.spread for usual in recent) / len(recent)
        )

    async def _ask_to_go_on(self, question: str) -> None:
        """Wait for a person when the run cannot decide by itself; stop the run when they say so.

        Args:
            question: What the person has to decide.

        Raises:
            ApplicationError: The person said stop, or nobody answered in time.
        """
        if await self.ask_person(question, ["go on", "stop"], timeout=ANSWER_WITHIN, on_timeout="stop") == "stop":
            raise ApplicationError(f"stopped by a person, or nobody answered; {self._last_good()}", non_retryable=True)

    def _last_good(self) -> str:
        """Name the checkpoint a stopped run leaves behind, for whoever starts again from it."""
        return f"the last good checkpoint is {self._checkpoints[self._kept]}, after step {self._kept}"

    def _leave_out(self, rows: list[int], why: str, reached: int | None = None) -> RollBack:
        """Leave rows out from here on, and take back every step that was built on one of them.

        Args:
            rows: The rows.
            why: Who found them, for the record.
            reached: How many steps were trained when they were found, when that is more than the steps kept.

        Returns:
            What was left out, and how far the run went back.
        """
        new = sorted(set(rows) - set(self._left_out))
        at_step = self._kept if reached is None else reached
        self._go_back(new)
        self._left_out = sorted({*self._left_out, *new})
        self._rollbacks.append(RollBack(why, new, at_step, self._kept))
        return self._rollbacks[-1]

    def _go_back(self, rows: list[int]) -> None:
        """Take back every kept step that was built on one of these rows, and stop the segment that is training.

        Args:
            rows: The rows that are bad, or different from now on.
        """
        assert self._plan is not None
        used = [number for number, step in enumerate(self._plan.steps[: self._kept]) if set(step) & set(rows)]
        if used:
            # ``used[0]`` steps came before the first one that had such a row: go back to a checkpoint of those.
            self._kept = max(step for step in self._checkpoints if step <= used[0])
            self._checkpoints = {step: name for step, name in self._checkpoints.items() if step <= self._kept}
            self._usual = {step: usual for step, usual in self._usual.items() if step <= self._kept}
        self._changes += 1

    @workflow.update
    def take_out(self, section: Section) -> str:
        """Take a section of the data out of the run, at any time before it ends.

        Args:
            section: The rows a person found to be bad.

        Returns:
            What the run does about it.
        """
        change = self._leave_out(section.rows(), "a person named them")
        rows = f"rows {section.first} to {section.first + section.count - 1}"
        if change.back_to == change.at_step:
            return f"{rows} are left out from here on; no step that is kept had trained on them"
        return (
            f"{rows} are left out; the run goes back from step {change.at_step} "
            f"to the checkpoint after step {change.back_to}"
        )

    @take_out.validator
    def _validate_section(self, section: Section) -> None:
        """Refuse a section that is not in the data, or that changes nothing; nothing reaches the history.

        Args:
            section: The section to check.

        Raises:
            ValueError: The run has no plan yet, the section is not in the data, or all of it is left out already.
        """
        if self._request is None or self._plan is None:
            raise ValueError("the run has not planned its steps yet")
        if section.count < 1 or not set(section.rows()) <= self._rows:
            raise ValueError(f"the data has rows {min(self._rows)} to {max(self._rows)}")
        if set(section.rows()) <= set(self._left_out):
            raise ValueError("those rows are left out already")

    @workflow.update
    async def use_version(self, version: int) -> str:
        """Go on with another version of the table: a corrected one, or an older one.

        The two versions are compared. Rows that are gone are no longer trained on, rows that are changed or back are
        read as they are now, and every step that was built on one of them is taken back. A row that was left out
        and is different now is a new row: it is trained on again, and judged again.

        Args:
            version: The version of the table to read from now on.

        Returns:
            What the run does about it.
        """
        assert self._request is not None
        # One move at a time: the next one compares with the version this one ends on.
        async with self._moving:
            older = self._version
            difference = await workflow.execute_activity(
                activities.compare_versions,
                args=[self._request.table, older, version],
                **step_options(5, f"Branch: compare version {older} of the data with version {version}"),
            )
            different = {*difference.changed, *difference.removed, *difference.added} & self._rows
            rows, at_step = sorted(different), self._kept
            self._go_back(rows)
            self._left_out = sorted(set(self._left_out) - {*difference.changed, *difference.added})
            self._absent = sorted(({*self._absent, *difference.removed} - set(difference.added)) & self._rows)
            self._version = version
            self._rollbacks.append(
                RollBack(f"the data moved from version {older} to version {version}", rows, at_step, self._kept)
            )
        counts = f"{len(difference.changed)} changed, {len(difference.removed)} removed, {len(difference.added)} added"
        if self._kept == at_step:
            return f"version {version}: {counts}; no step that is kept had trained on a row that differs"
        return (
            f"version {version}: {counts}; the run goes back from step {at_step} "
            f"to the checkpoint after step {self._kept}"
        )

    @use_version.validator
    def _validate_version(self, version: int) -> None:
        """Refuse a version the run reads already; nothing reaches the history.

        Args:
            version: The version to check.

        Raises:
            ValueError: The run has no plan yet, or reads that version already.
        """
        if self._plan is None:
            raise ValueError("the run has not planned its steps yet")
        if version == self._version and not self._moving.locked():
            raise ValueError(f"the run reads version {version} already")

    @workflow.query
    def progress(self) -> dict[str, Any]:
        """How far the run is: the steps kept, the checkpoint after them, and what was left out."""
        return {
            "step": self._kept,
            "steps": len(self._plan.steps) if self._plan else 0,
            "checkpoint": self._checkpoints.get(self._kept),
            "version": self._version,
            "left_out": self._left_out,
            "rollbacks": len(self._rollbacks),
        }

    @workflow.query
    def record(self) -> dict[str, Any]:
        """Give what the run holds: its table, the checkpoint after each kept step, and each time it went back."""
        return {
            **self.progress(),
            "table": self._request.table if self._request else "",
            "checkpoints": [[step, name] for step, name in sorted(self._checkpoints.items())],
            "went_back": [
                {"why": back.why, "rows": back.rows, "at_step": back.at_step, "back_to": back.back_to}
                for back in self._rollbacks
            ],
        }

    @workflow.query
    def stage(self) -> str:
        """Where the run is now, in words."""
        if self._plan is None:
            return "planning the steps"
        left_out = f"; {len(self._left_out)} rows left out" if self._left_out else ""
        return f"step {self._kept} of {len(self._plan.steps)}, on version {self._version} of the data{left_out}"
