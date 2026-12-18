"""Give recorded inputs to other models, step by step, and report how their choices and their times compare.

Temporal's own replay gives a workflow its recorded results back and never calls a model. That is how a run survives a
crash. To compare models the opposite is needed, a new call with the old input, so this is a workflow of its own: the
record says what went in, and each try is an activity.

The tries run one after another, because two at once would slow each other down and the times would mean nothing.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from dataclasses import dataclass, field

from temporalio import workflow
from temporalio.exceptions import ActivityError

from blocks.policy import limited_options, step_options

with workflow.unsafe.imports_passed_through():
    from . import rerun
    from .analysis import Summary, Try, choose, summarise
    from .rerun import JudgeRequest, TryRequest, TurnFacts

TRIES = 3
"""How often an activity is tried before its failure is the result."""


@dataclass
class Comparison:
    """What to compare: recorded turns, and the model to try on each of them."""

    model: str
    workflow_id: str = ""
    number: int = 0
    """The post to take apart. Without one, ``turns`` says which turns to use."""
    turns: list[TurnFacts] = field(default_factory=list)
    times: int = 1
    """How often each model gets each input. More often shows how much of a difference is chance."""


@dataclass
class TurnTries:
    """A recorded turn, and everything the models did with its input."""

    turn: TurnFacts
    tries: list[Try] = field(default_factory=list)


@dataclass
class Report:
    """How far a comparison is, and what it found."""

    current: str = ""
    """The model that took the recorded steps. It gets every input again too, so both are measured alike."""
    other: str = ""
    turns: list[TurnTries] = field(default_factory=list)
    summaries: list[Summary] = field(default_factory=list)
    done: int = 0
    total: int = 0
    replace: bool = False
    why: str = ""


@workflow.defn
class CompareWorkflow:
    """Try another model on recorded turns, next to the one that took them."""

    def __init__(self) -> None:
        """Start with an empty report."""
        self._report = Report()
        self._names: dict[str, str] = {}

    @workflow.run
    async def run(self, comparison: Comparison) -> Report:
        """Give every turn's input to both models, and decide by the numbers.

        Args:
            comparison: The turns and the other model.

        Returns:
            Every try, the sums and the decision.
        """
        report = self._report
        report.other = comparison.model
        self._names = await workflow.execute_activity(rerun.offered_models, **step_options(5))
        facts = comparison.turns or await workflow.execute_activity(
            rerun.recorded_turns,
            args=[comparison.workflow_id, comparison.number],
            **step_options(30, "Find the recorded turns"),
        )
        if not facts:
            report.why = "Nothing is recorded that could be run again."
            return report
        report.current = facts[0].model
        contestants = list(dict.fromkeys([report.current, report.other]))
        report.turns = [TurnTries(turn) for turn in facts]
        report.total = len(facts) * len(contestants) * comparison.times
        for model in contestants:
            await workflow.execute_activity(
                rerun.warm_up, model, **limited_options(rerun.LONGEST_ANSWER, TRIES, f"Wake up {self._name(model)}")
            )
        for entry in report.turns:
            for _ in range(comparison.times):
                for model in contestants:
                    entry.tries.append(await self._try(entry.turn, model))
                    report.done += 1
                    self._sum_up(contestants)
        return report

    async def _try(self, turn: TurnFacts, model: str) -> Try:
        """Let one model take one turn, and find out whether it is the recorded step.

        Args:
            turn: The turn.
            model: The model's id.

        Returns:
            The model's choice. A model that could not answer is a result too.
        """
        label = f"Turn {turn.ref.turn} of {turn.ref.workflow_id} on {self._name(model)}"
        try:
            result: Try = await workflow.execute_activity(
                rerun.try_turn, TryRequest(turn.ref, model), **limited_options(rerun.LONGEST_ANSWER, TRIES, label)
            )
        except ActivityError as error:
            reason = str(error.cause or error)
            return Try(model, same="no", why="It did not answer.", error=reason)
        if not result.same:
            try:
                verdict = await workflow.execute_activity(
                    rerun.judge, JudgeRequest(turn.ref, result.full), **limited_options(30, TRIES, "Is that the same?")
                )
                result.same, result.why = "yes" if verdict.same else "no", verdict.why
            except ActivityError:
                result.same, result.why = "no", "Nobody could judge it, so it counts as different."
        return result

    def _sum_up(self, contestants: list[str]) -> None:
        """Bring the sums and the decision up to date.

        Args:
            contestants: The models, the current one first.
        """
        tries = [one for entry in self._report.turns for one in entry.tries]
        self._report.summaries = [summarise(model, tries) for model in contestants]
        if len(contestants) == 2:
            decision = choose(self._report.summaries[0], self._report.summaries[1], self._names)
            self._report.replace, self._report.why = decision.replace, decision.why
        else:
            self._report.why = f"{self._name(contestants[0])} against itself: how often it takes the same step again."

    def _name(self, model: str) -> str:
        """Find what people call a model."""
        return self._names.get(model, model)

    @workflow.query
    def report(self) -> Report:
        """How far it is, and what it found so far."""
        return self._report
