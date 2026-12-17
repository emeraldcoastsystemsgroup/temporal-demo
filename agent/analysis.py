"""What the recorded runs add up to. Plain code and simple statistics: no model is asked.

One choice of a model is chance. Many choices show a pattern, and Temporal keeps them all. This file counts: how often
two models take the same step, which action follows which outcome, and where the time goes. With each share goes the
least it can be expected to be, so that three out of three does not look like certainty.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import math
import statistics
from collections import Counter, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, field

from .actions import ANSWER, action_of, outcome_of
from .history import PostRecord, Said, Turn

CONFIDENCE = 1.96
"""How many standard deviations "at least" stands for: 95 % confidence."""

ENOUGH = 20
"""A model is not chosen on fewer tries than this."""

FASTER = 0.8
"""Nor when it needs more than this share of the current one's time."""

STREAMED = 0.05
"""Some servers send a tool call in one piece. An answer written in fewer seconds than this says nothing about speed."""

STEADY = 0.8
"""An action that follows in at least this share of cases, with 95 % confidence, could be plain code."""

BEGINNING = "a new post"
"""The situation before a post's first action."""


@dataclass
class Try:
    """One answer of a model to a recorded input. ``same`` is yes, no, or empty when it did not answer."""

    model: str
    action: str = ""
    shown: str = ""
    full: str = ""
    same: str = ""
    why: str = ""
    first: float = 0.0
    seconds: float = 0.0
    tokens_in: int = 0
    tokens_out: int = 0
    error: str = ""


@dataclass
class Summary:
    """What all tries of one model add up to."""

    model: str
    tries: int = 0
    same: int = 0
    failed: int = 0
    at_least: float = 0.0
    first: float = 0.0
    seconds: float = 0.0
    tokens_per_second: float = 0.0

    @property
    def share(self) -> float:
        """The share of tries that took the recorded step."""
        return self.same / self.tries if self.tries else 0.0


@dataclass
class Choice:
    """Whether another model should replace the current one, and why."""

    replace: bool
    why: str


@dataclass
class ActionCount:
    """How often an action was chosen, and how it ended."""

    name: str
    chosen: int = 0
    seconds: float = 0.0
    outcomes: Counter[str] = field(default_factory=Counter)


@dataclass
class Pattern:
    """What the model does next in one situation, such as after "check stock: in stock"."""

    after: str
    then: str
    times: int
    total: int
    at_least: float

    @property
    def steady(self) -> bool:
        """Whether it is certain enough to be written as plain code."""
        return self.at_least >= STEADY


def at_least(hits: int, tries: int) -> float:
    """Find the smallest share that the counts allow, with 95 % confidence (Wilson's lower bound).

    Args:
        hits: How often it happened.
        tries: How often it could have.

    Returns:
        The share: 0.44 for 3 of 3, 0.84 for 20 of 20.
    """
    if not tries:
        return 0.0
    share, square = hits / tries, CONFIDENCE**2
    middle = share + square / (2 * tries)
    spread = CONFIDENCE * math.sqrt(share * (1 - share) / tries + square / (4 * tries**2))
    return max(0.0, (middle - spread) / (1 + square / tries))


def matches(recorded: Said, other: Said) -> bool | None:
    """Compare two choices with plain code, as far as that goes.

    Args:
        recorded: What the model chose then.
        other: What a model chose now.

    Returns:
        True when they are the same, False when they are different actions. None when the action is the same and what
        it was given differs, such as two answers in other words: somebody who can read has to decide.
    """
    if recorded.full == other.full:
        return True
    return False if recorded.action != other.action else None


def summarise(model: str, tries: Sequence[Try]) -> Summary:
    """Add up the tries of one model.

    Args:
        model: The model's id.
        tries: Every try; those of other models are left out.

    Returns:
        The sums and the medians.
    """
    own = [one for one in tries if one.model == model]
    answered = [one for one in own if not one.error]
    same = sum(one.same == "yes" for one in own)
    streamed = [one for one in answered if one.seconds - one.first >= STREAMED]
    writing = sum(one.seconds - one.first for one in streamed)
    return Summary(
        model,
        tries=len(own),
        same=same,
        failed=len(own) - len(answered),
        at_least=at_least(same, len(own)),
        first=statistics.median([one.first for one in answered] or [0.0]),
        seconds=statistics.median([one.seconds for one in answered] or [0.0]),
        tokens_per_second=sum(one.tokens_out for one in streamed) / writing if streamed else 0.0,
    )


def choose(current: Summary, other: Summary, names: dict[str, str]) -> Choice:
    """Decide whether another model should replace the current one.

    The current model does not always repeat itself either. So the other one is not measured against perfection, but
    against how often the current one takes the same step again.

    Args:
        current: The current model's sums.
        other: The other model's sums, over the same inputs.
        names: What people call each model.

    Returns:
        The decision and its reason.
    """
    this, that = names.get(current.model, current.model), names.get(other.model, other.model)
    time = f"{that} needs {other.seconds:.2f} s a turn, {this} {current.seconds:.2f} s"
    repeats = f"{this} itself {current.same} of {current.tries}"
    steps = f"{that} took the same step {other.same} of {other.tries} times, {repeats}"
    if min(current.tries, other.tries) < ENOUGH:
        return Choice(False, f"Too few tries to decide: {other.tries} of {ENOUGH}. So far {steps}, and {time}.")
    if other.share < current.share:
        return Choice(False, f"Keep {this}: {steps}.")
    if other.seconds > current.seconds * FASTER:
        return Choice(False, f"Keep {this}: {steps}, but the time saved is under {1 - FASTER:.0%} ({time}).")
    return Choice(True, f"Use {that}: {steps}, and {time}.")


def count_actions(posts: Sequence[PostRecord]) -> list[ActionCount]:
    """Count which actions the model chose and how each ended.

    Args:
        posts: The posts to look at.

    Returns:
        One entry for each action, the most frequent first.
    """
    counts: dict[str, ActionCount] = {}
    for post in posts:
        for name, outcome, seconds in _steps(post):
            entry = counts.setdefault(name, ActionCount(name))
            entry.chosen += 1
            entry.seconds += seconds
            entry.outcomes[outcome] += 1
    return sorted(counts.values(), key=lambda entry: -entry.chosen)


def patterns(posts: Sequence[PostRecord]) -> list[Pattern]:
    """Find what the model does next in each situation, and how sure that is.

    Args:
        posts: The posts to look at.

    Returns:
        The most frequent next action of each situation, the surest first.
    """
    following: dict[str, Counter[str]] = defaultdict(Counter)
    for post in posts:
        situation = BEGINNING
        for name, outcome, _ in _steps(post):
            following[situation][name] += 1
            situation = f"{name}: {outcome}"
    found = []
    for situation, nexts in following.items():
        (then, times), total = nexts.most_common(1)[0], nexts.total()
        found.append(Pattern(situation, then, times, total, at_least(times, total)))
    return sorted(found, key=lambda pattern: -pattern.at_least)


def _steps(post: PostRecord) -> list[tuple[str, str, float]]:
    """List a post's actions with their outcomes and the seconds they took, in order. The last one is the answer."""
    steps = [(action_of(tool.name, tool.input), outcome_of(tool), tool.seconds) for tool in post.tools]
    return [*steps, (ANSWER, "answered", post.calls[-1].seconds if post.calls else 0.0)] if post.ended else steps


@dataclass
class Times:
    """Where a post's time went, in seconds."""

    total: float = 0.0
    reading: float = 0.0
    writing: float = 0.0
    tools: float = 0.0
    person: float = 0.0

    @property
    def rest(self) -> float:
        """What is left: Temporal between the steps, and retries."""
        return max(0.0, self.total - self.reading - self.writing - self.tools - self.person)


def times(post: PostRecord, now: float) -> Times:
    """Add up where a post's time went.

    Args:
        post: The post.
        now: The end of a post that is still being answered, in Unix seconds.

    Returns:
        The sums. A tool that a person had to allow counts without that wait.
    """
    end = post.ended or now
    person = sum((wait.ended or end) - wait.began for wait in post.waits)
    tools = sum(max(0.0, tool.seconds - _waited(post, tool.began, tool.seconds, end)) for tool in post.tools)
    return Times(
        total=end - post.began,
        reading=sum(call.first for call in post.calls),
        writing=sum(call.seconds - call.first for call in post.calls),
        tools=tools,
        person=person,
    )


def _waited(post: PostRecord, began: float, seconds: float, end: float) -> float:
    """How much of a tool's time a person needed to allow it."""
    return sum(max(0.0, min(began + seconds, wait.ended or end) - max(began, wait.began)) for wait in post.waits)


def findings(post: PostRecord, steps: Sequence[Turn], now: float) -> list[str]:
    """Say what would make a post faster, from its own record.

    Args:
        post: The post.
        steps: Its turns, from ``history.turns``.
        now: The end of a post that is still being answered, in Unix seconds.

    Returns:
        The findings, the one with the most time in it first.
    """
    if not post.calls:
        return ["This post was answered before the times of single actions were recorded. Post again to see them."]
    spent = times(post, now)
    tokens = sum(call.tokens_out for call in post.calls)
    speed = f"{tokens / spent.writing:.0f} tokens a second" if spent.writing else "one go"
    parts = [
        (spent.person, "a person deciding. No model and no worker was busy then, so a faster model changes nothing."),
        (spent.tools, "the tools. A faster model would not help here."),
        (spent.writing, f"the model writing {tokens:,} tokens, {speed}. A faster model or shorter answers would help."),
        (spent.reading, "the model reading its context before the first word. A shorter context would help."),
        (spent.rest, "everything between the actions: Temporal, retries, and the harness."),
    ]
    found = [
        f"{seconds / spent.total:.0%} of the time ({seconds:.1f} s) was {what}"
        for seconds, what in sorted(parts, key=lambda part: -part[0])
        if spent.total and seconds / spent.total >= 0.1
    ]
    asked = Counter((tool.name, tool.arguments) for step in steps for tool in step.said.tools)
    for (_, arguments), count in asked.items():
        if count > 1:
            found.append(f"The same tool was used {count} times with the same input: {arguments[:80]}")
    if len(steps) > 1:
        sizes = [len(str(step.request["messages"])) for step in steps]
        again = sum(sizes[:-1]) / sum(sizes)
        found.append(
            f"{again:.0%} of what the model was sent over these {len(steps)} turns had been sent before. Each context "
            "is the last one with something added, so the last one is all that has to be kept."
        )
    tried = sum(activity.attempts - 1 for activity in post.activities)
    if tried:
        found.append(f"{tried} {'try' if tried == 1 else 'tries'} failed and Temporal tried again.")
    return found
