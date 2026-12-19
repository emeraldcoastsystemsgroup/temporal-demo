"""Another model on the same input: the swap in a conversation, the recorded times, the comparison and the statistics.

The workflows, the activities, the sandbox and the worker are real. Only the two models are scripted.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from datetime import timedelta
from typing import Any

import pytest
from temporalio import activity
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment, WorkflowEnvironment
from temporalio.worker import Worker

from agent import activities, models, rerun, sandbox, tune
from agent.actions import ANSWER, UNEXPECTED, action_of, outcome_of
from agent.analysis import (
    BEGINNING,
    ENOUGH,
    Summary,
    Try,
    at_least,
    choose,
    count_actions,
    findings,
    patterns,
    summarise,
    times,
)
from agent.compare import CompareWorkflow, Comparison, Report
from agent.history import Activity, PostRecord, Wait, read_post, turns
from agent.rerun import TurnFacts, TurnRef
from agent.shared import ModelCall, ModelReply, ModelRequest, ToolUse, post_id, workspace
from agent.tune import CheckModelsWorkflow, CheckReport, CheckRequest
from demo import performance

from .chats import Chat, Models
from .model_server import refuse, say, shell, shop_call

needs_sandbox = pytest.mark.skipif(bool(sandbox.problem()), reason=sandbox.problem() or "a sandbox can be made")


def judged(pair: str, why: str) -> dict[str, Any]:
    """Script the judge's answer.

    Args:
        pair: How it sorts the two choices.
        why: Its reason.

    Returns:
        One entry for the script.
    """
    return say(json.dumps({"why": why, "pair": pair}))


# ------------------------------------------------------------------------------------------------ the models


async def test_a_model_that_is_not_in_the_list_is_refused_without_retries() -> None:
    with pytest.raises(ApplicationError) as refused:
        await ActivityEnvironment().run(activities.call_model, ModelRequest("a1", 1, 1, "unknown", asked="Hello"))
    assert (refused.value.type, refused.value.non_retryable) == ("NoSuchModel", True)


def test_a_chosen_default_stays_chosen() -> None:
    first, second, *_ = models.offered()
    assert models.default()["model"] == first.id
    models.choose(second.id, "It is faster.", 1.0)
    assert models.default() == {"model": second.id, "why": "It is faster.", "at": 1.0}
    assert models.find("") == second
    with pytest.raises(LookupError):
        models.choose("nobody", "", 1.0)


# ------------------------------------------------------------------------------------------------ what is recorded


@needs_sandbox
async def test_each_action_is_recorded_with_its_time(models_on: Models, start: Callable[[], Chat]) -> None:
    chat = start()
    models_on.model.begin(shell("sleep 0.4; echo hello"), say("It said hello."))
    await chat.ask("Say hello in the shell")
    post = await read_post(chat.client, post_id(chat.id, 1), 1)
    first, second = post.calls
    assert 0 < first.first <= first.seconds < 5
    assert (first.model, first.tokens_in, first.tokens_out) == ("scripted", 100, 7)
    (tool,) = post.tools
    assert 0.4 <= tool.seconds < 5
    assert first.began + first.seconds <= tool.began + 0.05
    assert tool.began + tool.seconds <= second.began


@needs_sandbox
async def test_every_turn_has_its_exact_input(models_on: Models, start: Callable[[], Chat]) -> None:
    chat = start()
    models_on.model.begin(say("Hello."), shell("echo one"), shell("echo two", "echo three"), say("Done."))
    await chat.ask("Hello")
    await chat.ask("Count to three in the shell")
    found = turns(await read_post(chat.client, post_id(chat.id, 2), 2))
    assert [turn.request for turn in found] == models_on.model.requests[1:]
    assert [turn.said.action for turn in found] == ["run a program", "run a program and run a program", ANSWER]
    assert found[1].said.shown == "echo two; echo three"


async def test_a_persons_decision_is_recorded_once(models_on: Models, start: Callable[[], Chat]) -> None:
    chat = start()
    models_on.model.begin(shop_call("order dock 10"), say("It was declined."))
    await chat.post("Order a dock")
    await chat.decide("decline")
    await chat.answered()
    post = await read_post(chat.client, post_id(chat.id, 1), 1)
    assert len(post.waits) == 1 and len(post.calls) == 2
    (tool,) = post.tools
    assert (action_of(tool.name, tool.input), outcome_of(tool)) == ("place an order", "declined")


# ------------------------------------------------------------------------------------------------ the comparison


async def compare(chat: Chat, model: str = "other", repeats: int = 1) -> Report:
    """Run the last post's inputs again on another model.

    Args:
        chat: The conversation.
        model: The other model.
        repeats: How often each model gets each input.

    Returns:
        The comparison's report.
    """
    comparison = Comparison(model, post_id(chat.id, chat.posts), chat.posts, times=repeats)
    name = f"compare-{uuid.uuid4().hex[:8]}"
    return await chat.client.execute_workflow(CompareWorkflow.run, comparison, id=name, task_queue=chat.queue)


@needs_sandbox
async def test_a_model_gets_exactly_the_recorded_inputs(models_on: Models, start: Callable[[], Chat]) -> None:
    chat = start()
    models_on.model.begin(shell("touch made; echo hello"), say("Done."))
    await chat.ask("Make a file in the shell")
    recorded = models_on.model.requests
    (workspace(chat.id) / "made").unlink()
    models_on.model.begin(shell("touch made; echo hello"), say("Done."), judged("agree", "both say it is done"))
    models_on.other.begin(shell("touch made; echo hello"), say("It is done."))
    report = await compare(chat)
    assert [request | {"model": "scripted"} for request in models_on.other.requests] == recorded
    assert [[one.same for one in entry.tries] for entry in report.turns] == [["yes", "yes"], ["yes", "yes"]]
    assert report.turns[1].tries[1].why == "both say it is done"
    assert not (workspace(chat.id) / "made").exists()  # a try never runs a tool
    assert (report.done, report.total) == (4, 4)


async def test_another_action_is_another_step_and_nobody_has_to_judge_it(
    models_on: Models, start: Callable[[], Chat]
) -> None:
    chat = start()
    models_on.model.begin(say("We have 14."))
    await chat.ask("Are there laptops?")
    models_on.model.begin(say("We have 14."), say("We have 14."))
    models_on.other.begin(shop_call("stock laptop"), refuse(400))
    report = await compare(chat, repeats=2)
    own, others = ([one for one in report.turns[0].tries if one.model == name] for name in ("scripted", "other"))
    assert [one.same for one in own] == ["yes", "yes"]
    assert [(one.action, one.same) for one in others] == [("check stock", "no"), ("", "no")]
    assert others[0].why == "Then: answer. Now: check stock."
    assert "HTTP 400" in others[1].error
    assert len(models_on.model.requests) == 2  # two tries and no question to the judge
    assert report.summaries[1].failed == 1 and not report.replace


async def test_a_model_against_itself_shows_how_often_it_repeats_its_step(
    models_on: Models, start: Callable[[], Chat]
) -> None:
    chat = start()
    models_on.model.begin(say("We have 14."))
    await chat.ask("Are there laptops?")
    models_on.model.begin(say("We have 14."), shop_call("stock laptop"))
    report = await compare(chat, "scripted", repeats=2)
    assert [(one.same, one.tries) for one in report.summaries] == [(1, 2)] and not report.replace
    assert report.why.endswith("against itself: how often it takes the same step again.")


async def test_the_judge_reads_both_answers_and_decides(models_on: Models, start: Callable[[], Chat]) -> None:
    chat = start()
    models_on.model.begin(say("We have 14."))
    await chat.ask("How many laptops are there?")
    models_on.model.begin(say("We have 14."), judged("contradict", "14 against 12"))
    models_on.other.begin(say("We have 12."))
    report = await compare(chat)
    assert [(one.same, one.why) for one in report.turns[0].tries][1] == ("no", "14 against 12")
    asked = models_on.model.sent(1, "user")[0]
    assert "How many laptops" in asked and "THEN:\nWe have 14." in asked and "NOW:\nWe have 12." in asked


async def test_a_comparison_does_not_copy_the_contexts(models_on: Models, start: Callable[[], Chat]) -> None:
    chat = start()
    models_on.model.begin(say("Yes."))
    await chat.ask("Is this a long text? " + "word " * 5000)
    models_on.model.begin(say("Yes."))
    models_on.other.begin(say("Yes."))
    name = f"compare-{uuid.uuid4().hex[:8]}"
    comparison = Comparison("other", post_id(chat.id, 1), 1)
    await chat.client.execute_workflow(CompareWorkflow.run, comparison, id=name, task_queue=chat.queue)
    history = await chat.client.get_workflow_handle(name).fetch_history()
    assert sum(event.ByteSize() for event in history.events) < 25_000


async def test_a_comparison_of_a_removed_post_says_so_and_ends(env: WorkflowEnvironment, agent_worker: str) -> None:
    report = await env.client.execute_workflow(
        CompareWorkflow.run,
        Comparison("other", "post-that-is-gone", 1),
        id=f"compare-{uuid.uuid4().hex[:8]}",
        task_queue=agent_worker,
        execution_timeout=timedelta(minutes=1),
    )
    assert report.why == "Nothing is recorded that could be run again." and not report.turns


# ------------------------------------------------------------------------------------------------ the monthly check


async def check(env: WorkflowEnvironment, seconds: float, same: bool, monkeypatch: pytest.MonkeyPatch) -> CheckReport:
    """Run a check of two models. The first one needs a second for each turn.

    Args:
        env: The test's Temporal Service.
        seconds: What the second one needs.
        same: Whether it takes the same steps.
        monkeypatch: Shortens the list of models.

    Returns:
        The check's report.
    """
    monkeypatch.setattr(tune, "TIMES", 1)
    first, second, *_ = models.offered()

    @activity.defn(name="latest_turns")
    async def latest_turns(model_id: str, most: int) -> list[TurnFacts]:
        """List turns without looking for them: the test server has no search."""
        return [TurnFacts(TurnRef("post-1-1", 1, place), "", ANSWER, "", model_id) for place in range(1, most + 1)]

    @activity.defn(name="try_turn")
    async def try_turn(request: rerun.TryRequest) -> Try:
        """Answer at once, with the time the test wants."""
        if request.model == first.id:
            return Try(first.id, ANSWER, same="yes", seconds=1.0)
        return Try(second.id, ANSWER, same="yes" if same else "no", seconds=seconds)

    @activity.defn(name="warm_up")
    async def warm_up(model_id: str) -> None:
        """Wake nobody up."""

    others = [step for step in rerun.ALL if step.__name__ not in ("latest_turns", "try_turn", "warm_up")]
    queue = f"check-{uuid.uuid4().hex[:8]}"
    async with Worker(
        env.client,
        task_queue=queue,
        workflows=[CheckModelsWorkflow, CompareWorkflow],
        activities=[*others, latest_turns, try_turn, warm_up],
    ):
        return await env.client.execute_workflow(
            CheckModelsWorkflow.run, CheckRequest(ENOUGH, 1), id=queue, task_queue=queue
        )


async def test_a_model_that_does_the_same_faster_becomes_the_default(
    env: WorkflowEnvironment, monkeypatch: pytest.MonkeyPatch
) -> None:
    report = await check(env, 0.5, True, monkeypatch)
    second = models.offered()[1]
    assert (report.changed, report.model, report.turns) == (True, second.id, ENOUGH)
    assert models.default()["model"] == second.id
    assert models.default()["why"] == report.why[0]


@pytest.mark.parametrize(("seconds", "same", "reason"), [(0.5, False, "same step 0 of 20"), (0.9, True, "under 20%")])
async def test_a_model_that_is_not_better_does_not(
    seconds: float, same: bool, reason: str, env: WorkflowEnvironment, monkeypatch: pytest.MonkeyPatch
) -> None:
    report = await check(env, seconds, same, monkeypatch)
    assert not report.changed and report.why[0].startswith("Keep ") and reason in report.why[0]
    assert models.default()["model"] == models.offered()[0].id


def test_the_check_runs_on_the_first_of_the_month() -> None:
    schedule = tune.define()
    (first,) = schedule.spec.calendars
    assert (first.day_of_month[0].start, first.hour[0].start, first.month[0].start, first.month[0].end) == (1, 3, 1, 12)


# ------------------------------------------------------------------------------------------------ the statistics


@pytest.mark.parametrize(
    ("tool", "given", "output", "ok", "expected"),
    [
        ("shop", "stock laptop", '{"item": "laptop", "in_stock": 14}', True, ("check stock", "in stock")),
        ("shop", "stock headset", '{"item": "headset", "in_stock": 0}', True, ("check stock", "sold out")),
        ("shop", "stock moon", "moon is not an item we sell", False, ("check stock", "not an item")),
        ("shop", "stock laptop", "Segmentation fault", True, ("check stock", UNEXPECTED)),
        ("shop", "order dock 10", '{"id": "order-1", "item": "dock"}', True, ("place an order", "placed")),
        (
            "shop",
            "order dock 10",
            "The person declined this. Do not try it again.",
            False,
            ("place an order", "declined"),
        ),
        ("shop", "recent", '[{"id": "order-1"}]', True, ("list processes", "listed")),
        ("shell", "python3 primes.py", "2 3 5", True, ("run a program", "worked")),
        ("shell", "python3 primes.py", "", False, ("run a program", "failed")),
        ("write", "primes.py", "wrote 9 bytes to primes.py", True, ("write a file", "written")),
        ("list", ".", "no files", True, ("look in files", "found")),
        ("draw", "{}", "No tool named draw. The tools are shell, shop.", False, ("draw", "no such tool")),
    ],
)
def test_every_action_has_a_name_and_an_outcome(
    tool: str, given: str, output: str, ok: bool, expected: tuple[str, str]
) -> None:
    assert (action_of(tool, given), outcome_of(ToolUse(tool, given, output, ok))) == expected


def test_a_few_cases_do_not_look_like_certainty() -> None:
    assert at_least(0, 0) == 0
    assert at_least(3, 3) == pytest.approx(0.44, abs=0.01)
    assert at_least(20, 20) == pytest.approx(0.84, abs=0.01)
    assert at_least(10, 20) < 0.5


def tries(model: str, same: int, total: int, seconds: float) -> Summary:
    """Sum up the tries of a model.

    Args:
        model: The model's id.
        same: How many of them took the recorded step.
        total: How many there are.
        seconds: What each one took.

    Returns:
        The sums.
    """
    return summarise(
        model, [Try(model, same="yes" if place < same else "no", seconds=seconds) for place in range(total)]
    )


def test_a_model_is_measured_against_how_often_the_current_one_repeats_itself() -> None:
    names = {"old": "Old", "new": "New"}
    assert choose(tries("old", 18, 20, 1.0), tries("new", 18, 20, 0.5), names).replace
    assert not choose(tries("old", 18, 20, 1.0), tries("new", 17, 20, 0.5), names).replace
    few = choose(tries("old", 5, 5, 1.0), tries("new", 5, 5, 0.1), names)
    assert not few.replace and few.why.startswith("Too few tries")


def post_of(*tools: ToolUse) -> PostRecord:
    """Make the record of a post that used some tools and then answered.

    Args:
        *tools: The tools.

    Returns:
        The record. Each call of the model took a second.
    """
    steps = []
    for place in range(len(tools) + 1):
        call = ModelCall("scripted", float(place * 2), 0.2, 1.0, 100, 10)
        asked = ModelRequest("1", 1, place + 1, results=[tools[place - 1]] if place else [])
        said = ModelReply("Done." if place == len(tools) else "", call=call)
        label = f"Agentic turn {place + 1}"
        steps.append(Activity(label, "call_model", call.began, call.began, call.began + 1.0, asked=asked, reply=said))
    end = float(len(tools) * 2 + 1)
    return PostRecord("post-1-1", 1, "Do it", 0.0, end, steps)


def stock(count: int, began: float = 1.0) -> ToolUse:
    """Make a look into the warehouse.

    Args:
        count: How many it found.
        began: When it began.

    Returns:
        The tool's record.
    """
    return ToolUse("shop", "stock dock", f'{{"in_stock": {count}}}', True, began, 1.0)


def order(began: float = 3.0) -> ToolUse:
    """Make an order that was placed.

    Args:
        began: When it began.

    Returns:
        The tool's record.
    """
    return ToolUse("shop", "order dock 10", '{"id": "order-1"}', True, began, 1.0)


def test_choices_are_random_and_their_pattern_shows() -> None:
    posts = [post_of(stock(3), order())] * 18 + [post_of(stock(0))] * 2
    counted = {entry.name: dict(entry.outcomes) for entry in count_actions(posts)}
    assert counted[ANSWER] == {"answered": 20}
    assert counted["check stock"] == {"in stock": 18, "sold out": 2}
    found = {pattern.after: pattern for pattern in patterns(posts)}
    assert (found[BEGINNING].then, found[BEGINNING].times, found[BEGINNING].total) == ("check stock", 20, 20)
    assert found["check stock: in stock"].then == "place an order" and found["check stock: in stock"].steady
    assert found["check stock: sold out"].then == ANSWER and not found["check stock: sold out"].steady


def test_the_findings_say_where_the_time_went() -> None:
    post = post_of(order())
    post.waits = [Wait(3.1, 3.9)]
    post.ended = 5.0
    post.activities[0].attempts = 3
    said = findings(post, [], 0)
    assert said[0].startswith("40% of the time (2.0 s) was everything between the actions")
    assert said[1].startswith("32% of the time (1.6 s) was the model writing 20 tokens")
    assert said[2].startswith("16% of the time (0.8 s) was a person deciding")
    assert any("2 tries failed" in line for line in said)
    old = PostRecord("post-1-1", 1, "Do it", 0.0, 1.0, [Activity("Agentic turn 1", "call_model", 0.0, 0.0, 1.0)])
    assert "before the times" in findings(old, [], 0)[0]


def test_the_time_a_person_needs_is_not_the_tools() -> None:
    post = post_of(order(began=1.0))
    post.waits = [Wait(1.1, 1.9)]
    spent = times(post, 0)
    assert (round(spent.tools, 3), round(spent.person, 3)) == (0.2, 0.8)
    assert spent.total == pytest.approx(spent.reading + spent.writing + spent.tools + spent.person + spent.rest)
    row = performance.picture(post, 0, {})["rows"][1]
    assert [segment["state"] for segment in row["segments"]] == ["done", "person", "done"]


def test_the_picture_has_a_row_for_every_action() -> None:
    post = post_of(stock(3), order())
    rows = performance.picture(post, 0, {})["rows"]
    assert [row["label"] for row in rows] == [
        "Turn 1: scripted",
        "check stock: in stock",
        "Turn 2: scripted",
        "place an order: placed",
        "Turn 3: scripted",
    ]
    assert [segment["state"] for segment in rows[0]["segments"]] == ["reading", "writing"]
