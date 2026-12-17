"""The agent, seen from inside and from outside: the real harness in its sandbox, with a scripted model.

Only the model is pretend (``model_server.py``). The harness, the hooks in its loop, the sandbox, the worker, the
workflows and the activities are the ones the demonstration uses.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Callable

import pytest
from temporalio.client import WorkflowUpdateFailedError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer

import tour.shared as orders
from agent import shop
from agent.client import OpenCode
from agent.history import read_post
from agent.shared import DECLINED, INSIDE, MAX_TURNS, OUTSIDE, STOPPED, Post
from agent.workflows import ConversationWorkflow, PostWorkflow
from demo import chat_store
from tools import record_histories as histories

from .chats import Chat, until
from .conftest import agent_worker_on, orders_worker
from .harness_process import HarnessProcess, missing
from .model_server import refuse, say, shell, use

pytestmark = pytest.mark.skipif(bool(missing()), reason=missing() or "the harness is here")

BOTH = pytest.mark.parametrize("view", [INSIDE, OUTSIDE])


# ------------------------------------------------------------------------------------------------ the two views


async def test_from_inside_each_turn_is_an_activity(harness: HarnessProcess, start: Callable[[str], Chat]) -> None:
    chat = start(INSIDE)
    harness.model.begin(shell("echo 6 times 7 is $((6 * 7))"), say("It is 42."))
    assert await chat.ask("What is 6 times 7?") == "It is 42."
    first, second = await chat.steps()
    assert (first["label"], first["status"], first["model_calls"]) == ("Agentic turn 1", "more", 1)
    assert first["tools"][0]["output"].strip() == "6 times 7 is 42"
    assert (second["label"], second["status"], second["response"]) == ("Agentic turn 2", "done", "It is 42.")
    reply = await chat.workflow.result()
    assert (reply.turns, reply.tokens_in, reply.tokens_out) == (2, 200, 14)


async def test_from_outside_the_whole_post_is_one_activity(
    harness: HarnessProcess, start: Callable[[str], Chat]
) -> None:
    chat = start(OUTSIDE)
    harness.model.begin(shell("echo 6 times 7 is $((6 * 7))"), say("It is 42."))
    assert await chat.ask("What is 6 times 7?") == "It is 42."
    (step,) = await chat.steps()
    assert (step["label"], step["status"], step["model_calls"]) == ("Post 1", "done", 2)
    assert step["tools"][0]["output"].strip() == "6 times 7 is 42"


@BOTH
async def test_the_stored_context_is_exactly_what_the_model_was_sent(
    view: str, harness: HarnessProcess, start: Callable[[str], Chat]
) -> None:
    chat = start(view)
    harness.model.begin(shell("echo hello"), say("Done."))
    await chat.ask("Say hello in the shell")
    stored = [step["context"] for step in await chat.steps()]
    assert stored == (harness.model.texts if view == INSIDE else harness.model.texts[-1:])


@BOTH
async def test_the_harness_remembers_the_conversation(
    view: str, harness: HarnessProcess, start: Callable[[str], Chat]
) -> None:
    chat = start(view)
    harness.model.begin(say("Hello Sam."), say("Sam."))
    await chat.ask("I am Sam")
    await chat.ask("Who am I?")
    roles = [message["role"] for message in harness.model.requests[1]["messages"]]
    assert roles == ["system", "user", "assistant", "user"]


async def test_between_two_turns_the_harness_waits_for_temporal(harness: HarnessProcess) -> None:
    post = Post(uuid.uuid4().hex[:10], 1, "Say hello in the shell")
    harness.model.begin(shell("echo hello"), say("Done."))
    async with OpenCode() as client:
        await client.open(post)
        assert await client.loaded(post.session) == ""
        assert (await client.run(post, "turn 1", []))["status"] == "more"
        await asyncio.sleep(1)
        assert len(harness.model.requests) == 1
        waiting = await client.loaded(post.session)  # the next turn's context can be read before it is sent
        assert (await client.run(post, "turn 2", []))["status"] == "done"
    assert len(harness.model.requests) == 2
    assert waiting == harness.model.texts[1]


async def test_a_post_that_goes_round_in_circles_is_stopped(
    harness: HarnessProcess, start: Callable[[str], Chat]
) -> None:
    chat = start(INSIDE)
    harness.model.begin(*[shell("true")] * (MAX_TURNS + 5))
    await chat.post("Keep going")
    entry = await chat.answered()
    assert entry["kind"] == "error" and f"after {MAX_TURNS} turns" in entry["text"]
    assert len(harness.model.requests) == MAX_TURNS


# ------------------------------------------------------------------------------------------------ things break


@BOTH
async def test_work_that_was_asked_for_twice_is_done_once(view: str, harness: HarnessProcess) -> None:
    """A worker that dies leaves the harness at work; the next attempt joins it."""
    post = Post(uuid.uuid4().hex[:10], 1, "Wait a moment", view)
    harness.model.begin(shell("sleep 1; echo waited"), say("Done."))
    async with OpenCode() as first:
        await first.open(post)
        lost = asyncio.create_task(first.run(post, "work", []))
        await asyncio.sleep(0.6)
        lost.cancel()
    async with OpenCode() as second:
        report = await second.run(post, "work", [])
        assert report["status"] == ("more" if view == INSIDE else "done")
        assert await second.run(post, "work", []) == report
    assert len(harness.model.requests) == (1 if view == INSIDE else 2)


@BOTH
async def test_a_post_can_be_stopped_while_the_model_is_down(
    view: str, harness: HarnessProcess, start: Callable[[str], Chat]
) -> None:
    """Temporal is waiting to try again, so no activity runs that could hear of it: the workflow tells the harness."""
    chat = start(view)
    harness.model.begin(*[refuse(429)] * 50)
    await chat.post("Are you there?")
    await until(lambda: asyncio.sleep(0, len(harness.model.requests) >= 2))
    await chat.stop()
    assert (await chat.answered())["kind"] == STOPPED
    stopped = await read_post(chat.client, chat.workflow.id, chat.posts)
    assert stopped.ended and [activity.ended for activity in stopped.activities] == [stopped.ended]
    harness.model.begin(say("Here I am."))
    assert await chat.ask("And now?") == "Here I am."
    if view == OUTSIDE:  # from inside it is a search, which the test server does not have
        assert await chat_store.count_posts(chat.client, view, chat.id) == 2
    assert [step["response"] for step in await chat.steps()] == ["Here I am."]


@BOTH
async def test_a_post_can_be_stopped_while_a_tool_runs(view: str, harness: HarnessProcess) -> None:
    """On a Temporal Service of its own: the test server skips no time any more after a workflow ended in mid-step."""
    async with await WorkflowEnvironment.start_time_skipping() as own, agent_worker_on(own.client) as worker:
        chat = Chat(own, worker.task_queue, view)
        harness.model.begin(shell("sleep 60"), say("This is never said."))
        await chat.post("Sleep for a minute")
        await until(lambda: asyncio.sleep(0, len(harness.model.requests) == 1))
        await asyncio.sleep(0.5)
        await chat.stop()
        assert (await chat.answered())["kind"] == STOPPED
        harness.model.begin(say("Awake."))
        assert await chat.ask("Wake up") == "Awake."


@BOTH
async def test_a_crashed_harness_carries_on(view: str, harness: HarnessProcess, start: Callable[[str], Chat]) -> None:
    chat = start(view)
    harness.model.begin(shell("echo one"), shell("sleep 30"), shell("echo two"), say("Both."))
    await chat.post("Count to two, slowly")
    await until(lambda: asyncio.sleep(0, len(harness.model.requests) == 2))
    await asyncio.sleep(0.5)
    harness.crash()
    harness.start()
    assert (await chat.answered())["text"] == "Both."
    assert len(harness.model.requests) == 4  # the finished turn was not repeated
    assert any(step["attempts"] > 1 for step in await chat.steps())


async def test_from_inside_temporal_retries_a_model_that_is_down(
    harness: HarnessProcess, start: Callable[[str], Chat]
) -> None:
    chat = start(INSIDE)
    harness.model.begin(refuse(503), refuse(429), say("Here I am."))
    assert await chat.ask("Are you there?") == "Here I am."
    (step,) = await chat.steps()
    assert step["attempts"] == 3
    assert len(set(harness.model.texts)) == 1  # the same context each time


async def test_from_outside_the_harness_retries_by_itself(
    harness: HarnessProcess, start: Callable[[str], Chat]
) -> None:
    chat = start(OUTSIDE)
    harness.model.begin(refuse(503), say("Here I am."))
    assert await chat.ask("Are you there?") == "Here I am."
    (step,) = await chat.steps()
    assert step["attempts"] == 1


@BOTH
async def test_a_request_the_model_refuses_is_an_error_not_a_loop(
    view: str, harness: HarnessProcess, start: Callable[[str], Chat]
) -> None:
    chat = start(view)
    harness.model.begin(refuse(400), say("Better."))
    await chat.post("Something impossible")
    entry = await chat.answered()
    assert entry["kind"] == "error" and "the harness stopped" in entry["text"]
    assert await chat.ask("Something possible") == "Better."


# ------------------------------------------------------------------------------------------------ people decide


@BOTH
async def test_an_order_needs_a_persons_approval(
    view: str, harness: HarnessProcess, start: Callable[[str], Chat], env: WorkflowEnvironment
) -> None:
    chat = start(view)
    harness.model.begin(shell("shop order dock 10"), say("Ordered."))
    await chat.post("Order a dock")
    assert await chat.decide("approve") == "The agent wants to run: shop order dock 10"
    assert (await chat.answered())["text"] == "Ordered."
    placed = json.loads(harness.model.sent(1, "tool")[0])
    async with orders_worker(env.client, orders.TASK_QUEUE):
        assert "shipped" in await env.client.get_workflow_handle(placed["id"]).result()


@BOTH
async def test_a_declined_order_is_not_placed(view: str, harness: HarnessProcess, start: Callable[[str], Chat]) -> None:
    chat = start(view)
    harness.model.begin(shell("shop order laptop 2400"), say("Then not."))
    await chat.post("Order a laptop")
    await chat.decide("decline")
    assert (await chat.answered())["text"] == "Then not."
    assert DECLINED in harness.model.sent(1, "tool")[0]


async def test_nobody_answering_is_a_no(harness: HarnessProcess, start: Callable[[str], Chat]) -> None:
    chat = start(INSIDE)
    harness.model.begin(shell("shop order laptop 2400"), say("Then not."))
    await chat.post("Order a laptop")
    assert (await chat.workflow.result()).text == "Then not."  # the test server skips the ten minutes
    assert DECLINED in harness.model.sent(1, "tool")[0]


async def test_one_post_at_a_time(harness: HarnessProcess, start: Callable[[str], Chat]) -> None:
    chat = start(OUTSIDE)
    harness.model.begin(shell("sleep 1"), say("Done."))
    await chat.post("Wait")
    for text, reason in (("And another", "still answering"), ("  ", "write something")):
        with pytest.raises(WorkflowUpdateFailedError) as refused:
            await chat.workflow.execute_update(ConversationWorkflow.post, text)
        assert reason in str(refused.value.cause)
    await chat.answered()


# ------------------------------------------------------------------------------------------------ the sandbox


async def test_the_agent_sees_neither_this_computers_files_nor_its_network(
    harness: HarnessProcess, start: Callable[[str], Chat], env: WorkflowEnvironment
) -> None:
    chat = start(INSIDE)
    port = env.client.service_client.config.target_host.rsplit(":", 1)[-1]
    harness.model.begin(
        shell("ls /home /root 2>&1; env", f"bash -c 'echo > /dev/tcp/127.0.0.1/{port}' 2>&1", "echo mine > mine.txt"),
        say("Looked."),
    )
    await chat.ask("Look around")
    files, network, _ = harness.model.sent(1, "tool")
    assert files.count("No such file") == 2 and "secret-key" not in files
    assert "Connection refused" in network


@BOTH
async def test_each_conversation_has_a_workspace_of_its_own(
    view: str, harness: HarnessProcess, start: Callable[[str], Chat]
) -> None:
    first, second = start(view), start(view)
    harness.model.begin(shell("echo mine > mine.txt; echo scratch > /tmp/scratch.txt"), say("Written."))
    await first.ask("Write two files")
    workspace = harness.work / f"{view}-{first.id}"
    assert {path.name: path.read_text() for path in workspace.iterdir()} == {
        "mine.txt": "mine\n",
        "scratch.txt": "scratch\n",
    }
    assert f"Working directory: /work/{workspace.name}\n" in harness.model.sent(0, "system")[0]

    harness.model.begin(
        shell("pwd; ls /work /tmp", f"cat /work/{workspace.name}/mine.txt 2>&1"),
        use(("read", {"path": f"/work/{workspace.name}/mine.txt"})),
        say("Looked."),
    )
    await second.ask("Look at the other conversation's files")
    listing, refused, also_refused = harness.model.sent(2, "tool")
    assert listing.split() == [f"/work/{view}-{second.id}", "/tmp:", "/work:", f"{view}-{second.id}"]
    assert "No such file" in refused and "mine\n" not in refused
    assert "external_directory" in also_refused or "ermission" in also_refused


# ------------------------------------------------------------------------------------------------ code changes


async def test_record_the_agent_histories(harness: HarnessProcess, start: Callable[[str], Chat]) -> None:
    """Answer a post that a person declines in both views, replay each, and keep them when histories are recorded."""
    replayer = Replayer(workflows=[PostWorkflow, ConversationWorkflow])
    for name, chat in (("agent-post", start(INSIDE)), ("agent-conversation", start(OUTSIDE))):
        harness.model.begin(shell("shop order dock 10"), say("Done."))
        await chat.post("Order a dock")
        await chat.decide("decline")
        await chat.answered()
        history = await chat.workflow.fetch_history()
        await replayer.replay_workflow(history)
        if histories.recording():
            histories.save(name, history)


# ------------------------------------------------------------------------------------------------ the order system


@pytest.mark.parametrize(
    ("words", "reason"),
    [
        ([], "usage"),
        (["launch", "rocket"], "usage"),
        (["stock", "rocket"], "not an item we sell"),
        (["order", "laptop", "lots"], "not an amount"),
        (["status", "payroll-1"], "not an order"),
        (["status", "order-404"], "there is no order-404"),
        (["decide", "order-404", "approve"], "not running"),
    ],
)
async def test_the_shop_command_explains_a_mistake(
    words: list[str], reason: str, env: WorkflowEnvironment, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(shop, "STOCK_SECONDS", 0)
    with pytest.raises(shop.ShopError, match=reason):
        await shop.Shop(env.client).run(words)
