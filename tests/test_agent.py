"""The agent's loop as Temporal runs it: the real workflows, activities and sandbox, with a scripted model.

Only the model is pretend (``model_server.py``). The conversation, each post's loop, the model calls, the tools in
their sandbox, the person's decisions and the privileged worker are the ones the demonstration uses.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Callable
from pathlib import Path

import pytest
import temporalio.workflow
from temporalio.client import WorkflowUpdateFailedError
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment, WorkflowEnvironment
from temporalio.worker import Replayer, Worker

import tour.shared as orders
from agent import activities, sandbox, shop
from agent import shared as agent_shared
from agent.history import read_post, turns
from agent.shared import APPROVAL_SECONDS, DECLINED, MAX_TURNS, PREVIEW, STOPPED, ToolCall, ToolRequest, post_id
from agent.workflows import ConversationWorkflow, PostWorkflow
from tools import record_histories as histories

from .chats import API_KEY, Chat, Models, StepsWorker, until
from .conftest import agent_worker_on, orders_worker, privileged_worker_on
from .model_server import refuse, say, shell, shop_call, use

needs_sandbox = pytest.mark.skipif(bool(sandbox.problem()), reason=sandbox.problem() or "a sandbox can be made")


# ------------------------------------------------------------------------------------------------ the loop


async def test_an_answer_without_tools_is_one_model_call(models_on: Models, start: Callable[[], Chat]) -> None:
    chat = start()
    models_on.model.begin(say("Hello."))
    assert await chat.ask("Hi") == "Hello."
    (step,) = await chat.steps()
    assert (step["label"], step["kind"], step["response"], step["tools"]) == ("Agentic turn 1", "model", "Hello.", [])
    reply = await chat.post_workflow.result()
    assert (reply.turns, reply.tokens_in, reply.tokens_out) == (1, 100, 7)


@needs_sandbox
async def test_a_tool_call_and_its_result_go_back_to_the_model(models_on: Models, start: Callable[[], Chat]) -> None:
    chat = start()
    models_on.model.begin(shell("echo 6 times 7 is $((6 * 7))"), say("It is 42."))
    assert await chat.ask("What is 6 times 7?") == "It is 42."
    assert models_on.model.sent(1, "tool") == ["6 times 7 is 42\n"]
    first, tool, second = await chat.steps()
    assert (first["label"], first["tools"]) == (
        "Agentic turn 1",
        [{"name": "shell", "input": "echo 6 times 7 is $((6 * 7))"}],
    )
    assert (tool["label"], tool["activity"], tool["output"], tool["ok"]) == (
        "Tool: shell: echo 6 times 7 is $((6 * 7))",
        "run_tool",
        "6 times 7 is 42\n",
        True,
    )
    assert (second["label"], second["response"]) == ("Agentic turn 2", "It is 42.")
    reply = await chat.post_workflow.result()
    assert (reply.turns, reply.tokens_in, reply.tokens_out) == (2, 200, 14)


async def test_the_stored_request_is_exactly_what_the_model_was_sent(
    models_on: Models, start: Callable[[], Chat]
) -> None:
    chat = start()
    models_on.model.begin(shop_call("stock dock"), say("Three."))
    await chat.ask("How many docks?")
    post = await read_post(chat.client, post_id(chat.id, 1), 1)
    assert [turn.request for turn in turns(post)] == models_on.model.requests
    assert [message["role"] for message in models_on.model.requests[1]["messages"]] == [
        "system",
        "user",
        "assistant",
        "tool",
    ]
    assert models_on.model.keys == [f"Bearer {API_KEY}"] * 2
    assert API_KEY not in json.dumps([str(event) for event in (await chat.post_workflow.fetch_history()).events])


async def test_the_conversation_is_remembered_from_one_post_to_the_next(
    models_on: Models, start: Callable[[], Chat]
) -> None:
    chat = start()
    models_on.model.begin(say("Hello Sam."), say("Sam."))
    await chat.ask("I am Sam")
    await chat.ask("Who am I?")
    roles = [message["role"] for message in models_on.model.requests[1]["messages"]]
    assert roles == ["system", "user", "assistant", "user"]
    assert models_on.model.sent(1, "user") == ["I am Sam", "Who am I?"]


async def test_another_model_goes_on_with_the_same_conversation(models_on: Models, start: Callable[[], Chat]) -> None:
    chat = start()
    models_on.model.begin(say("Hello Sam."))
    models_on.other.begin(say("You are Sam."))
    await chat.ask("I am Sam", "scripted")
    assert await chat.ask("Who am I?", "other") == "You are Sam."
    (request,) = models_on.other.requests
    assert [message["content"] for message in request["messages"][1:]] == ["I am Sam", "Hello Sam.", "Who am I?"]
    assert models_on.other.keys == [""]  # each server gets its own key, and this one has none
    log = (await chat.workflow.query(ConversationWorkflow.state))["log"]
    assert [entry["model"] for entry in log if entry["kind"] == "assistant"] == ["scripted", "other"]


async def test_a_post_that_goes_round_in_circles_is_stopped(models_on: Models, start: Callable[[], Chat]) -> None:
    chat = start()
    models_on.model.begin(*[shop_call("frobnicate")] * (MAX_TURNS + 5))
    await chat.post("Keep going")
    entry = await chat.answered()
    assert entry["kind"] == "error" and f"after {MAX_TURNS} turns" in entry["text"]
    assert len(models_on.model.requests) == MAX_TURNS


async def test_a_model_that_is_down_is_retried_by_temporal(models_on: Models, start: Callable[[], Chat]) -> None:
    chat = start()
    models_on.model.begin(refuse(503), refuse(429), say("Here I am."))
    assert await chat.ask("Are you there?") == "Here I am."
    (step,) = await chat.steps()
    assert step["attempts"] == 3
    assert len(set(models_on.model.texts)) == 1  # the same request each time


async def test_a_request_the_model_refuses_is_an_error_not_a_loop(models_on: Models, start: Callable[[], Chat]) -> None:
    chat = start()
    models_on.model.begin(refuse(400), say("Better."))
    await chat.post("Something impossible")
    entry = await chat.answered()
    assert entry["kind"] == "error" and "the model refused the request: HTTP 400" in entry["text"]
    assert await chat.ask("Something possible") == "Better."
    assert len(models_on.model.requests) == 2


async def test_the_order_system_answers_questions_on_the_agents_own_worker(
    models_on: Models, start: Callable[[], Chat], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(shop, "STOCK_SECONDS", 0)
    chat = start()
    models_on.model.begin(shop_call("stock laptop"), say("We have 14."))
    await chat.ask("Laptops?")
    assert json.loads(models_on.model.sent(1, "tool")[0]) == {"item": "laptop", "in_stock": 14}
    assert [step["activity"] for step in await chat.steps()] == ["call_model", "run_tool", "call_model"]


# ------------------------------------------------------------------------------------------------ people decide


async def test_an_approved_order_runs_on_the_privileged_worker(
    models_on: Models, start: Callable[[], Chat], env: WorkflowEnvironment
) -> None:
    chat = start()
    models_on.model.begin(shop_call("order dock 10"), say("Ordered."))
    await chat.post("Order a dock")
    assert await chat.decide("approve") == "The agent wants to run: shop order dock 10"
    assert (await chat.answered())["text"] == "Ordered."
    placed = json.loads(models_on.model.sent(1, "tool")[0])
    assert [step["activity"] for step in await chat.steps()] == ["call_model", "shop_order", "call_model"]
    post = await read_post(chat.client, post_id(chat.id, 1), 1)
    (wait,) = post.waits
    (tool,) = post.tools
    assert tool.began <= wait.began and wait.ended is not None and tool.began + tool.seconds >= wait.ended
    async with orders_worker(env.client, orders.TASK_QUEUE):
        assert "shipped" in await env.client.get_workflow_handle(placed["id"]).result()


async def test_a_declined_order_is_not_placed(models_on: Models, start: Callable[[], Chat]) -> None:
    chat = start()
    models_on.model.begin(shop_call("order laptop 2400"), say("Then not."))
    await chat.post("Order a laptop")
    await chat.decide("decline")
    assert (await chat.answered())["text"] == "Then not."
    assert models_on.model.sent(1, "tool") == [DECLINED]
    assert [step["activity"] for step in await chat.steps()] == ["call_model", "call_model"]


async def test_nobody_answering_is_a_no(models_on: Models, start: Callable[[], Chat], env: WorkflowEnvironment) -> None:
    chat = start()
    models_on.model.begin(shop_call("order laptop 2400"), say("Then not."))
    await chat.post("Order a laptop")
    await until(lambda: chat.post_workflow.query("awaiting"))
    await env.sleep(APPROVAL_SECONDS + 1)  # the test server skips the ten minutes
    assert (await chat.answered())["text"] == "Then not."
    assert models_on.model.sent(1, "tool") == [DECLINED]


async def test_the_privileged_tools_are_refused_on_the_agents_own_queue(models_on: Models) -> None:
    assert not {activities.shop_order, activities.shop_decide} & set(activities.ALL)
    assert set(activities.PRIVILEGED) == {activities.shop_order, activities.shop_decide}
    for command in ("order laptop 2400", "decide order-1001 approve"):
        call = ToolCall("shop", json.dumps({"command": command}), "call-0")
        with pytest.raises(ApplicationError) as refused:
            await ActivityEnvironment().run(activities.run_tool, ToolRequest("a1", call))
        assert refused.value.type == "PrivilegedTool" and refused.value.non_retryable
    with pytest.raises(ApplicationError, match="runs only shop order"):
        call = ToolCall("shop", json.dumps({"command": "decide order-1001 approve"}), "call-0")
        await ActivityEnvironment().run(activities.shop_order, ToolRequest("a1", call))
    assert agent_shared.privileged_queue("agent") == agent_shared.PRIVILEGED_QUEUE == "agent-privileged"
    assert agent_shared.privileged_queue("agent-java") == "agent-privileged-java"


async def test_an_approved_order_waits_for_the_privileged_worker(
    models_on: Models, quiet_server: WorkflowEnvironment
) -> None:
    """Without the privileged worker, the agent's own worker leaves the step alone: nobody else may run it.

    It has a test server of its own: the step that waits for a worker which comes later keeps a server from skipping
    time afterwards, and the session's server must go on skipping for the tests that follow.
    """
    env = quiet_server
    async with agent_worker_on(env.client) as worker:
        chat = Chat(env, worker.task_queue)
        models_on.model.begin(shop_call("order dock 10"), say("Ordered."))
        await chat.post("Order a dock")
        await chat.decide("approve")
        await asyncio.sleep(1.5)
        (pending,) = (await chat.post_workflow.describe()).raw_description.pending_activities
        assert (pending.activity_type.name, pending.attempt) == ("shop_order", 1)
        assert len(models_on.model.requests) == 1
        async with privileged_worker_on(env.client, worker.task_queue):
            assert (await chat.answered())["text"] == "Ordered."
        await chat.workflow.terminate()


# ------------------------------------------------------------------------------------------------ things break


@needs_sandbox
async def test_a_worker_killed_in_the_middle_of_a_post_is_finished_by_another(
    models_on: Models, env: WorkflowEnvironment, state_dir: Path
) -> None:
    queue = f"agent-test-{uuid.uuid4().hex[:8]}"
    workflows = Worker(env.client, task_queue=queue, workflows=[ConversationWorkflow, PostWorkflow])
    async with workflows:
        chat = Chat(env, queue)
        first = StepsWorker(env, queue, state_dir / "agent", models_on.settings)
        models_on.model.begin(shell("sleep 2; echo slept"), say("Done."))
        await chat.post("Sleep a little")

        async def tool_started() -> bool:
            """Whether the tool's activity has begun on the first worker."""
            pending = (await chat.post_workflow.describe()).raw_description.pending_activities
            return any(activity.activity_type.name == "run_tool" for activity in pending)

        await until(tool_started)
        await asyncio.sleep(0.5)
        first.kill()
        second = StepsWorker(env, queue, state_dir / "agent", models_on.settings)
        try:
            assert (await chat.answered(60))["text"] == "Done."
        finally:
            second.kill()
            await chat.workflow.terminate()
    model_call, tool, answer = await chat.steps()
    assert (model_call["attempts"], tool["attempts"], answer["attempts"]) == (1, 2, 1)
    assert tool["output"] == "slept\n"
    assert len(models_on.model.requests) == 2  # the model call that had finished was not made again


async def test_a_post_can_be_stopped_while_the_model_is_down(models_on: Models, start: Callable[[], Chat]) -> None:
    chat = start()
    models_on.model.begin(*[refuse(429)] * 50)
    await chat.post("Are you there?")
    await until(lambda: asyncio.sleep(0, len(models_on.model.requests) >= 2))
    await chat.stop()
    assert (await chat.answered())["kind"] == STOPPED
    stopped = await read_post(chat.client, post_id(chat.id, 1), 1)
    assert stopped.status == "canceled" and [activity.ended for activity in stopped.activities] == [stopped.ended]
    models_on.model.begin(say("Here I am."))
    assert await chat.ask("And now?") == "Here I am."
    assert [message["content"] for message in models_on.model.requests[0]["messages"][1:]] == ["And now?"]


@needs_sandbox
async def test_a_post_can_be_stopped_while_a_tool_runs(models_on: Models) -> None:
    """On a Temporal Service of its own: the test server skips no time any more after a workflow ended in mid-step."""
    async with await WorkflowEnvironment.start_time_skipping() as own, agent_worker_on(own.client) as worker:
        chat = Chat(own, worker.task_queue)
        models_on.model.begin(shell("sleep 60"), say("This is never said."))
        await chat.post("Sleep for a minute")
        await until(lambda: asyncio.sleep(0, len(models_on.model.requests) == 1))
        await asyncio.sleep(0.5)
        await chat.stop()
        assert (await chat.answered())["kind"] == STOPPED
        models_on.model.begin(say("Awake."))
        assert await chat.ask("Wake up") == "Awake."


async def test_one_post_at_a_time(models_on: Models, start: Callable[[], Chat]) -> None:
    chat = start()
    models_on.model.begin(refuse(503), say("Done."))
    await chat.post("Wait")
    for text, reason in (("And another", "still answering"), ("  ", "write something")):
        with pytest.raises(WorkflowUpdateFailedError) as refused:
            await chat.workflow.execute_update(ConversationWorkflow.post, text)
        assert reason in str(refused.value.cause)
    await chat.answered()
    with pytest.raises(WorkflowUpdateFailedError) as refused:
        await chat.stop()
    assert "no post is being answered" in str(refused.value.cause)


# ------------------------------------------------------------------------------------------------ large values


@needs_sandbox
async def test_a_context_over_two_megabytes_goes_through_by_reference(
    models_on: Models, start: Callable[[], Chat]
) -> None:
    chat = start()
    models_on.model.begin(shell("head -c 3000000 /dev/zero | tr '\\0' x"), say("That is long."))
    assert await chat.ask("Print three million x") == "That is long."
    assert models_on.model.sent(1, "tool") == ["x" * 3_000_000]
    assert len(models_on.model.texts[1]) > 3_000_000
    history = (await chat.post_workflow.fetch_history()).to_json_dict()
    assert _largest(history) < 4 * PREVIEW
    (tool,) = (await read_post(chat.client, post_id(chat.id, 1), 1)).tools
    assert len(tool.output) == PREVIEW and tool.full is not None


def _largest(value: object) -> int:
    """Find the largest payload in a history written as JSON: the length of its data, in base64."""
    if isinstance(value, dict):
        if {"metadata", "data"} <= value.keys():
            return len(str(value["data"]))
        return max((_largest(item) for item in value.values()), default=0)
    if isinstance(value, list):
        return max((_largest(item) for item in value), default=0)
    return 0


async def test_continue_as_new_keeps_the_conversation(
    models_on: Models, start: Callable[[], Chat], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(temporalio.workflow.Info, "is_continue_as_new_suggested", lambda self: True)
    chat = start()
    models_on.model.begin(say("Hello Sam."), say("You are Sam."))
    await chat.ask("I am Sam")
    first = (await chat.workflow.describe()).run_id
    assert await chat.ask("Who am I?") == "You are Sam."
    assert (await chat.workflow.describe()).run_id != first
    state = await chat.workflow.query(ConversationWorkflow.state)
    assert (state["posts"], [entry["text"] for entry in state["log"]]) == (
        2,
        ["I am Sam", "Hello Sam.", "Who am I?", "You are Sam."],
    )
    assert models_on.model.sent(1, "user") == ["I am Sam", "Who am I?"]


# ------------------------------------------------------------------------------------------------ the sandbox


@needs_sandbox
async def test_the_agent_sees_neither_this_computers_files_nor_its_network(
    models_on: Models, start: Callable[[], Chat], env: WorkflowEnvironment
) -> None:
    chat = start()
    port = env.client.service_client.config.target_host.rsplit(":", 1)[-1]
    models_on.model.begin(
        shell("ls /home /root 2>&1; env", f"bash -c 'echo > /dev/tcp/127.0.0.1/{port}' 2>&1", "echo mine > mine.txt"),
        say("Looked."),
    )
    await chat.ask("Look around")
    files, network, _ = models_on.model.sent(1, "tool")
    assert files.count("No such file") == 2 and API_KEY not in files
    assert "Network is unreachable" in network or "Connection refused" in network


@needs_sandbox
async def test_the_file_tools_work_in_the_workspace_and_nowhere_else(
    models_on: Models, start: Callable[[], Chat]
) -> None:
    chat = start()
    models_on.model.begin(
        use(
            ("write_file", {"path": "src/primes.py", "content": "print(2)\n"}),
            ("read_file", {"path": "/work/src/primes.py"}),
            ("list_files", {}),
            ("write_file", {"path": "../../escape.txt", "content": "out"}),
            ("read_file", {"path": "/home"}),
            ("draw", {}),
        ),
        say("Done."),
    )
    await chat.ask("Write a program")
    wrote, read, listed, escaped, home, unknown = models_on.model.sent(1, "tool")
    assert wrote == "wrote 9 bytes to src/primes.py\n"
    assert read == "print(2)\n"
    assert listed.split() == ["9", "src/primes.py"]
    assert "Read-only file system" in escaped
    assert not list(agent_shared.STATE_DIR.parent.rglob("escape.txt"))
    assert "Is a directory" in home or "No such file" in home
    assert unknown.startswith("No tool named draw.")
    assert (agent_shared.workspace(chat.id) / "src" / "primes.py").read_text() == "print(2)\n"


@needs_sandbox
async def test_each_conversation_has_a_workspace_of_its_own(models_on: Models, start: Callable[[], Chat]) -> None:
    first, second = start(), start()
    models_on.model.begin(shell("echo mine > mine.txt; echo scratch > /tmp/scratch.txt"), say("Written."))
    await first.ask("Write two files")
    workspace = agent_shared.workspace(first.id)
    assert {path.name: path.read_text() for path in workspace.iterdir()} == {
        "mine.txt": "mine\n",
        "scratch.txt": "scratch\n",
    }
    models_on.model.begin(shell("pwd; ls /work", f"cat {workspace}/mine.txt 2>&1"), say("Looked."))
    await second.ask("Look at the other conversation's files")
    listing, refused = models_on.model.sent(1, "tool")
    assert listing.split() == ["/work"]
    assert "No such file" in refused


# ------------------------------------------------------------------------------------------------ code changes


async def test_record_the_agent_histories(models_on: Models, start: Callable[[], Chat]) -> None:
    """Answer a post that a person declines, replay both workflows, and keep them when histories are recorded."""
    chat = start()
    models_on.model.begin(shop_call("order dock 10"), say("Done."))
    await chat.post("Order a dock")
    await chat.decide("decline")
    await chat.answered()
    replayer = Replayer(workflows=[PostWorkflow, ConversationWorkflow])
    post, conversation = await chat.post_workflow.fetch_history(), await chat.workflow.fetch_history()
    await replayer.replay_workflow(post)
    await replayer.replay_workflow(conversation)
    if histories.recording():
        histories.save("agent-post", post)
        histories.save("agent-conversation", conversation)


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


async def test_the_shop_refuses_a_command_its_caller_may_not_run(env: WorkflowEnvironment) -> None:
    with pytest.raises(shop.ShopError, match="usage"):
        await shop.Shop(env.client).run(["order", "laptop", "2400"], ["stock", "recent", "status"])
