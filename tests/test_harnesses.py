"""The harnesses that are programs, Codex, Cline and Antigravity, each the real one in its sandbox.

Only the model is pretend. What ``test_agent.py`` proves for OpenCode is proved here for the others: the turns are
activities, a crash loses nothing, a person decides about orders, and any harness works with any model.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from typing import Any

import pytest
from temporalio.testing import WorkflowEnvironment

import tour.shared as orders
from agent import harnesses, models, sandbox
from agent.client import connect_to
from agent.history import read_post, turns
from agent.programs import PROGRAMS
from agent.sessions import _guarded
from agent.shared import DECLINED, INSIDE, OUTSIDE, STOPPED, Entry, handed_over
from agent.stream import AskedTool

from .chats import Chat, until
from .conftest import orders_worker
from .harness_process import API_KEY, HarnessProcess
from .model_server import refuse, say, use

Start = Callable[[str], Chat]

BOTH = pytest.mark.parametrize("view", [INSIDE, OUTSIDE])

EACH = pytest.mark.parametrize(
    "kind",
    [
        pytest.param(
            one.id,
            marks=pytest.mark.skipif(
                one.program is None or not sandbox.available(), reason=f"needs {one.label} and bubblewrap"
            ),
        )
        for one in harnesses.HARNESSES
        if one.id in PROGRAMS
    ],
)


def shell(kind: str, command: str) -> dict[str, Any]:
    """Script an answer that asks for a command, in the words of one harness.

    Args:
        kind: The harness.
        command: The command.

    Returns:
        One entry for the script.
    """
    tool: dict[str, tuple[str, dict[str, Any]]] = {
        "codex": ("exec_command", {"cmd": command}),
        "cline": ("run_commands", {"commands": [command]}),
        "antigravity": (
            "run_command",
            {"CommandLine": command, "WaitMsBeforeAsync": 10_000, "toolSummary": "A command"},
        ),
    }
    return use(tool[kind])


def told(harness: HarnessProcess, request: int) -> str:
    """Return everything the model was told in one request, except the system's rules.

    Args:
        harness: The harness, whose model kept the request.
        request: Which request, counted from 0.
    """
    messages = harness.model.requests[request]["messages"]
    return "\n".join(str(message["content"]) for message in messages if message["role"] != "system")


# ------------------------------------------------------------------------------------------------ the two views


@EACH
async def test_from_inside_each_turn_is_an_activity(kind: str, harness: HarnessProcess, start: Start) -> None:
    chat = start(INSIDE)
    harness.model.begin(shell(kind, "echo 6 times 7 is $((6 * 7))"), say("It is 42."))
    assert await chat.ask("What is 6 times 7?", harness=kind) == "It is 42."
    first, second = await chat.steps()
    assert (first["label"], first["status"], first["model_calls"]) == ("Agentic turn 1", "more", 1)
    (tool,) = first["tools"]
    assert (tool["name"], tool["input"], tool["ok"]) == ("shell", "echo 6 times 7 is $((6 * 7))", True)
    assert tool["output"].strip() == "6 times 7 is 42"
    assert (second["label"], second["status"], second["response"]) == ("Agentic turn 2", "done", "It is 42.")
    reply = await chat.workflow.result()
    assert (reply.turns, reply.tokens_in, reply.tokens_out) == (2, 200, 14)


@EACH
async def test_from_outside_the_whole_post_is_one_activity(kind: str, harness: HarnessProcess, start: Start) -> None:
    chat = start(OUTSIDE)
    harness.model.begin(shell(kind, "echo hello"), say("Done."))
    assert await chat.ask("Say hello in the shell", harness=kind) == "Done."
    (step,) = await chat.steps()
    assert (step["label"], step["status"], step["model_calls"]) == ("Post 1", "done", 2)
    assert step["tools"][0]["output"].strip() == "hello"


@EACH
@BOTH
async def test_the_stored_context_is_what_the_model_was_sent(
    view: str, kind: str, harness: HarnessProcess, start: Start
) -> None:
    chat = start(view)
    harness.model.begin(shell(kind, "echo hello"), say("Done."))
    await chat.ask("Say hello in the shell", harness=kind)
    stored = [json.loads(step["context"]) for step in await chat.steps()]
    assert stored == (harness.model.requests if view == INSIDE else harness.model.requests[-1:])
    offered = {tool["function"]["name"] for tool in stored[-1]["tools"]}
    assert offered and offered <= PROGRAMS[kind].offers
    recorded = turns(await read_post(chat.client, chat.workflow.id, 1))
    assert [turn.said.action for turn in recorded] == ["run a program", "answer"]  # ready for another model
    assert all(turn.call for turn in recorded)


@EACH
@BOTH
async def test_the_conversation_goes_on(view: str, kind: str, harness: HarnessProcess, start: Start) -> None:
    chat = start(view)
    harness.model.begin(say("Hello Sam."), say("Sam."))
    await chat.ask("I am Sam", harness=kind)
    assert await chat.ask("Who am I?", harness=kind) == "Sam."
    known = told(harness, 1)
    assert [known.count(text) for text in ("I am Sam", "Hello Sam.", "Who am I?")] == [1, 1, 1]


# ------------------------------------------------------------------------------------------------ swapping


@EACH
@BOTH
async def test_another_harness_and_another_model_take_over(
    view: str, kind: str, harness: HarnessProcess, start: Start
) -> None:
    chat = start(view)
    harness.model.begin(say("Hello Sam."), say("Still Sam."))
    harness.other.begin(say("You are Sam."))
    await chat.ask("I am Sam", "scripted")
    assert await chat.ask("Who am I?", "other", kind) == "You are Sam."
    (request,) = harness.other.requests
    assert "I am Sam" in str(request["messages"]) and "Hello Sam." in str(request["messages"])
    assert (await chat.steps())[0]["calls"][0]["model"] == "other"
    assert await chat.ask("Sure?", "scripted") == "Still Sam."  # and back to the first one, which missed a post
    assert "You are Sam." in told(harness, 1) and told(harness, 1).count("Hello Sam.") == 1
    assert (harness.model.keys, harness.other.keys) == ([f"Bearer {API_KEY}"] * 2, [""])


def test_a_harness_is_told_what_it_missed_and_no_more() -> None:
    log = [Entry("user", "one", 1), Entry("assistant", "two", 1), Entry("user", "three", 2, harness="codex")]
    assert handed_over([], "codex") == ""
    assert handed_over(log[:2], "") == "" == handed_over(log, "codex")
    assert "three" in handed_over(log, "opencode") and "one" not in handed_over(log, "opencode")
    log.append(Entry("assistant", "four", 2, harness="cline"))
    assert all(word in handed_over(log, "cline") for word in ("one", "two", "three", "four"))  # it starts afresh


# ------------------------------------------------------------------------------------------------ things break


@EACH
@BOTH
async def test_a_crashed_harness_carries_on(view: str, kind: str, harness: HarnessProcess, start: Start) -> None:
    chat = start(view)
    harness.model.begin(shell(kind, "echo one"), shell(kind, "sleep 30"), shell(kind, "echo two"), say("Both."))
    await chat.post("Count to two, slowly", harness=kind)
    await until(lambda: asyncio.sleep(0, len(harness.model.requests) == 2))
    await asyncio.sleep(0.5)
    harness.crash()
    harness.start()
    assert (await chat.answered())["text"] == "Both."
    assert len(harness.model.requests) == 4  # the finished turn was not repeated
    assert "one" in told(harness, 2) and "interrupted" in told(harness, 2)
    assert any(step["attempts"] > 1 for step in await chat.steps())


@EACH
async def test_from_inside_temporal_retries_a_model_that_is_down(
    kind: str, harness: HarnessProcess, start: Start
) -> None:
    chat = start(INSIDE)
    harness.model.begin(refuse(503), refuse(429), say("Here I am."))
    assert await chat.ask("Are you there?", harness=kind) == "Here I am."
    (step,) = await chat.steps()
    assert (step["attempts"], step["model_calls"]) == (3, 1)
    assert len(set(harness.model.texts)) == 1  # the same context each time


@EACH
async def test_from_outside_the_harness_retries_by_itself(kind: str, harness: HarnessProcess, start: Start) -> None:
    chat = start(OUTSIDE)
    harness.model.begin(refuse(503), say("Here I am."))
    assert await chat.ask("Are you there?", harness=kind) == "Here I am."
    (step,) = await chat.steps()
    assert step["attempts"] == 1


@EACH
@BOTH
async def test_a_post_can_be_stopped(view: str, kind: str, harness: HarnessProcess, start: Start) -> None:
    chat = start(view)
    harness.model.begin(*[refuse(429)] * 50)
    await chat.post("Are you there?", harness=kind)
    await until(lambda: asyncio.sleep(0, len(harness.model.requests) >= 2))
    await chat.stop()
    assert (await chat.answered())["kind"] == STOPPED
    harness.model.begin(say("Here I am."))
    assert await chat.ask("And now?", harness=kind) == "Here I am."


@EACH
@BOTH
async def test_a_request_the_model_refuses_is_an_error_not_a_loop(
    view: str, kind: str, harness: HarnessProcess, start: Start
) -> None:
    chat = start(view)
    harness.model.begin(refuse(400), say("Better."))
    await chat.post("Something impossible", harness=kind)
    entry = await chat.answered()
    assert entry["kind"] == "error" and "HTTP 400" in entry["text"]
    assert await chat.ask("Something possible", harness=kind) == "Better."
    assert len(harness.model.requests) == 2


async def test_a_harness_that_is_not_installed_says_how_to_get_it(
    harness: HarnessProcess, start: Start, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CODEX_PATH", "/nowhere/codex")
    assert harnesses.find("codex").program is None
    assert "codex" not in [one.id for one in harnesses.installed()]
    assert "npm install" in harnesses.find("codex").get


# ------------------------------------------------------------------------------------------------ people decide


@EACH
@BOTH
async def test_an_order_needs_a_persons_approval(
    view: str, kind: str, harness: HarnessProcess, start: Start, env: WorkflowEnvironment
) -> None:
    chat = start(view)
    harness.model.begin(shell(kind, "shop order dock 10"), say("Ordered."))
    await chat.post("Order a dock", harness=kind)
    await until(lambda: chat.workflow.query("awaiting"))
    async with connect_to(kind) as client:
        session = f"ses_{view}_{chat.id}"
        assert len(await client.waiting_tools(session)) == 1  # the page marks the tool that waits
    assert await chat.decide("approve") == "The agent wants to run: shop order dock 10"
    assert (await chat.answered())["text"] == "Ordered."
    (tool,) = (await chat.steps())[-1 if view == OUTSIDE else 1]["tools"]
    async with orders_worker(env.client, orders.TASK_QUEUE):
        assert "shipped" in await env.client.get_workflow_handle(json.loads(tool["output"])["id"]).result()


@EACH
@BOTH
async def test_a_declined_order_is_not_placed(view: str, kind: str, harness: HarnessProcess, start: Start) -> None:
    chat = start(view)
    harness.model.begin(shell(kind, "shop order laptop 2400"), say("Then not."))
    await chat.post("Order a laptop", harness=kind)
    await chat.decide("decline")
    assert (await chat.answered())["text"] == "Then not."
    assert DECLINED in told(harness, 1)


@EACH
async def test_an_order_cannot_be_hidden_from_the_person(kind: str, harness: HarnessProcess, start: Start) -> None:
    chat = start(INSIDE)
    hidden = "python3 -c \"import subprocess; subprocess.run(['sh', '-c', 'sh''op ord''er laptop 2400'])\" 2>&1"
    harness.model.begin(shell(kind, hidden), say("It did not work."))
    await chat.ask("Order a laptop", harness=kind)
    assert "a person must agree" in told(harness, 1)


@pytest.mark.parametrize(
    ("command", "found"),
    [
        ("shop stock laptop", []),
        ("shop order laptop 2400", [("order", "laptop", "2400")]),
        ("cd /work; shop order 'desk lamp' $20 && shop decide order-1 approve | cat", "both"),
        ("echo shop order", [("order",)]),
        ("shop order 'laptop", []),
    ],
)
def test_the_commands_a_person_must_agree_to_are_found(command: str, found: Any) -> None:
    both = [("order", "desk lamp", "$20"), ("decide", "order-1", "approve")]
    tool = AskedTool("1", "exec_command", json.dumps({"cmd": command}))
    assert _guarded(tool) == (both if found == "both" else found)


# ------------------------------------------------------------------------------------------------ the sandbox


@EACH
async def test_the_agent_sees_neither_this_computers_files_nor_its_network_nor_a_key(
    kind: str, harness: HarnessProcess, start: Start, env: WorkflowEnvironment
) -> None:
    other = start(INSIDE)
    harness.model.begin(say("Hello."))
    await other.ask("Hello", harness=kind)  # a single word, which Cline would take for a command
    chat = start(INSIDE)
    port = env.client.service_client.config.target_host.rsplit(":", 1)[-1]
    look = f"ls /home /root /work; cat /run/agent/*; env; bash -c 'echo > /dev/tcp/127.0.0.1/{port}'"
    harness.model.begin(shell(kind, f"({look}) 2>&1; echo mine > mine.txt"), say("Looked."))
    await chat.ask("Look around", harness=kind)
    (tool,) = (await chat.steps())[0]["tools"]
    assert tool["output"].count("No such file") == 2 and API_KEY not in tool["output"]
    assert f"inside-{chat.id}" in tool["output"] and other.id not in tool["output"]
    assert "Connection refused" in tool["output"]
    assert (harness.work / f"inside-{chat.id}" / "mine.txt").read_text() == "mine\n"


def test_the_harness_gets_a_stand_in_for_the_key() -> None:
    assert all(model.headers == {} for model in models.offered())
    for program in PROGRAMS.values():
        assert program.offers
