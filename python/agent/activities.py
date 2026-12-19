"""The agent's activities: one call of the model, one ordinary tool, and the two tools that change something.

All of them are stateless. What they need comes in their input or from ``blobs.py``, and what they did goes back in
their result, so a worker that dies in the middle loses nothing: the next attempt, on any worker, does the same again.

``call_model`` and ``run_tool`` run on the agent's task queue. ``shop_order`` and ``shop_decide`` run only on
``agent-privileged``, whose worker registers nothing else, and ``run_tool`` refuses them.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import time
from collections.abc import Callable
from datetime import timedelta
from typing import Any

import httpx
from temporalio import activity
from temporalio.exceptions import ApplicationError

from blocks.work import heartbeats

from . import blobs, models, sandbox, shared, toolbox
from .actions import plain
from .shared import PREVIEW, ModelCall, ModelReply, ModelRequest, ToolCall, ToolRequest, ToolUse
from .shop import Shop, ShopError

REFUSED = (400, 401, 402, 403, 404, 413, 422)
"""Answers of a model's server that say it cannot take this request at all, now or later."""

SHELL_SECONDS = 120
"""How long one shell command may run."""

FILE_SECONDS = 20
"""How long reading, writing or listing files may take."""

FILES = ["/usr/bin/python3", "-I", "/opt/files.py"]
"""The program in the sandbox that reads, writes and lists files: ``box/files.py``."""


@activity.defn
async def call_model(request: ModelRequest) -> ModelReply:
    """Send the conversation to the model once, with the tools it may ask for, and read its answer.

    The request and the context after the answer are kept in ``blobs.py``; the result holds references to them.

    Args:
        request: Where the conversation is, and what is new since the model's last answer.

    Returns:
        What the model answered, the tools it asks for, and how long it took.

    Raises:
        ApplicationError: The model is down or busy, and Temporal tries again; or it refused the request, or it is not
            switched on, and trying again would not help.
    """
    _say(f"post-{request.chat}-{request.number}, model call {request.turn}")
    try:
        model = models.find(request.model)
    except LookupError as error:
        raise ApplicationError(str(error), type="NoSuchModel", non_retryable=True) from None
    messages: list[dict[str, Any]] = blobs.get_json(request.context) if request.context else []
    if request.asked:
        messages.append({"role": "user", "content": request.asked})
    for result in request.results:
        messages.append({"role": "tool", "tool_call_id": result.id, "content": blobs.whole(result.output, result.full)})
    body: dict[str, Any] = {
        "model": model.id,
        "messages": [{"role": "system", "content": rules()}, *messages],
        "tools": toolbox.TOOLS,
        "stream": True,
        "stream_options": {"include_usage": True},
    }
    sent = blobs.put_json(body, request.chat)
    if shared.MODEL_DOWN.exists():
        raise ApplicationError(
            "the model answered 503 Service Unavailable: it is switched off", type="ModelUnavailable"
        )
    began, clock = time.time(), time.monotonic()
    async with heartbeats():
        try:
            answer, first = await models.stream(model, model.prepared(body), clock)
        except httpx.HTTPStatusError as error:
            raise _refusal(error.response) from None
        except httpx.TransportError as error:
            raise ApplicationError(f"the model does not answer: {error!r}", type="ModelUnavailable") from None
    if answer.error or not answer.finished:
        reason = answer.error or "its answer was cut off"
        raise ApplicationError(f"the model did not finish: {reason}", type="ModelUnavailable")
    calls = [
        _called(tool.name, tool.arguments, tool.id or f"call_{request.turn}_{place}", request.chat)
        for place, tool in enumerate(answer.tools)
    ]
    said: dict[str, Any] = {"role": "assistant", "content": answer.text}
    if calls:
        said["tool_calls"] = [
            {"id": call.id, "type": "function", "function": {"name": tool.name, "arguments": tool.arguments}}
            for call, tool in zip(calls, answer.tools, strict=True)
        ]
    seconds = time.monotonic() - clock
    _say(f"post-{request.chat}-{request.number}, model call {request.turn}: {len(calls)} tool calls, {seconds:.1f} s")
    return ModelReply(
        text=answer.text.strip(),
        tools=calls,
        thinking=answer.thinking[:PREVIEW],
        sent=sent,
        context=blobs.put_json([*messages, said], request.chat),
        call=ModelCall(model.id, began, first or seconds, seconds, answer.tokens_in, answer.tokens_out),
    )


@activity.defn
async def run_tool(request: ToolRequest) -> ToolUse:
    """Run one ordinary tool: a shell command, a file of the workspace, or a look into the order system.

    Args:
        request: The conversation and the call.

    Returns:
        What came back. A tool that failed is a result too: the model reads why.

    Raises:
        ApplicationError: The call changes something in the order system. Those run on the privileged task queue
            only, after a person agreed.
    """
    call = _whole(request.call)
    if toolbox.privileged(call):
        raise ApplicationError(
            f"shop {' '.join(toolbox.shop_words(call))} changes something: it runs only on the task queue "
            f"{shared.PRIVILEGED_QUEUE}, after a person agreed",
            type="PrivilegedTool",
            non_retryable=True,
        )
    began = time.time()
    _say(f"{request.chat}: {' '.join(plain(call.name, call.arguments))[:100]}")
    async with heartbeats():
        ok, output = await _ordinary(request.chat, call)
    return _used(request, call, ok, output, began)


@activity.defn
async def shop_order(request: ToolRequest) -> ToolUse:
    """Place an order: ``shop order <item> <total>``. Only the privileged worker has this activity.

    Args:
        request: The conversation and the call, which a person allowed.

    Returns:
        The order, or why it was not placed.
    """
    return await _privileged(request, "order")


@activity.defn
async def shop_decide(request: ToolRequest) -> ToolUse:
    """Answer another process's open decision: ``shop decide <id> approve|reject``. Only the privileged worker has it.

    Args:
        request: The conversation and the call, which a person allowed.

    Returns:
        The process's confirmation, or why it refused.
    """
    return await _privileged(request, "decide")


ALL: list[Callable[..., Any]] = [call_model, run_tool]
"""Every activity a worker on the agent's task queue registers. The privileged ones are not among them."""

PRIVILEGED: list[Callable[..., Any]] = [shop_order, shop_decide]
"""The activities of the privileged task queue, and nothing else runs there."""

BY_COMMAND = {"order": shop_order, "decide": shop_decide}
"""The privileged activity of each command that changes something."""


def rules() -> str:
    """Read what the model is told about its work. It is read for each call, so a change counts at once."""
    return sandbox.RULES.read_text(encoding="utf-8")


async def _ordinary(chat: str, call: ToolCall) -> tuple[bool, str]:
    """Carry out a call that changes nothing outside the workspace.

    Args:
        chat: The conversation, whose workspace it works in.
        call: The call, with all of its arguments.

    Returns:
        Whether it worked, and what it printed.
    """
    given = toolbox.arguments(call)
    workspace = shared.workspace(chat)
    if call.name == toolbox.SHOP:
        try:
            return True, await Shop(activity.client()).run(toolbox.shop_words(call), toolbox.READ_ONLY)
        except ShopError as error:
            return False, str(error)
    if call.name == toolbox.SHELL:
        if not (command := str(given.get("command") or "")):
            return False, "The shell needs a command."
        code, printed = await sandbox.run(workspace, ["/bin/bash", "-c", command], SHELL_SECONDS)
        return code == 0, printed if code == 0 else f"{printed}\n(exit code {code})".lstrip()
    path = str(given.get("path") or "").removeprefix(sandbox.WORK).lstrip("/")
    if call.name == toolbox.READ and path:
        code, printed = await sandbox.run(workspace, [*FILES, "read", path], FILE_SECONDS)
    elif call.name == toolbox.WRITE and path:
        content = str(given.get("content") or "").encode()
        code, printed = await sandbox.run(workspace, [*FILES, "write", path], FILE_SECONDS, content)
    elif call.name == toolbox.LIST:
        code, printed = await sandbox.run(workspace, [*FILES, "list", path or "."], FILE_SECONDS)
    elif call.name in (toolbox.READ, toolbox.WRITE):
        return False, f"{call.name} needs a path."
    else:
        offered = ", ".join(tool["function"]["name"] for tool in toolbox.TOOLS)
        return False, f"No tool named {call.name}. The tools are {offered}."
    return code == 0, printed


async def _privileged(request: ToolRequest, command: str) -> ToolUse:
    """Run one of the order system's commands that change something.

    Args:
        request: The conversation and the call.
        command: The command this activity is for.

    Returns:
        What came back.

    Raises:
        ApplicationError: The call is for another command than this activity's.
    """
    call = _whole(request.call)
    words = toolbox.shop_words(call) if call.name == toolbox.SHOP else []
    if words[:1] != [command]:
        raise ApplicationError(f"shop_{command} runs only shop {command}", type="WrongTool", non_retryable=True)
    began = time.time()
    _say(f"{request.chat}: shop {' '.join(words)}")
    try:
        ok, output = True, await Shop(activity.client()).run(words, toolbox.PRIVILEGED)
    except ShopError as error:
        ok, output = False, str(error)
    return _used(request, call, ok, output, began)


def _used(request: ToolRequest, call: ToolCall, ok: bool, output: str, began: float) -> ToolUse:
    """Write down what a tool did, with long output kept beside the history."""
    name, shown = plain(call.name, call.arguments)
    preview, full = blobs.keep(output, request.chat)
    seconds = time.time() - began
    return ToolUse(name, shown[:PREVIEW], preview, ok, began=began, seconds=seconds, id=call.id, full=full)


def _called(name: str, arguments: str, call_id: str, scope: str) -> ToolCall:
    """Write down a tool the model asks for. Long arguments, such as a whole file, are kept beside the history."""
    preview, full = blobs.keep(arguments, scope)
    return ToolCall(name, preview, call_id, full)


def _whole(call: ToolCall) -> ToolCall:
    """Get a call with all of its arguments back."""
    return ToolCall(call.name, blobs.whole(call.arguments, call.full), call.id) if call.full else call


def _refusal(response: httpx.Response) -> ApplicationError:
    """Turn a model server's error into a failure: one that Temporal retries, or one that it does not."""
    text = response.text.strip()[:300]
    code = response.status_code
    if code in REFUSED:
        return ApplicationError(
            f"the model refused the request: HTTP {code} {text}", type="ModelRefused", non_retryable=True
        )
    wait = response.headers.get("retry-after", "")
    delay = timedelta(seconds=float(wait)) if wait.replace(".", "", 1).isdigit() else None
    return ApplicationError(f"the model is busy: HTTP {code} {text}", type="ModelUnavailable", next_retry_delay=delay)


def _say(text: str) -> None:
    """Print one line on the worker's console.

    Args:
        text: What to print.
    """
    print(text, flush=True)
