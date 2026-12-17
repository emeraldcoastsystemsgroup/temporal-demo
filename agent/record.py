"""What the model said in a post, written down as it comes, for the harnesses whose records are in forms of their own.

The gateway sees every model call, so it can keep the same record for all of them. It has the form that OpenCode's own
has: one message for each call, with the times, the tokens, the text and the tools. ``activities.py`` and the chat
page read either.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import json
import time
import uuid
from collections.abc import Callable
from typing import Any

from .stream import Answer

MOST_KEPT = 20_000
"""How many characters of a tool's output are kept. The stored context has all of it."""


def now_ms() -> int:
    """Read the clock, in milliseconds since 1970."""
    return time.time_ns() // 1_000_000


class Record:
    """The model's messages of one post, oldest first."""

    def __init__(self, messages: list[dict[str, Any]] | None = None) -> None:
        """Go on with a record, or start one.

        Args:
            messages: The messages so far.
        """
        self.messages = messages or []

    def begin(self, model: str, at: int) -> dict[str, Any]:
        """Add the message that a call of the model starts.

        Args:
            model: The model's id.
            at: When the call was made.

        Returns:
            The message. It grows as the answer comes.
        """
        message = {"id": uuid.uuid4().hex, "type": "assistant", "model": {"id": model}, "time": {"created": at}}
        message["content"] = []
        self.messages.append(message)
        return message

    def drop(self, message: dict[str, Any]) -> None:
        """Take a message out again: its call failed, and will be made again.

        Args:
            message: The message.
        """
        self.messages.remove(message)

    @staticmethod
    def update(message: dict[str, Any], answer: Answer) -> None:
        """Write down how far the answer is.

        Args:
            message: The message.
            answer: The answer so far.
        """
        message["time"].setdefault("firstToken", now_ms())
        content: list[dict[str, Any]] = []
        if answer.thinking:
            content.append({"type": "reasoning", "text": answer.thinking})
        if answer.text:
            content.append({"type": "text", "text": answer.text})
        content += [
            {
                "type": "tool",
                "id": tool.id or f"{message['id']}-{place}",
                "name": tool.name,
                "state": {"status": "streaming", "input": tool.arguments},
            }
            for place, tool in enumerate(answer.tools)
        ]
        message["content"] = content

    @staticmethod
    def finish(message: dict[str, Any], answer: Answer) -> None:
        """Write down that the answer is complete. If it asks for tools, they run from now on.

        Args:
            message: The message.
            answer: The whole answer.
        """
        Record.update(message, answer)
        at = message["time"]["streamed"] = now_ms()
        tools = [part for part in message["content"] if part["type"] == "tool"]
        for part in tools:
            part["state"] = {"status": "running", "input": _given(part["state"]["input"])}
            part["time"] = {"ran": at}
        if not tools:
            message["time"]["completed"] = at
        message["tokens"] = {
            "input": answer.tokens_in - answer.cached,
            "output": answer.tokens_out,
            "cache": {"read": answer.cached},
        }

    def results(self, sent: list[dict[str, Any]], read: Callable[[str], tuple[str, bool]]) -> None:
        """Find the tools' outputs in the next request, which tells them to the model.

        Args:
            sent: The messages of the request.
            read: Takes an output out of its wrapping, and says whether the tool worked.
        """
        outputs = {message["tool_call_id"]: message["content"] for message in sent if message["role"] == "tool"}
        for message in self.messages:
            if "completed" in message["time"]:
                continue
            for part in message["content"]:
                if part["type"] == "tool" and part["id"] in outputs and "completed" not in part.get("time", {}):
                    text, worked = read(str(outputs[part["id"]]))
                    part["state"]["status"] = "completed" if worked else "error"
                    part["state"]["content"] = [{"type": "text", "text": text[:MOST_KEPT]}]
                    part["time"]["completed"] = now_ms()
            message["time"]["completed"] = now_ms()


def _given(arguments: str) -> Any:
    """Read a tool's arguments. What is not JSON stays text."""
    try:
        return json.loads(arguments)
    except ValueError:
        return arguments
