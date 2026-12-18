"""The three ways harnesses talk to a model, each translated to the one that every model's server understands.

=============  ==============================  =======================================
dialect        who speaks it                   what the request is
=============  ==============================  =======================================
``Chat``       OpenCode, Cline                 chat completions: passed on as it is
``Responses``  Codex                           OpenAI's Responses API
``Gemini``     Antigravity                     Google's Gemini API
=============  ==============================  =======================================

That is what lets any harness use any model. It also means that Temporal stores every context in the same form, so a
turn of one harness can be compared, counted and sent to another model like a turn of any other.

A dialect object belongs to one call: it reads the request, and writes the answer once the model has finished it.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import json
import uuid
from typing import Any, override

from .stream import PREFIX, Answer, AskedTool

STREAMED = {"stream": True, "stream_options": {"include_usage": True}}
"""What a translated request asks for: the answer in pieces, and how many tokens it took."""

SCHEMA_WORDS = {"$schema", "strict"}
"""Entries of a tool's schema that not every server knows, and no model needs."""


class Chat:
    """Chat completions, which every model server here speaks: only the model's name and the tools on offer change."""

    waiting = b": waiting\n\n"
    """Sent now and then while nothing happens, so that nobody takes the connection for dead."""

    def __init__(self, text: str, model: str = "", offers: frozenset[str] = frozenset()) -> None:
        """Read a request.

        Args:
            text: Its body.
            model: The model that gets it. Empty for the one it names.
            offers: The tools the model may use. Empty for all that the harness has.
        """
        request = self._translate(json.loads(text))
        if model:
            request["model"] = model
        if offers and "tools" in request:
            request["tools"] = [tool for tool in request["tools"] if tool["function"]["name"] in offers]
        self.request = request
        self.context = json.dumps(request, ensure_ascii=False)

    def _translate(self, body: dict[str, Any]) -> dict[str, Any]:
        """Turn the request into a chat-completions request."""
        return {**body, **STREAMED}

    def begin(self) -> bytes:
        """Write what comes before the answer."""
        return b""

    def write(self, answer: Answer) -> bytes:
        """Write the answer.

        Args:
            answer: The model's whole answer.

        Returns:
            The rest of the response.
        """
        calls = [
            {
                "index": place,
                "id": tool.id,
                "type": "function",
                "function": {"name": tool.name, "arguments": tool.arguments},
            }
            for place, tool in enumerate(answer.tools)
        ]
        delta: dict[str, Any] = {"role": "assistant", "content": answer.text or None}
        if calls:
            delta["tool_calls"] = calls
        usage = {
            "prompt_tokens": answer.tokens_in,
            "completion_tokens": answer.tokens_out,
            "total_tokens": answer.tokens_in + answer.tokens_out,
            "prompt_tokens_details": {"cached_tokens": answer.cached},
        }
        reason = "tool_calls" if calls else "stop"
        pieces: list[dict[str, Any]] = [
            {"choices": [{"index": 0, "delta": delta, "finish_reason": None}]},
            {"choices": [{"index": 0, "delta": {}, "finish_reason": reason}]},
            {"choices": [], "usage": usage},
        ]
        head = {"id": f"chatcmpl-{uuid.uuid4().hex}", "object": "chat.completion.chunk", "model": self.request["model"]}
        lines = [f"{PREFIX}{json.dumps({**head, **piece}, ensure_ascii=False)}\n\n" for piece in pieces]
        return "".join([*lines, f"{PREFIX}[DONE]\n\n"]).encode()

    @staticmethod
    def error(message: str) -> bytes:
        """Write an error the way the harness expects one.

        Args:
            message: What went wrong.

        Returns:
            The body of the response.
        """
        return json.dumps({"error": {"message": message, "type": "server_error", "code": None}}).encode()


class Responses(Chat):
    """OpenAI's Responses API: a list of items instead of messages, and named events instead of pieces."""

    def _translate(self, body: dict[str, Any]) -> dict[str, Any]:
        """Turn the items into messages. What the harness itself says comes first, as one system message."""
        rules = [body["instructions"]] if body.get("instructions") else []
        messages: list[dict[str, Any]] = []
        items = [{"type": "message", "role": "user", "content": body["input"]}]
        for item in body["input"] if isinstance(body["input"], list) else items:
            kind = item.get("type", "message")
            if kind == "message":
                text = _text_of(item.get("content"))
                if item["role"] in ("developer", "system") and not messages:
                    rules.append(text)
                elif item["role"] == "assistant":
                    _say(messages, text)
                else:
                    messages.append({"role": "user", "content": text})
            elif kind == "function_call":
                _ask_for(messages, item["call_id"], item["name"], item["arguments"])
            elif kind == "function_call_output":
                messages.append(
                    {"role": "tool", "tool_call_id": item["call_id"], "content": _text_of(item.get("output"))}
                )
        tools = [
            _tool(tool["name"], tool.get("description", ""), tool.get("parameters") or {})
            for tool in body.get("tools") or []
            if tool.get("type") == "function"  # the others run at OpenAI, or need a grammar
        ]
        system = [{"role": "system", "content": "\n\n".join(rules)}] if rules else []
        return _request(body.get("model", ""), system + messages, tools)

    @override
    def begin(self) -> bytes:
        """Open the response."""
        self._id = f"resp_{uuid.uuid4().hex}"
        return self._event("response.created", response={"id": self._id})

    @override
    def write(self, answer: Answer) -> bytes:
        """Write the message, every tool, and the tokens used."""
        items: list[dict[str, Any]] = []
        if answer.text:
            content = [{"type": "output_text", "text": answer.text, "annotations": []}]
            message = {"type": "message", "id": f"msg_{uuid.uuid4().hex}", "role": "assistant", "content": content}
            items.append(message)
        for tool in answer.tools:
            items.append(
                {
                    "type": "function_call",
                    "id": f"fc_{uuid.uuid4().hex}",
                    "call_id": tool.id,
                    "name": tool.name,
                    "arguments": tool.arguments,
                }
            )
        usage = {
            "input_tokens": answer.tokens_in,
            "input_tokens_details": {"cached_tokens": answer.cached},
            "output_tokens": answer.tokens_out,
            "output_tokens_details": {"reasoning_tokens": 0},
            "total_tokens": answer.tokens_in + answer.tokens_out,
        }
        done = [
            self._event("response.output_item.done", output_index=place, item=item) for place, item in enumerate(items)
        ]
        return b"".join(done) + self._event("response.completed", response={"id": self._id, "usage": usage})

    @staticmethod
    def _event(kind: str, **data: Any) -> bytes:
        """Write one named event."""
        return f"event: {kind}\ndata: {json.dumps({'type': kind, **data}, ensure_ascii=False)}\n\n".encode()


class Gemini(Chat):
    """Google's Gemini API: contents made of parts, and tools with declarations."""

    waiting = b""  # its client takes every line for data

    def _translate(self, body: dict[str, Any]) -> dict[str, Any]:
        """Turn the contents into messages. A tool's answer finds its call by its id or, without one, by its name."""
        messages: list[dict[str, Any]] = []
        if rules := _parts_text((body.get("systemInstruction") or {}).get("parts")):
            messages.append({"role": "system", "content": rules})
        open_calls: list[tuple[str, str]] = []  # the name and the id of each call that has no answer yet
        for number, content in enumerate(body.get("contents") or []):
            parts = content.get("parts") or []
            for place, part in enumerate(parts):
                if call := part.get("functionCall"):
                    call_id = call.get("id") or f"call_{number}_{place}"
                    open_calls.append((call["name"], call_id))
                    if place == 0 or not messages or messages[-1]["role"] != "assistant":
                        _say(messages, _parts_text(parts))
                    _ask_for(messages, call_id, call["name"], json.dumps(call.get("args") or {}))
                elif response := part.get("functionResponse"):
                    call_id = response.get("id") or next(
                        (known for name, known in open_calls if name == response["name"]), ""
                    )
                    open_calls = [entry for entry in open_calls if entry[1] != call_id]
                    given = response.get("response") or {}
                    text = given.get("output") or given.get("result") or given.get("error") or json.dumps(given)
                    messages.append({"role": "tool", "tool_call_id": call_id, "content": str(text)})
            text = _parts_text(parts)
            if text and not any(part.get("functionCall") for part in parts):
                if content.get("role") == "model":
                    _say(messages, text)
                else:
                    messages.append({"role": "user", "content": text})
        declared = [tool for group in body.get("tools") or [] for tool in group.get("functionDeclarations") or []]
        tools = [
            _tool(
                tool["name"],
                tool.get("description", ""),
                tool.get("parametersJsonSchema") or tool.get("parameters") or {},
            )
            for tool in declared
        ]
        return _request("", messages, tools)

    @override
    def write(self, answer: Answer) -> bytes:
        """Write the text and the tools, why the answer ended, and the tokens used."""
        parts: list[dict[str, Any]] = [{"text": answer.text}] if answer.text or not answer.tools else []
        parts += [{"functionCall": {"id": tool.id, "name": tool.name, "args": _object(tool)}} for tool in answer.tools]
        data = {
            "candidates": [{"index": 0, "content": {"role": "model", "parts": parts}, "finishReason": "STOP"}],
            "usageMetadata": {
                "promptTokenCount": answer.tokens_in,
                "candidatesTokenCount": answer.tokens_out,
                "totalTokenCount": answer.tokens_in + answer.tokens_out,
                "cachedContentTokenCount": answer.cached,
            },
        }
        return f"{PREFIX}{json.dumps(data, ensure_ascii=False)}\r\n\r\n".encode()

    @staticmethod
    def error(message: str) -> bytes:
        """Write an error the way Google's API does.

        Args:
            message: What went wrong.
        """
        return json.dumps({"error": {"code": 503, "message": message, "status": "UNAVAILABLE"}}).encode()


BY_ENDING: dict[str, type[Chat]] = {
    "/chat/completions": Chat,
    "/responses": Responses,
    ":streamGenerateContent": Gemini,
}
"""Which dialect a request is in, by the end of its address."""


def dialect_of(path: str) -> type[Chat] | None:
    """Find out which dialect a request is in.

    Args:
        path: The request's path.

    Returns:
        The dialect, or None when it is not a request for an answer.
    """
    return next((dialect for ending, dialect in BY_ENDING.items() if path.endswith(ending)), None)


def _request(model: str, messages: list[dict[str, Any]], tools: list[dict[str, Any]]) -> dict[str, Any]:
    """Put a translated request together."""
    return {"model": model, "messages": messages, **({"tools": tools} if tools else {}), **STREAMED}


def _tool(name: str, description: str, schema: dict[str, Any]) -> dict[str, Any]:
    """Describe a tool to the model."""
    plain = {word: value for word, value in schema.items() if word not in SCHEMA_WORDS}
    return {"type": "function", "function": {"name": name, "description": description, "parameters": plain}}


def _say(messages: list[dict[str, Any]], text: str) -> None:
    """Add something the model said."""
    messages.append({"role": "assistant", "content": text or None})


def _ask_for(messages: list[dict[str, Any]], call_id: str, name: str, arguments: str) -> None:
    """Add a tool call to what the model said. Calls of one turn belong to one message."""
    if not messages or messages[-1]["role"] != "assistant":
        _say(messages, "")
    call = {"id": call_id, "type": "function", "function": {"name": name, "arguments": arguments}}
    messages[-1].setdefault("tool_calls", []).append(call)


def _text_of(content: Any) -> str:
    """Read the text of an item's content, which is text or a list of parts."""
    if isinstance(content, list):
        return "\n".join(str(part.get("text", "")) for part in content if isinstance(part, dict))
    return str(content or "")


def _parts_text(parts: list[dict[str, Any]] | None) -> str:
    """Read the text of Gemini's parts, without the model's thoughts."""
    return "\n".join(part["text"] for part in parts or [] if part.get("text") and not part.get("thought"))


def _object(tool: AskedTool) -> dict[str, Any]:
    """Read a tool's arguments. A model that wrote something else than an object gets an empty one."""
    try:
        given = json.loads(tool.arguments or "{}")
    except ValueError:
        return {}
    return given if isinstance(given, dict) else {}
