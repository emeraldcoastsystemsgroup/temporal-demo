"""A small chat-completions server the agent tests run against: real HTTP, scripted answers.

It exercises the same code as a real model server (streaming, usage, tool calls in fragments, error answers) while
the test decides what the model says.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any


def say(text: str, thinking: str = "", prompt_tokens: int = 100) -> dict[str, Any]:
    """Script an answer in words.

    Args:
        text: The answer.
        thinking: What the model thinks before it.
        prompt_tokens: How long the context was, as the model counts it.

    Returns:
        One entry for the script.
    """
    return {"text": text, "thinking": thinking, "prompt_tokens": prompt_tokens}


def use(*calls: tuple[str, Any]) -> dict[str, Any]:
    """Script an answer that asks for tools.

    Args:
        *calls: The name and the arguments of each. Arguments given as text are sent as they are.

    Returns:
        One entry for the script.
    """
    return {
        "calls": [
            (name, arguments if isinstance(arguments, str) else json.dumps(arguments)) for name, arguments in calls
        ],
        "prompt_tokens": 100,
    }


def shell(*commands: str) -> dict[str, Any]:
    """Script an answer that asks for commands to be run.

    Args:
        *commands: The commands, each as one call of the shell tool.

    Returns:
        One entry for the script.
    """
    return use(*(("shell", {"command": command}) for command in commands))


def shop_call(command: str) -> dict[str, Any]:
    """Script an answer that gives the order system one command.

    Args:
        command: The command and its arguments, such as ``stock laptop``.

    Returns:
        One entry for the script.
    """
    return use(("shop", {"command": command}))


def refuse(status: int, **headers: str) -> dict[str, Any]:
    """Script an error.

    Args:
        status: The HTTP status.
        **headers: The response's headers, with ``_`` for ``-``.

    Returns:
        One entry for the script.
    """
    return {"status": status, "headers": headers}


class ModelServer:
    """Serves the scripted answers in order and keeps every request it was sent, parsed and as text."""

    def __init__(self, name: str = "scripted") -> None:
        """Start serving on a free port.

        Args:
            name: The name of the one model it has.
        """
        self.name = name
        self.keys: list[str] = []
        self.script: list[dict[str, Any]] = []
        self.requests: list[dict[str, Any]] = []
        self.texts: list[str] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            """Answers the two requests a chat-completions client makes."""

            def log_message(self, *args: object) -> None:
                """Keep the test output quiet."""
                pass

            def do_GET(self) -> None:
                """List the one model there is."""
                body = json.dumps({"data": [{"id": outer.name, "max_model_len": 32_000}]}).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_POST(self) -> None:
                """Keep the request, and give the next scripted answer."""
                text = self.rfile.read(int(self.headers["Content-Length"])).decode()
                if json.loads(text).get("max_tokens") == 1:  # somebody only wakes the model up
                    outer._reply(self, "")
                    return
                outer.keys.append(self.headers.get("Authorization", ""))
                outer.texts.append(text)
                outer.requests.append(json.loads(text))
                outer._answer(self, outer.script.pop(0) if outer.script else say("(end of script)"))

        self._http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self._http.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self._http.server_port}/v1"

    def begin(self, *script: dict[str, Any]) -> None:
        """Forget the past and follow a new script.

        Args:
            *script: The answers, in order.
        """
        self.script, self.requests, self.texts, self.keys = list(script), [], [], []

    def close(self) -> None:
        """Stop serving."""
        self._http.shutdown()
        self._http.server_close()

    def sent(self, request: int, role: str) -> list[str]:
        """List the contents of one role's messages in a request.

        Args:
            request: Which request, counted from 0.
            role: Who wrote the messages: ``system``, ``user``, ``assistant`` or ``tool``.

        Returns:
            The contents, in order.
        """
        return [message["content"] for message in self.requests[request]["messages"] if message["role"] == role]

    def _answer(self, handler: BaseHTTPRequestHandler, answer: dict[str, Any]) -> None:
        """Stream one scripted answer, or refuse."""
        if "status" in answer:
            handler.send_response(answer["status"])
            for name, value in answer["headers"].items():
                handler.send_header(name.replace("_", "-"), value)
            handler.send_header("Content-Length", "2")
            handler.end_headers()
            handler.wfile.write(b"no")
            return
        if not self.requests[-1].get("stream"):
            self._reply(handler, answer.get("text", ""))
            return
        handler.send_response(200)
        handler.send_header("Content-Type", "text/event-stream")
        handler.send_header("Connection", "close")
        handler.end_headers()
        for delta in self._deltas(answer):
            self._event(handler, {"choices": [{"index": 0, "delta": delta}]})
        if not answer.get("cut_off"):
            reason = "tool_calls" if answer.get("calls") else "stop"
            self._event(handler, {"choices": [{"index": 0, "delta": {}, "finish_reason": reason}]})
            usage = {"prompt_tokens": answer["prompt_tokens"], "completion_tokens": 7}
            self._event(handler, {"choices": [], "usage": usage})
            handler.wfile.write(b"data: [DONE]\n\n")
        handler.close_connection = True

    @staticmethod
    def _reply(handler: BaseHTTPRequestHandler, text: str) -> None:
        """Answer in one piece, for a request that does not ask for a stream."""
        body = json.dumps({"choices": [{"message": {"content": text}}]}).encode()
        handler.send_response(200)
        handler.send_header("Content-Type", "application/json")
        handler.send_header("Content-Length", str(len(body)))
        handler.end_headers()
        handler.wfile.write(body)

    @staticmethod
    def _deltas(answer: dict[str, Any]) -> list[dict[str, Any]]:
        """Cut an answer into the pieces a model streams."""
        deltas: list[dict[str, Any]] = [{"reasoning": word} for word in answer.get("thinking", "").split()]
        deltas += [{"content": word} for word in re.findall(r"\s*\S+", answer.get("text", ""))]
        for index, (name, arguments) in enumerate(answer.get("calls", [])):
            deltas.append({"tool_calls": [{"index": index, "id": f"call-{index}", "function": {"name": name}}]})
            half = len(arguments) // 2
            for piece in (arguments[:half], arguments[half:]):
                deltas.append({"tool_calls": [{"index": index, "function": {"arguments": piece}}]})
        return deltas

    @staticmethod
    def _event(handler: BaseHTTPRequestHandler, data: dict[str, Any]) -> None:
        """Send one server-sent event."""
        handler.wfile.write(f"data: {json.dumps(data)}\n\n".encode())
        handler.wfile.flush()
