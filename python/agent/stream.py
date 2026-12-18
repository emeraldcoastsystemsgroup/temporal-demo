"""Read a model's answer as it is written, piece by piece, whichever server writes it.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

PREFIX = "data: "
"""How a line of a chat-completions stream begins."""


@dataclass
class AskedTool:
    """A tool the model asks for. Its arguments are JSON, as text."""

    id: str = ""
    name: str = ""
    arguments: str = ""


@dataclass
class Answer:
    """A model's answer, as far as it has come."""

    text: str = ""
    thinking: str = ""
    tools: list[AskedTool] = field(default_factory=list)
    tokens_in: int = 0
    tokens_out: int = 0
    cached: int = 0
    """How many of ``tokens_in`` the server remembered from an earlier request."""
    error: str = ""
    finished: bool = False

    def take(self, line: str) -> bool:
        """Add one line of the stream.

        Args:
            line: The line.

        Returns:
            Whether the model said anything in it: text, thinking, or part of a tool call.
        """
        if not line.startswith("data:"):
            return False
        data = line.removeprefix("data:").strip()
        if data == "[DONE]":
            self.finished = True
            return False
        piece = json.loads(data)
        if error := piece.get("error"):
            self.error = str(error.get("message", error)) if isinstance(error, dict) else str(error)
        if usage := piece.get("usage"):
            self.tokens_in = usage.get("prompt_tokens") or 0
            self.tokens_out = usage.get("completion_tokens") or 0
            self.cached = (usage.get("prompt_tokens_details") or {}).get("cached_tokens") or 0
        said = False
        for choice in piece.get("choices") or []:
            said = self._add(choice.get("delta") or {}) or said
            self.finished = self.finished or bool(choice.get("finish_reason"))
        return said

    def _add(self, delta: dict[str, Any]) -> bool:
        """Add one piece.

        Args:
            delta: The piece.

        Returns:
            Whether the model said anything in it.
        """
        self.text += delta.get("content") or ""
        self.thinking += delta.get("reasoning_content") or delta.get("reasoning") or ""
        for part in delta.get("tool_calls") or []:
            place, asked = part.get("index"), part.get("function") or {}
            if place is None:  # a server that sends each call in one piece, without counting them
                place = len(self.tools)
            while len(self.tools) <= place:
                self.tools.append(AskedTool())
            tool = self.tools[place]
            tool.id = tool.id or part.get("id") or ""
            tool.name += asked.get("name") or ""
            tool.arguments += asked.get("arguments") or ""
        return any(delta.get(key) for key in ("content", "reasoning", "reasoning_content", "tool_calls"))
