"""The tools the model is offered, described as the chat-completions API wants them, and which of them need a person.

Four tools work in the conversation's workspace, inside its sandbox: ``shell``, ``read_file``, ``write_file`` and
``list_files``. The fifth, ``shop``, is the order system. Looking something up there is an ordinary tool; ``shop
order`` and ``shop decide`` change something, so a person is asked first, and they run on a task queue of their own
whose worker alone may do that.

Nothing here does any work, so the workflow uses it too: ``activities.py`` carries the tools out.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import json
from typing import Any

from .shared import ToolCall

SHELL, READ, WRITE, LIST, SHOP = "shell", "read_file", "write_file", "list_files", "shop"
"""The tools' names, as the model calls them."""

READ_ONLY = ("stock", "recent", "status")
"""The order system's commands that only look something up."""

PRIVILEGED = ("order", "decide")
"""The order system's commands that change something. A person is asked first, and they run elsewhere."""


def _tool(name: str, says: str, **fields: str) -> dict[str, Any]:
    """Describe one tool whose arguments are all text.

    Args:
        name: Its name.
        says: What it does, for the model.
        **fields: Each argument, with what it is.

    Returns:
        The description.
    """
    required = [field for field in fields if not fields[field].startswith("Optional")]
    properties = {field: {"type": "string", "description": text} for field, text in fields.items()}
    return {
        "type": "function",
        "function": {
            "name": name,
            "description": says,
            "parameters": {"type": "object", "properties": properties, "required": required},
        },
    }


TOOLS = [
    _tool(
        SHELL,
        "Run a command in bash in the workspace, without network, and return what it prints. Python is python3.",
        command="The command line.",
    ),
    _tool(READ, "Read a file of the workspace.", path="The file's name, for example primes.py."),
    _tool(
        WRITE,
        "Write a file in the workspace, replacing what was in it.",
        path="The file's name, for example primes.py.",
        content="All of the file.",
    ),
    _tool(LIST, "List the files of the workspace.", path="Optional: a folder in it. Empty for all of it."),
    _tool(
        SHOP,
        "Use the company's order system: stock <item> | recent | status <id> | order <item> <total in dollars> | "
        "decide <id> approve|reject. A person is asked before order and decide.",
        command="The command and its arguments, for example: stock laptop",
    ),
]
"""What the model is offered, in every request."""


def arguments(call: ToolCall) -> dict[str, Any]:
    """Read a call's arguments.

    Args:
        call: The call, with its arguments as the model wrote them.

    Returns:
        The arguments. Arguments that are not a JSON object are none.
    """
    try:
        given = json.loads(call.arguments)
    except ValueError:
        return {}
    return given if isinstance(given, dict) else {}


def shop_words(call: ToolCall) -> list[str]:
    """Split an order system command into its words.

    Args:
        call: The call of ``shop``.

    Returns:
        The command and its arguments.
    """
    return str(arguments(call).get("command") or "").split()


def privileged(call: ToolCall) -> bool:
    """Tell whether a call changes something in the order system, so that a person has to agree first.

    Args:
        call: The call.

    Returns:
        Whether it is ``shop order`` or ``shop decide``.
    """
    words = shop_words(call) if call.name == SHOP else []
    return bool(words) and words[0] in PRIVILEGED


def question(call: ToolCall) -> str:
    """Write what a person is asked before a privileged call runs.

    Args:
        call: The call.

    Returns:
        The question.
    """
    return f"The agent wants to run: shop {' '.join(shop_words(call))}"
