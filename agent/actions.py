"""The actions the model can choose from, and the outcomes each one can have.

The model's choice is random: the same input can lead to another action. What it can choose, and how each choice can
end, is not: both are lists, written down here. That makes a choice something to count. A result that is on no list is
``unexpected``, which is the one to look at.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any

from .shared import ToolUse

TOOLS = {
    "shell": "shell exec_command run_commands run_command",
    "read": "read read_files read_file",
    "grep": "grep search_codebase",
    "write": "write write_file",
    "edit": "edit edit_file editor",
}
"""What the harnesses call the same tool. An action has one name, whoever carries it out."""

INPUTS = ("command", "cmd", "commands", "CommandLine", "path", "Path", "files")
"""Where a tool's input has the part that says it all: the command, or the file's name."""

UNEXPECTED = "unexpected"
"""The outcome of an action that ended in none of the ways it should."""

NO_TOOL = "no such tool"
"""The outcome when the model asked for a tool that it was never offered. Models do that now and then."""

ANSWER = "answer"
"""The action of a turn without tools: the model answers the person."""

WORKED, FAILED = r"\Aok\n", r"\Aerror\n"
"""How an action ended when only the tool's own word counts."""

DECLINED = r"The person declined"
"""How the harness reports that a person said no."""

NO_SYSTEM = r"does not answer|reset by peer"
"""How the order system's command reports that nobody is there."""


@dataclass(frozen=True)
class Action:
    """Something the model can choose to do. ``outcomes`` names each way it can end and the text that shows it."""

    name: str
    asked: str
    """How the model asks for it: a pattern for the tool's name and its input."""
    outcomes: dict[str, str]


ACTIONS = [
    Action(
        "check stock",
        r"shell: shop stock\b",
        {
            "in stock": r'"in_stock": [1-9]',
            "sold out": r'"in_stock": 0\b',
            "not an item": r"is not an item we sell",
            "no answer": NO_SYSTEM,
        },
    ),
    Action(
        "place an order",
        r"shell: shop order\b",
        {"placed": r'"id": "', "declined": DECLINED, "not an amount": r"is not an amount", "no answer": NO_SYSTEM},
    ),
    Action(
        "decide on a request",
        r"shell: shop decide\b",
        {
            "accepted": r'"answer": ',
            "declined": DECLINED,
            "refused": r" refused: ",
            "not waiting": r"is not running|there is no ",
            "no answer": NO_SYSTEM,
        },
    ),
    Action(
        "look up a process",
        r"shell: shop status\b",
        {"found": r'"status": ', "not found": r"there is no |is not an order", "no answer": NO_SYSTEM},
    ),
    Action("list processes", r"shell: shop recent\b", {"listed": r"\n\[", "no answer": NO_SYSTEM}),
    Action("write a file", r"(write|edit): ", {"written": WORKED, "failed": FAILED}),
    Action("look in files", r"(read|glob|grep): ", {"found": WORKED, "failed": FAILED}),
    Action("run a program", r"shell: ", {"worked": WORKED, "failed": FAILED}),
]
"""Every action, the first one that fits counts. A tool that fits none is an action of its own, named as the tool."""


def plain(name: str, arguments: Any) -> tuple[str, str]:
    """Say what a tool call does, in the same words for every harness.

    Args:
        name: The tool's name.
        arguments: Its input, as the harness has it: an object, or JSON as text.

    Returns:
        The tool's common name, and the command, the file's name or, for any other tool, the whole input.
    """
    common = next((common for common, names in TOOLS.items() if name in names.split()), name)
    given = arguments
    if isinstance(arguments, str):
        try:
            given = json.loads(arguments)
        except ValueError:
            return common, arguments
    if not isinstance(given, dict):
        return common, str(given)
    main = next((given[key] for key in INPUTS if given.get(key)), None)
    if isinstance(main, list):
        main = "\n".join(_one(entry) for entry in main)
    return common, str(main or (arguments if isinstance(arguments, str) else json.dumps(given)))


def _one(entry: Any) -> str:
    """Write one entry of a tool that takes several: a command with its arguments, or a file."""
    if not isinstance(entry, dict):
        return str(entry)
    words = [entry.get("command") or entry.get("path") or "", *(entry.get("args") or [])]
    return " ".join(map(str, words))


def action_of(name: str, given: str) -> str:
    """Name the action a tool call stands for.

    Args:
        name: The tool's name.
        given: Its input: a command, a file's name, or JSON.

    Returns:
        The action's name.
    """
    found = _find(name, given)
    return found.name if found else name


def outcome_of(tool: ToolUse) -> str:
    """Name how a tool call ended.

    Args:
        tool: The tool, its input and what came back.

    Returns:
        One of the action's outcomes, ``no such tool``, or ``unexpected``.
    """
    if not tool.ok and re.match(r"No tool named ", tool.output):
        return NO_TOOL
    found = _find(tool.name, tool.input)
    outcomes = found.outcomes if found else {"worked": WORKED, "failed": FAILED}
    text = f"{'ok' if tool.ok else 'error'}\n{tool.output}"
    return next((outcome for outcome, pattern in outcomes.items() if re.search(pattern, text)), UNEXPECTED)


def _find(name: str, given: str) -> Action | None:
    """Find the first action that a tool call fits."""
    asked = f"{name}: {given}"
    return next((action for action in ACTIONS if re.match(action.asked, asked)), None)
