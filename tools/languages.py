"""Compare what the demo's Java offers Temporal with what its Python offers, and write the table of both.

    python -m tools.languages            say what differs, and end with status 1 when anything does
    python -m tools.languages --write    write the table into docs/LANGUAGES.md as well

The two codebases are separate: ``python/<feature>`` and ``java/<feature>`` share no code. What keeps them the same is
checked, not copied. A workflow is started by its name, a step is asked for by its name, and a value travels as JSON,
so those names are the contract between the languages: for every feature that has a folder in ``java/``, the Java must
have each workflow Python has, with the same signals, queries and updates and as many arguments, each step with as
many arguments, and for a value of the same name the same fields. ``PYTHON_ONLY`` names what is left in Python on
purpose, and why. The tests in ``tests/`` then run each feature once for each language and compare what happens.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import dataclasses
import importlib
import inspect
import json
import os
import pkgutil
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

from temporalio import activity, workflow

ROOT = Path(__file__).resolve().parent.parent
PYTHON = ROOT / "python"
JAVA = ROOT / "java"
JAVA_LIBRARIES = JAVA / "build" / "install" / "temporal-demo" / "lib"
TABLE = ROOT / "docs" / "LANGUAGES.md"

BEGIN = "<!-- languages: begin (python -m tools.languages --write) -->"
END = "<!-- languages: end -->"
"""The lines in ``docs/LANGUAGES.md`` between which the table is written."""

SHARED_CODE = "blocks"
"""The folder of what every feature uses. It has no workflow of its own, in either language."""

PYTHON_ONLY: dict[str, dict[str, str]] = {
    "training": {"steps": "the trainers are PyTorch and plain Python, and the comparison reads the Delta table"},
}
"""What stays in Python on purpose: by feature, a workflow's or a step's name, and the reason.

The name ``steps`` stands for all of a feature's steps. A Java workflow asks for such a step on the Python worker's
task queue.
"""

Listing = dict[str, dict[str, Any]]
"""By feature: its ``workflows``, its ``steps`` and its ``values``."""


def python_listing() -> Listing:
    """List what the Python packages offer Temporal.

    Returns:
        By feature, the workflows with their signals, queries, updates and number of arguments; the steps with their
        number of arguments; and the dataclasses with their fields.
    """
    listing: Listing = {}
    for folder in sorted(path for path in PYTHON.iterdir() if (path / "__init__.py").exists()):
        found: dict[str, Any] = {"workflows": {}, "steps": {}, "values": {}}
        for module in _modules(folder.name):
            for thing in vars(module).values():
                if getattr(thing, "__module__", None) != module.__name__:
                    continue
                _note(thing, found)
        listing[folder.name] = found
    return listing


def _modules(package: str) -> list[Any]:
    """Import a package's modules. One that needs a library this environment does not have is left out."""
    modules = []
    for info in pkgutil.walk_packages([str(PYTHON / package)], prefix=f"{package}."):
        if info.name.rsplit(".", 1)[-1].startswith("__"):
            continue
        try:
            modules.append(importlib.import_module(info.name))
        except ImportError:
            continue
    return modules


def _note(thing: Any, found: dict[str, Any]) -> None:
    """Note a workflow class, a step or a dataclass under its name."""
    if inspect.isclass(thing) and (described := workflow._Definition.from_class(thing)) is not None:
        arguments = len(inspect.signature(described.run_fn).parameters) - 1
        found["workflows"][described.name] = {
            "arguments": arguments,
            "queries": sorted(name for name in described.queries if name and not name.startswith("__")),
            "signals": sorted(name for name in described.signals if name),
            "updates": sorted(name for name in described.updates if name),
        }
    elif inspect.isclass(thing) and dataclasses.is_dataclass(thing):
        found["values"][thing.__name__] = sorted(field.name for field in dataclasses.fields(thing))
    if inspect.isclass(thing):
        for method in vars(thing).values():
            _note_step(method, found, bound=True)
    else:
        _note_step(thing, found, bound=False)


def _note_step(thing: Any, found: dict[str, Any], bound: bool) -> None:
    """Note a step under the name Temporal knows it by, with how many arguments it takes."""
    described = activity._Definition.from_callable(thing) if callable(thing) else None
    if described is not None and described.name:
        found["steps"][described.name] = len(inspect.signature(thing).parameters) - (1 if bound else 0)


def java_listing() -> Listing:
    """List what the Java classes offer Temporal: the program ``blocks.Contract`` reads them.

    Returns:
        The same as ``python_listing``, for the features that have a folder in ``java/``. A value has only its
        fields that travel.

    Raises:
        RuntimeError: Java is not on this computer, or the Java classes are not built.
    """
    java = shutil.which("java")
    if java is None or not JAVA_LIBRARIES.exists():
        raise RuntimeError("the Java listing needs Java and the built classes: ./bin/java build")
    # Someone who works on one feature names a folder of their own compiled classes, which then come first.
    places = os.pathsep.join(filter(None, [os.environ.get("DEMO_JAVA_CLASSES"), str(JAVA_LIBRARIES / "*")]))
    said = subprocess.run([java, "-cp", places, "blocks.Contract"], capture_output=True, text=True, check=True)
    listing: Listing = json.loads(said.stdout)
    listing.pop(SHARED_CODE, None)
    return listing


def differences(python: Listing, java: Listing) -> list[str]:
    """Say where the Java does not keep the contract.

    Args:
        python: What the Python offers.
        java: What the Java offers.

    Returns:
        One line for each difference. It is empty when the Java keeps the contract.
    """
    wrong = []
    for feature, theirs in sorted(java.items()):
        ours = python.get(feature)
        if ours is None:
            wrong.append(f"{feature}: java/{feature} has no python/{feature} beside it")
            continue
        left = PYTHON_ONLY.get(feature, {})
        for name, described in sorted(ours["workflows"].items()):
            if name not in theirs["workflows"]:
                if name not in left:
                    wrong.append(f"{feature}: the workflow {name} is not in Java")
                continue
            for part, value in sorted(described.items()):
                if theirs["workflows"][name].get(part) != value:
                    there = theirs["workflows"][name].get(part)
                    wrong.append(f"{feature}: {name} has {part} {value} in Python and {there} in Java")
        for name, arguments in sorted(ours["steps"].items()):
            if name not in theirs["steps"]:
                if name not in left and "steps" not in left:
                    wrong.append(f"{feature}: the step {name} is not in Java")
            elif theirs["steps"][name] != arguments:
                wrong.append(
                    f"{feature}: the step {name} takes {arguments} arguments in Python and {theirs['steps'][name]} "
                    "in Java"
                )
        for kind in ("workflows", "steps"):
            for name in sorted(set(theirs[kind]) - set(ours[kind])):
                wrong.append(f"{feature}: {name} is in Java and not in Python")
        for name, fields in sorted(theirs["values"].items()):
            if name in ours["values"] and ours["values"][name] != fields:
                wrong.append(f"{feature}: {name} has the fields {ours['values'][name]} in Python and {fields} in Java")
    return wrong


def table(python: Listing, java: Listing) -> str:
    """Make the table of the features and the languages each is written in.

    Args:
        python: What the Python offers.
        java: What the Java offers.

    Returns:
        The table in Markdown.
    """
    lines = ["| Feature | Workflows | Steps | Python | Java |", "| --- | --- | --- | --- | --- |"]
    for feature, ours in sorted(python.items()):
        if not ours["workflows"] and not ours["steps"]:
            continue
        theirs = java.get(feature)
        if theirs is None:
            written = "not yet"
        else:
            left = PYTHON_ONLY.get(feature, {})
            steps = "its steps stay in Python" if "steps" in left else _count(len(theirs["steps"]), "step")
            written = f"{_count(len(theirs['workflows']), 'workflow')}, {steps}"
        workflows = ", ".join(f"`{name}`" for name in sorted(ours["workflows"])) or "none"
        lines.append(f"| `{feature}` | {workflows} | {len(ours['steps'])} | yes | {written} |")
    return "\n".join(lines)


def _count(number: int, thing: str) -> str:
    """Write a number of things: ``1 step``, ``6 steps``."""
    return f"{number} {thing}" if number == 1 else f"{number} {thing}s"


def written_table() -> str:
    """Read the table as ``docs/LANGUAGES.md`` has it now."""
    text = TABLE.read_text(encoding="utf-8")
    return text.split(BEGIN, 1)[1].split(END, 1)[0].strip()


def main() -> int:
    """Compare the two listings, say what differs, and write the table when asked to.

    Returns:
        The exit status: 1 when the Java does not keep the contract, or the table in the documentation is old.
    """
    parser = argparse.ArgumentParser(description="Compare the demo's Java with its Python.")
    parser.add_argument("--write", action="store_true", help="write the table into docs/LANGUAGES.md")
    args = parser.parse_args()
    python, java = python_listing(), java_listing()
    wrong = differences(python, java)
    for line in wrong:
        print(line)
    made = table(python, java)
    if args.write:
        text = TABLE.read_text(encoding="utf-8")
        before, rest = text.split(BEGIN, 1)
        TABLE.write_text(f"{before}{BEGIN}\n\n{made}\n\n{END}{rest.split(END, 1)[1]}", encoding="utf-8")
        print(f"wrote the table into {TABLE.relative_to(ROOT)}")
    elif TABLE.exists() and written_table() != made:
        wrong.append("the table in docs/LANGUAGES.md is old")
        print("the table in docs/LANGUAGES.md is old: python -m tools.languages --write")
    if not wrong:
        features = [feature for feature, offered in python.items() if offered["workflows"]]
        kept = [feature for feature in features if feature in java]
        print(f"The Java keeps the contract in {len(kept)} of the {len(features)} features that have a workflow.")
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main())
