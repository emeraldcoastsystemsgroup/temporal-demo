"""The rules every file of this project follows: a current header, comments that say what things are for, full names.

Ruff, mypy and Prettier check the form. These tests check what they do not.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import ast
import re
from collections.abc import Iterator
from pathlib import Path

import pytest

from tools import headers

PYTHON = [file for file in headers.sources() if file.suffix == ".py"]
SCRIPTS = [file for file in headers.sources() if file.suffix in {".js", ".cjs", ".mjs", ".ts"}]
SHORT_NAMES = {"id", "el", "to", "up", "ip", "ok", "by", "at", "on"}
"""Names of one or two letters that are words of their own. ``el`` makes an element, as its comment says."""

Function = ast.FunctionDef | ast.AsyncFunctionDef


def name_of(file: Path) -> str:
    """Name a file in a test's output.

    Args:
        file: The file.

    Returns:
        Its path inside the project.
    """
    return str(file.relative_to(headers.ROOT))


def functions(file: Path) -> Iterator[tuple[Function, bool]]:
    """Find the functions of a file, without the tests: a test's name says what it proves.

    Args:
        file: A Python file.

    Yields:
        Each function and method, and whether a reader may call it. Functions inside others, private ones and fixtures
        get their arguments from the code around them.
    """
    module = ast.parse(file.read_text())
    classes = [node for node in module.body if isinstance(node, ast.ClassDef)]
    open_to_readers = [entry for parent in [module, *classes] for entry in parent.body]
    for node in ast.walk(module):
        if isinstance(node, Function) and not node.name.startswith("test_"):
            is_fixture = any("fixture" in ast.unparse(decorator) for decorator in node.decorator_list)
            yield node, node in open_to_readers and not node.name.startswith("_") and not is_fixture


def is_override(function: Function) -> bool:
    """Tell whether a method is marked as another version of its parent's, which explains the arguments.

    Args:
        function: The function.
    """
    return any("override" in ast.unparse(decorator) for decorator in function.decorator_list)


def takes_arguments(function: Function) -> bool:
    """Tell whether a caller has to give a function something.

    Args:
        function: The function.

    Returns:
        False when it takes nothing but its own object.
    """
    arguments = function.args
    names = [entry.arg for entry in [*arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs]]
    return bool([name for name in names if name not in {"self", "cls"}] or arguments.vararg or arguments.kwarg)


def python_names(file: Path) -> Iterator[tuple[int, str]]:
    """Find the names a Python file gives to variables and parameters.

    Args:
        file: The file.

    Yields:
        The line and the name.
    """
    for node in ast.walk(ast.parse(file.read_text())):
        if isinstance(node, ast.arg):
            yield node.lineno, node.arg
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
            yield node.lineno, node.id


def script_names(file: Path) -> Iterator[tuple[int, str]]:
    """Find the names a JavaScript or TypeScript file gives to variables and to the parameters of short functions.

    Args:
        file: The file.

    Yields:
        The line and the name.
    """
    for number, line in enumerate(file.read_text().splitlines(), start=1):
        for name in re.findall(r"\b(?:const|let|var) (\w+)\b", line):
            yield number, name
        for names in re.findall(r"\(([\w, ]+)\) =>", line):
            yield from ((number, name) for name in re.findall(r"\w+", names))


def test_every_header_names_the_author_and_the_current_version():
    assert [name_of(file) for file in headers.outdated()] == [], "correct them with: python -m tools.headers --write"


def test_a_header_is_added_corrected_and_then_left_alone():
    author, text = "Ann Author <ann@example.com>", '"""What it is for."""\n\nimport os\n'
    first = headers.with_header(text, headers.PYTHON, author, "1.0.0")
    assert first.startswith(f'"""What it is for.\n\nAuthor: {author}\nVersion: 1.0.0\n"""\n')
    second = headers.with_header(first, headers.PYTHON, author, "1.1.0")
    assert second == first.replace("1.0.0", "1.1.0")
    assert headers.with_header(second, headers.PYTHON, author, "1.1.0") == second


def test_files_written_by_others_name_their_source_and_not_this_author():
    for name in headers.THIRD_PARTY:
        text = (headers.ROOT / name).read_text()
        assert "From temporalio/samples-server" in text, name
        assert headers.project()[0] not in text, name


@pytest.mark.parametrize("file", PYTHON, ids=name_of)
def test_python_comments_say_what_goes_in_and_what_comes_out(file: Path):
    missing = []
    for function, is_public in functions(file):
        comment = ast.get_docstring(function) or ""
        if not comment:
            missing.append(f"{function.lineno}: {function.name} has no comment")
        elif is_public and takes_arguments(function) and not is_override(function) and "Args:" not in comment:
            missing.append(f"{function.lineno}: {function.name} does not explain its arguments")
    assert missing == []


@pytest.mark.parametrize("file", SCRIPTS, ids=name_of)
def test_script_functions_and_classes_have_a_comment(file: Path):
    lines = file.read_text().splitlines()
    top_level = r"^(?:export )?(?:async )?(?:function|class) \w+"
    method = r"^  (?:async )?(?:get |set )?#?(?!if|for|while|switch|catch)\w+\([^()]*\)(?:: [^{]+)? \{$"
    starts = re.compile(f"{top_level}|{method}")
    missing = [
        f"{number}: {line.strip()}"
        for number, line in enumerate(lines, start=1)
        if starts.match(line) and not lines[number - 2].rstrip().endswith("*/")
    ]
    assert missing == []


@pytest.mark.parametrize("file", [*PYTHON, *SCRIPTS], ids=name_of)
def test_names_are_words(file: Path):
    names = python_names(file) if file.suffix == ".py" else script_names(file)
    short = [f"{line}: {name}" for line, name in names if len(name.strip("_")) in {1, 2} and name not in SHORT_NAMES]
    assert short == []
