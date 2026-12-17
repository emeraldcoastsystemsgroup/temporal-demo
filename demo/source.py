"""Read a workflow's source file the way the Live code page shows it: coloured, with the lines that run steps known.

``read()`` never fails on code that is being edited. While the file has a syntax error it is shown as plain text,
with the error on its line.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import ast
import hashlib
import io
import keyword
import os
import tokenize
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

BUG = 'raise RuntimeError("a bug in the workflow")'
"""The line that ``add_bug`` writes into a workflow. It is easy to see and to delete by hand."""

PERSON = "ask_person"
"""The helper that pauses for a person, from ``blocks.human``. Its line counts as a step."""

SLEEP = "sleep"
"""Temporal's own pause. Its line counts as a step too."""

Piece = tuple[str, str]
"""A bit of a line: the kind of word it is, for its colour, and its text."""

Span = tuple[int, int]
"""The first and the last line of a statement."""


@dataclass
class Source:
    """One version of a source file."""

    text: str
    digest: str
    lines: list[list[Piece]]
    first: int = 1
    """The line where the workflow begins. The page leaves out what is above it."""
    folds: list[Span] = field(default_factory=list)
    """The texts of several lines, such as long docstrings. The page shows their first line only."""
    steps: dict[str, list[Span]] = field(default_factory=dict)
    """Where each activity is called, by its name, in the order of the file."""
    statements: list[Span] = field(default_factory=list)
    problem: dict[str, Any] | None = None
    """The syntax error, as its ``line`` and ``text``, while there is one."""

    @property
    def has_bug(self) -> bool:
        """Whether the line that ``add_bug`` writes is in the file."""
        return any(line.strip() == BUG for line in self.text.splitlines())

    def statement(self, line: int) -> Span:
        """Find the statement a line belongs to.

        Args:
            line: The line's number.

        Returns:
            The first and the last line of the smallest statement around it, or the line alone.
        """
        around = [span for span in self.statements if span[0] <= line <= span[1]]
        return min(around, key=lambda span: span[1] - span[0]) if around else (line, line)


def read(path: Path) -> Source:
    """Read a source file.

    Args:
        path: The file.

    Returns:
        Its lines, and what is known about them.
    """
    text = path.read_text(encoding="utf-8")
    tokens = _tokens(text)
    source = Source(text, hashlib.sha256(text.encode()).hexdigest(), _colour(text, tokens))
    source.folds = [
        (token.start[0], token.end[0])
        for token in tokens
        if token.type == tokenize.STRING and token.end[0] > token.start[0]
    ]
    starts = [number for number, line in enumerate(text.splitlines(), 1) if line.startswith("@workflow.defn")]
    source.first = starts[0] if starts else 1
    try:
        tree = ast.parse(text)
    except SyntaxError as error:
        source.problem = {"line": error.lineno or 1, "text": error.msg}
        return source
    for node in ast.walk(tree):
        _note(source, node)
    for spans in source.steps.values():
        spans.sort()
    return source


def _note(source: Source, node: ast.AST) -> None:
    """Write down what one node of the syntax tree says about its lines."""
    if isinstance(node, ast.stmt):
        body = getattr(node, "body", None)  # of a statement that holds others, only its own first lines count
        end = body[0].lineno - 1 if body else node.end_lineno
        source.statements.append((node.lineno, max(node.lineno, end or node.lineno)))
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
        called = node.func.attr
        if called == "execute_activity" and node.args:
            name = node.args[0].attr if isinstance(node.args[0], ast.Attribute) else getattr(node.args[0], "id", "")
            source.steps.setdefault(name, []).append((node.lineno, node.end_lineno or node.lineno))
        elif called in (PERSON, SLEEP):
            source.steps.setdefault(called, []).append((node.lineno, node.end_lineno or node.lineno))


# ------------------------------------------------------------------------------------------------ colours


def _tokens(text: str) -> list[tokenize.TokenInfo]:
    """Split a program into words. The list ends early where the program cannot be read."""
    found = []
    try:
        for token in tokenize.generate_tokens(io.StringIO(text).readline):
            found.append(token)
    except (tokenize.TokenError, SyntaxError):
        found = [token for token in found if token.type != tokenize.ENDMARKER]
    return found


def _colour(text: str, tokens: list[tokenize.TokenInfo]) -> list[list[Piece]]:
    """Split a program into lines of coloured pieces. What cannot be read yet comes back without colours."""
    rows = text.splitlines()
    marks: list[list[tuple[int, int, str]]] = [[] for _ in rows]
    for index, token in enumerate(tokens):
        kind = _word(tokens, index)
        if not kind:
            continue
        (first, start), (last, end) = token.start, token.end
        for number in range(first, last + 1):
            row = rows[number - 1]
            marks[number - 1].append((start if number == first else 0, end if number == last else len(row), kind))
    return [_pieces(row, found) for row, found in zip(rows, marks, strict=True)]


def _word(tokens: list[tokenize.TokenInfo], index: int) -> str:
    """Say what kind of word a token is: keyword, text, number, comment, call, decorator or nothing special."""
    token = tokens[index]
    if token.type in (tokenize.STRING, tokenize.FSTRING_START, tokenize.FSTRING_MIDDLE, tokenize.FSTRING_END):
        return "text"
    if token.type in (tokenize.COMMENT, tokenize.NUMBER):
        return "comment" if token.type == tokenize.COMMENT else "number"
    if token.type != tokenize.NAME:
        return ""
    if keyword.iskeyword(token.string):
        return "word"
    before = tokens[index - 1].string if index else ""
    if token.line.lstrip().startswith("@"):
        return "mark"
    after = tokens[index + 1].string if index + 1 < len(tokens) else ""
    return "call" if before in ("def", "class") or after == "(" else ""


def _pieces(row: str, marks: list[tuple[int, int, str]]) -> list[Piece]:
    """Cut one line into its coloured pieces and the plain text between them."""
    pieces: list[Piece] = []
    at = 0
    for start, end, kind in marks:
        if start > at:
            pieces.append(("", row[at:start]))
        if end > start:
            pieces.append((kind, row[start:end]))
        at = max(at, end)
    if at < len(row):
        pieces.append(("", row[at:]))
    return pieces


# ------------------------------------------------------------------------------------------------ changes


def add_bug(path: Path) -> None:
    """Write a line that fails into the workflow, after its second step, or the first one after that where it fits.

    Args:
        path: The workflow's source file.

    Raises:
        ValueError: The file has a syntax error, no step, or the bug already.
    """
    source = read(path)
    spans = sorted({source.statement(span[0]) for spans in source.steps.values() for span in spans})
    if not source.problem and not source.has_bug:
        for first, last in [*spans[1:], *spans[:1]]:
            rows = source.text.splitlines(keepends=True)
            indent = rows[first - 1][: len(rows[first - 1]) - len(rows[first - 1].lstrip())]
            rows.insert(last, f"{indent}{BUG}\n")
            if _is_valid(text := "".join(rows)):
                _write(path, text)
                return
    raise ValueError("the code cannot take the bug now: it has an error, has no steps, or has the bug already")


def _is_valid(text: str) -> bool:
    """Tell whether a program can be read."""
    try:
        ast.parse(text)
    except SyntaxError:
        return False
    return True


def remove_bug(path: Path) -> None:
    """Take the line that ``add_bug`` wrote out again, and leave every other change alone.

    Args:
        path: The workflow's source file.
    """
    rows = path.read_text(encoding="utf-8").splitlines(keepends=True)
    _write(path, "".join(row for row in rows if row.strip() != BUG))


def _write(path: Path, text: str) -> None:
    """Replace a file in one go, so that nobody reads half of it."""
    draft = path.with_name(f".{path.name}.new")
    draft.write_text(text, encoding="utf-8")
    draft.chmod(path.stat().st_mode & 0o777)
    os.replace(draft, path)
