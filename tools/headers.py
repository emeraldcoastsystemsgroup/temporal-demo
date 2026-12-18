"""Keep the author and the version in the header of every source file.

    python -m tools.headers                 list the files whose header is missing or out of date
    python -m tools.headers --write         correct them
    python -m tools.headers --set 1.1.0     give the project a new version, and write it everywhere

``pyproject.toml`` holds the author and the version. A header repeats them, in the form that its language uses, at the
end of the comment a file starts with. ``tests/test_conventions.py`` fails while a header is out of date.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

WITHOUT_HEADER = {".md", ".json", ".png", ".webp", ".pdf", ".toml", ".env", "ignore", "LICENSE"}
"""Documents, settings and lists, by the end of their name."""

THIRD_PARTY = {"cluster/scripts/setup-postgres.sh", "cluster/scripts/create-namespace.sh"}
THIRD_PARTY |= {"cluster/dynamicconfig/development-sql.yaml"}
"""Files written by others. They name their own source and licence, and never this project's author."""

HASH = r"(?:#!.*\n)?(?:#.*\n)+"
BLOCK = r"/\*\*?[\s\S]*?\*/\n?"


@dataclass(frozen=True)
class Style:
    """How one kind of file writes its first comment.

    Attributes:
        comment: A pattern that matches the whole comment.
        ending: What closes the comment, if anything does.
        prefix: What each line of the comment starts with.
        author: The word before the author.
        version: The word before the version.
    """

    comment: str
    ending: str
    prefix: str
    author: str = "Author:"
    version: str = "Version:"


PYTHON = Style(r'(?:#!.*\n)?"""[\s\S]*?"""\n?', '"""', "")
SCRIPT = Style(BLOCK, " */", " * ", "@author", "@version")
HASHES = Style(HASH, "", "# ")
SLASHES = Style(r"(?://.*\n)+", "", "// ")
STYLES = {
    ".py": PYTHON,
    ".js": SCRIPT,
    ".cjs": SCRIPT,
    ".mjs": SCRIPT,
    ".ts": SCRIPT,
    ".css": Style(BLOCK, " */", " * "),
    ".html": Style(r"<!(?i:doctype) html>\n<!--[\s\S]*?-->\n?", "-->", "  "),
    ".java": SCRIPT,
    ".jsonc": SLASHES,
    ".gradle": SLASHES,
}
"""The style of each kind of file. Every other kind uses ``#``, as shell and YAML do."""


def project() -> tuple[str, str]:
    """Read the author and the version from ``pyproject.toml``.

    Returns:
        The author with the e-mail address, and the version.
    """
    facts = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    author = facts["authors"][0]
    return f"{author['name']} <{author['email']}>", facts["version"]


def sources() -> list[Path]:
    """List the project's source files: what git tracks or would track, without documents and data.

    Returns:
        The files, in order.
    """
    command = ["git", "ls-files", "--cached", "--others", "--exclude-standard"]
    names = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, check=True).stdout.splitlines()
    own = [name for name in sorted(set(names) - THIRD_PARTY) if not name.endswith(tuple(WITHOUT_HEADER))]
    return [ROOT / name for name in own if (ROOT / name).is_file()]


def style_of(file: Path) -> Style:
    """Choose the style of a file's header.

    Args:
        file: The file.

    Returns:
        The style its language uses.
    """
    if re.match(r"#!.*python", file.read_text()):
        return PYTHON
    return STYLES.get(file.suffix, HASHES)


def with_header(text: str, style: Style, author: str, version: str) -> str:
    """Put the author and the version at the end of a file's first comment.

    Args:
        text: The file's text.
        style: How the file writes comments.
        author: The author.
        version: The version.

    Returns:
        The text with a correct header. It is the same text when the header was correct.

    Raises:
        ValueError: The file does not start with a comment that says what it is for.
    """
    found = re.match(style.comment, text)
    if found is None:
        raise ValueError("it does not start with a comment that says what it is for")
    comment, rest = found.group().rstrip("\n"), text[found.end() :]
    if style.ending:
        comment = comment.removesuffix(style.ending.strip()).rstrip()
    mark = re.escape(style.prefix.strip())
    old = rf"\n[ ]?{mark}[ ]*(?:{style.author}|{style.version})[^\n]*"
    comment = re.sub(old, "", comment).rstrip()
    comment = re.sub(rf"(?:\n[ ]?{mark}[ ]*)+$", "", comment) if mark else comment
    lines = ["", f"{style.author} {author}", f"{style.version} {version}"]
    header = "\n".join((style.prefix + line).rstrip() for line in lines)
    ending = f"\n{style.ending}" if style.ending else ""
    return f"{comment}\n{header}{ending}\n{rest}"


def outdated() -> dict[Path, str]:
    """Find the files whose header is missing or out of date.

    Returns:
        What each of them should contain.

    Raises:
        ValueError: A file does not start with a comment.
    """
    author, version = project()
    changes = {}
    for file in sources():
        text = file.read_text()
        try:
            correct = with_header(text, style_of(file), author, version)
        except ValueError as error:
            raise ValueError(f"{file.relative_to(ROOT)}: {error}") from None
        if correct != text:
            changes[file] = correct
    return changes


def set_version(version: str) -> None:
    """Give the project a new version.

    Args:
        version: The version, such as ``1.1.0``.

    Raises:
        ValueError: It is not a version.
    """
    if not re.fullmatch(r"\d+\.\d+\.\d+", version):
        raise ValueError(f"{version} is not a version; write it as 1.1.0")
    settings = ROOT / "pyproject.toml"
    settings.write_text(re.sub(r'(?m)^version = ".*"$', f'version = "{version}"', settings.read_text(), count=1))


def main() -> int:
    """Check the headers, or correct them.

    Returns:
        The exit code: 1 when headers are out of date and were not corrected.
    """
    parser = argparse.ArgumentParser(description="Check the author and the version in every file's header.")
    parser.add_argument("--write", action="store_true", help="correct the headers")
    parser.add_argument("--set", metavar="VERSION", help="give the project a new version, and write it everywhere")
    options = parser.parse_args()
    if options.set:
        set_version(options.set)
    changes = outdated()
    for file, text in changes.items():
        if options.write or options.set:
            file.write_text(text)
        print(file.relative_to(ROOT))
    print(f"{len(changes)} headers {'corrected' if options.write or options.set else 'to correct'}")
    return int(bool(changes) and not (options.write or options.set))


if __name__ == "__main__":
    sys.exit(main())
