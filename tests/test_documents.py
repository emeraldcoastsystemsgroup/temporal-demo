"""The documents point at things that exist: every link, every section, and every file they name.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from tools.headers import ROOT

DOCUMENTS = [ROOT / "README.md", *sorted((ROOT / "docs").glob("*.md"))]
LINK = re.compile(r"\]\(([^)\s]+)\)")
FILE_NAME = re.compile(r"`((?:[\w.-]+/)+[\w.-]+\.(?:py|ts|js|cjs|md|yaml|yml|toml|sh))`")
MADE_WHILE_RUNNING = "/state/"


def prose(document: Path) -> str:
    """Read a document without its code blocks, whose brackets are not links.

    Args:
        document: The document.

    Returns:
        Its text.
    """
    return re.sub(r"^```.*?^```", "", document.read_text(), flags=re.MULTILINE | re.DOTALL)


def sections(document: Path) -> set[str]:
    """Name the sections of a document the way GitHub does in a link.

    Args:
        document: The document.

    Returns:
        The part of a link after the ``#``, for every heading.
    """
    headings = re.findall(r"^#+ (.+)$", prose(document), flags=re.MULTILINE)
    return {re.sub(r"[^\w\- ]", "", heading.lower()).replace(" ", "-") for heading in headings}


@pytest.mark.parametrize("document", DOCUMENTS, ids=lambda document: document.name)
def test_every_link_leads_somewhere(document: Path) -> None:
    lost = []
    for link in LINK.findall(prose(document)):
        if link.startswith(("http://", "https://")):
            continue
        place, _, section = link.partition("#")
        target = (document.parent / place).resolve() if place else document
        if not target.exists() or (section and section not in sections(target)):
            lost.append(link)
    assert lost == []


@pytest.mark.parametrize("document", DOCUMENTS, ids=lambda document: document.name)
def test_every_file_a_document_names_exists(document: Path) -> None:
    named = [name for name in FILE_NAME.findall(prose(document)) if MADE_WHILE_RUNNING not in name]
    assert [
        name for name in named if not any((folder / name).exists() for folder in (ROOT, ROOT / "demo/static"))
    ] == []


def test_every_document_is_on_the_front_page() -> None:
    front = (ROOT / "README.md").read_text()
    assert [file.name for file in DOCUMENTS[1:] if f"(docs/{file.name})" not in front] == []
