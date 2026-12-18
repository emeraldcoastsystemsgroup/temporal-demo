"""The rows the real trainer learns from: instructions and answers from Databricks' ``databricks-dolly-15k``.

The set is 15,000 instructions that people wrote, each with an answer and sometimes a text to answer from. Databricks
published it under the Creative Commons Attribution-ShareAlike 3.0 licence. It is not part of this repository: it is
read from the Hugging Face cache when it is there, and downloaded once otherwise.

Two faults can be put into a section of it, of the kinds a real export has: answers that are junk, and answers that
belong to other rows.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import base64
import json
import random
from pathlib import Path

import httpx

from . import shared
from .shared import Row, Section

URL = "https://huggingface.co/datasets/databricks/databricks-dolly-15k/resolve/main/databricks-dolly-15k.jsonl"
"""Where the set is published."""

CACHED = "datasets--databricks--databricks-dolly-15k/snapshots/*/databricks-dolly-15k.jsonl"
"""Where the Hugging Face libraries keep it once they have downloaded it."""

HELD_BACK = 64
"""How many rows are kept apart to measure the adapter with: the last ones of the set, which no run trains on."""

LONGEST_QUESTION, SHORTEST_ANSWER, LONGEST_ANSWER = 700, 20, 500
"""The rows that are used, by their length in characters: a step has to fit the model's window."""


def file() -> Path:
    """Find the set on this computer, and download it when it is not there.

    Returns:
        The file: one JSON object on each line.
    """
    found = sorted((Path.home() / ".cache/huggingface/hub").glob(CACHED))
    if found:
        return found[-1]
    own = shared.STATE_DIR / "dolly" / "databricks-dolly-15k.jsonl"
    if not own.exists():
        own.parent.mkdir(parents=True, exist_ok=True)
        unfinished = own.with_suffix(".part")
        with httpx.stream("GET", URL, follow_redirects=True, timeout=60) as reply:
            reply.raise_for_status()
            with open(unfinished, "wb") as target:
                for piece in reply.iter_bytes():
                    target.write(piece)
        unfinished.replace(own)
    return own


def suitable() -> list[Row]:
    """Read the rows that are short enough to train on.

    Returns:
        The rows in the set's order, numbered from 0.
    """
    rows: list[Row] = []
    with open(file(), encoding="utf-8") as lines:
        for line in lines:
            entry = json.loads(line)
            question = len(entry["instruction"]) + len(entry["context"])
            if question < LONGEST_QUESTION and SHORTEST_ANSWER < len(entry["response"]) < LONGEST_ANSWER:
                texts = {name: entry[name] for name in ("instruction", "context", "response")}
                rows.append({"number": len(rows), **texts})
    return rows


def rows(count: int) -> list[Row]:
    """Give the first rows of the set, as a table of data is filled with them.

    Args:
        count: How many rows.

    Returns:
        The rows, numbered from 0.

    Raises:
        ValueError: The set does not have that many rows besides the ones held back.
    """
    every = suitable()
    if count > len(every) - HELD_BACK:
        raise ValueError(f"the set has {len(every) - HELD_BACK} rows to train on")
    return every[:count]


def held_back() -> list[Row]:
    """Give the rows a finished adapter is measured with.

    Returns:
        The last rows of the set.
    """
    return suitable()[-HELD_BACK:]


def with_junk(rows: list[Row], section: Section) -> list[Row]:
    """Spoil a section: its answers become junk, as when a column of bytes is exported as text.

    Args:
        rows: The rows.
        section: The rows to spoil.

    Returns:
        All the rows, the spoiled ones in their places.
    """
    junk = random.Random(f"junk {section.first}")
    spoiled = set(section.rows())
    return [
        {**row, "response": base64.b64encode(junk.randbytes(150)).decode()} if row["number"] in spoiled else row
        for row in rows
    ]


def with_swapped(rows: list[Row], section: Section) -> list[Row]:
    """Shift a section's answers by one row, as when an export loses a line: each row gets the answer of the next.

    Args:
        rows: The rows.
        section: The rows whose answers are shifted. The last one gets the first one's.

    Returns:
        All the rows, the shifted ones in their places.
    """
    numbers = section.rows()
    following = numbers[1:] + numbers[:1]
    answers = {number: rows[after]["response"] for number, after in zip(numbers, following, strict=True)}
    return [{**row, "response": answers[row["number"]]} if row["number"] in answers else row for row in rows]
