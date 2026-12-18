"""The shared Java pieces against Python's: a number as the same text, the same sum, and one lock on a file.

A result of a workflow is text, and a test compares a run in Java with a run in Python to the last character. So the
Java has to write a number, and to add numbers, exactly as Python does. ``java/blocks/Numbers.java`` does that, and
the program ``blocks.Check`` shows it to these tests. The stand-in systems are files that workers of both languages
write, so both must take the same lock.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import random
import struct
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest

from blocks import store

from .languages import java_classpath, java_missing

pytestmark = pytest.mark.skipif(bool(java_missing()), reason=java_missing())

TIES = [0.5, 1.5, 2.5, 0.125, 0.375, 2.675, 0.005, 0.015, 0.025, 999.995, 1234.5, 999999.5, 948708954932982.75]
"""Numbers that lie exactly between two that can be written, or look as if they did."""

EDGES = [0.0, -0.0, 50.0, 5000.0, 1e15, 1e16, 1e22, 0.0001, 0.00001, 1e-7, 5e-324, 1.7976931348623157e308, 4000.0]
"""Zero with both signs, where Python starts to write an exponent, and the smallest and the largest number."""


def bits(number: float) -> str:
    """Write a number as the sixteen hexadecimal digits of its bits, which loses nothing.

    Args:
        number: The number.

    Returns:
        The digits.
    """
    return struct.pack(">d", number).hex()


def check(what: str, lines: list[str]) -> list[str]:
    """Run the Java program ``blocks.Check`` on some lines.

    Args:
        what: The check: ``numbers`` or ``totals``.
        lines: What it reads.

    Returns:
        What it wrote, line for line.
    """
    said = subprocess.run(
        ["java", "-cp", java_classpath(), "blocks.Check", what],
        input="\n".join(lines) + "\n",
        capture_output=True,
        text=True,
        check=True,
        timeout=120,
    )
    return said.stdout.splitlines()


def numbers() -> list[float]:
    """Make the numbers to compare: amounts, numbers of every size, ties, and the edges."""
    chance = random.Random(7)
    amounts = [round(chance.uniform(0, 100000), chance.choice([0, 1, 2, 3])) for _ in range(6000)]
    eighths = [chance.randint(-(10**7), 10**7) / 8.0 for _ in range(4000)]  # many lie exactly between two cents
    any_size = [struct.unpack(">d", struct.pack(">Q", chance.getrandbits(64)))[0] for _ in range(8000)]
    powers = [2.0**power for power in range(-1074, 1024, 7)]
    every = [*amounts, *eighths, *any_size, *powers, *TIES, *EDGES, *(-number for number in TIES)]
    return [number for number in every if number == number and abs(number) != float("inf")]


def test_java_writes_a_number_as_python_does() -> None:
    given = numbers()
    written = check("numbers", [bits(number) for number in given])
    assert len(written) == len(given) > 18000
    different = []
    for number, line in zip(given, written, strict=True):
        money, fixed, general, three, shortest = line.split("\t")
        ours = (f"{number:,.2f}", f"{number:.3f}", f"{number:g}", f"{number:.3g}", repr(number))
        if ours != (money, fixed, general, three, shortest):
            different.append((ours, line))
    assert different == []


def test_java_adds_numbers_as_python_does() -> None:
    chance = random.Random(11)
    lists = [[chance.uniform(0, 4) for _ in range(chance.randint(2, 6))] for _ in range(20000)]
    lists += [[-0.0, -0.0], [1e308, 1e308, -1e308], [0.1] * 10, [1e16, 1.0, -1e16]]
    totals = check("totals", [" ".join(bits(number) for number in one) for one in lists])
    assert totals == [bits(sum(one)) for one in lists]
    plain = 0
    for one in lists:
        looped = 0.0
        for number in one:
            looped += number
        plain += looped != sum(one)
    assert plain > 1000, "a plain loop would not have passed: the lists are a real test"


def test_both_languages_write_one_file_and_no_write_is_lost(tmp_path: Path) -> None:
    file = tmp_path / "count.json"

    def add(data: dict[str, Any]) -> None:
        """Add one to the count, and to Python's part of it."""
        data["n"] = data.get("n", 0) + 1
        data["python"] = data.get("python", 0) + 1

    def many(_: int) -> None:
        """Add one five hundred times."""
        for _ in range(500):
            store.update(file, add)

    command = ["java", "-cp", java_classpath(), "blocks.Check", "count", str(file), "2000"]
    with subprocess.Popen(command) as java, ThreadPoolExecutor(4) as threads:
        list(threads.map(many, range(4)))
        assert java.wait(timeout=120) == 0
    assert store.read(file) == {"n": 4000, "python": 2000, "java": 2000}
