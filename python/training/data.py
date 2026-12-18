"""The rows to train on, kept in a Delta Lake table.

Delta Lake is the table format of Databricks: files of rows, and beside them a log of every change. Each change makes
a new version of the table, and every older version can still be read. That is what a training run needs from its
data: it reads one version from its first step to its last, whatever is written to the table meanwhile, and when the
table is corrected it can say exactly which rows are different.

The table here is a folder on this computer, read and written with the open-source ``deltalake`` library. No account
is involved.

    python -m training.data history training-101500               every version of a run's table
    python -m training.data correct training-101500 40 24         a new version with the right answers in 24 rows
    python -m training.data remove  training-101500 40 24         a new version without those rows

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import functools
from typing import Any

from arro3.core import Array, DataType, Table
from deltalake import DeltaTable, QueryBuilder, write_deltalake
from deltalake.exceptions import DeltaError, TableNotFoundError

from . import dolly, lora, shared
from .shared import Difference, Row, Section


class NotThereError(LookupError):
    """The table, or the version of it that was asked for, does not exist. Asking again will not help."""


def address(name: str) -> str:
    """Say where the table of a given name is kept on this computer.

    Args:
        name: The table's name. A run's table has the run's name.

    Returns:
        The table's address, as the Delta Lake library takes it.
    """
    return str(shared.STATE_DIR / "tables" / name)


def columns_of(rows: list[Row]) -> Table:
    """Lay rows out as the table's columns: whole numbers, numbers or text, as the first row has them.

    Args:
        rows: The rows. Each has the same columns, ``number`` among them.

    Returns:
        A column for each.
    """
    kinds = {int: DataType.int64(), float: DataType.float64(), str: DataType.string()}
    columns: dict[str, Any] = {
        name: Array([row[name] for row in rows], kinds[type(value)]) for name, value in rows[0].items()
    }
    return Table.from_pydict(columns)


def write(table: str, rows: list[Row]) -> int:
    """Make a table and fill it. This is its version 0.

    Args:
        table: The table's address. Nothing may be there yet.
        rows: The rows.

    Returns:
        The table's version.
    """
    write_deltalake(table, columns_of(rows))
    return newest(table)


def opened(table: str, version: int | None = None) -> DeltaTable:
    """Open a table at one of its versions.

    Args:
        table: The table's address.
        version: The version, or None for the newest.

    Returns:
        The table as it was at that version.

    Raises:
        NotThereError: There is no such table, or it has no such version.
    """
    try:
        return DeltaTable(table, version=version)
    except TableNotFoundError as error:
        raise NotThereError(f"there is no table at {table}") from error
    except DeltaError as error:
        raise NotThereError(f"the table at {table} has no version {version}") from error


def newest(table: str) -> int:
    """Ask a table for the number of its newest version.

    Args:
        table: The table's address.

    Returns:
        The version.
    """
    version = opened(table).version()
    assert version is not None
    return version


def read(table: str, version: int) -> dict[int, Row]:
    """Read every row of one version of a table.

    Args:
        table: The table's address.
        version: The version to read.

    Returns:
        The rows as they were at that version, by their numbers.
    """
    found = QueryBuilder().register("data", opened(table, version)).execute("select * from data").read_all()
    names = found.column_names
    lines = zip(*(found.column(name).to_pylist() for name in names), strict=True)
    rows = [dict(zip(names, line, strict=True)) for line in lines]
    return {row["number"]: row for row in rows}


def remove(table: str, section: Section) -> int:
    """Delete a section's rows. The table gets a new version; the older ones still have the rows.

    Args:
        table: The table's address.
        section: The rows to delete.

    Returns:
        The table's new version.
    """
    opened(table).delete(f"number >= {int(section.first)} and number < {int(section.first + section.count)}")
    return newest(table)


def replace(table: str, rows: list[Row]) -> int:
    """Put other contents into rows that are in the table. The table gets a new version.

    Args:
        table: The table's address.
        rows: The rows as they should be. Each replaces the row of the same number.

    Returns:
        The table's new version.
    """
    merge = opened(table).merge(
        source=columns_of(rows), predicate="target.number = source.number", source_alias="source", target_alias="target"
    )
    merge.when_matched_update_all().execute()
    return newest(table)


def difference(table: str, older: int, newer: int) -> Difference:
    """Compare two versions of a table, row by row.

    Both versions are read whole, which suits a table of this size. A large table would be asked for its change data
    feed, which lists the same rows without reading the rest.

    Args:
        table: The table's address.
        older: The version a run has read so far.
        newer: The version it is to read from now on.

    Returns:
        The rows that are changed, removed and added.
    """
    before, after = read(table, older), read(table, newer)
    return Difference(
        changed=sorted(number for number in before.keys() & after.keys() if before[number] != after[number]),
        removed=sorted(before.keys() - after.keys()),
        added=sorted(after.keys() - before.keys()),
    )


@functools.lru_cache(maxsize=512)
def size(table: str, version: int) -> int:
    """Count the rows of one version of a table. A version never changes, so the count is remembered.

    Args:
        table: The table's address.
        version: The version.

    Returns:
        How many rows it has.
    """
    return len(read(table, version))


def versions(table: str) -> list[dict[str, Any]]:
    """List every version of a table, the oldest first.

    Args:
        table: The table's address.

    Returns:
        For each version its number, the operation that made it, how many rows it has, and when it was written.
    """
    entries = sorted(opened(table).history(), key=lambda entry: int(entry["version"]))
    return [
        {
            "version": int(entry["version"]),
            "operation": str(entry["operation"]),
            "rows": size(table, int(entry["version"])),
            "written": int(entry["timestamp"]) / 1000,
        }
        for entry in entries
    ]


def history(table: str) -> list[str]:
    """Describe every version of a table, the oldest first.

    Args:
        table: The table's address.

    Returns:
        A line for each version: its number, the operation that made it, and how many rows it has.
    """
    return [f"version {entry['version']}: {entry['operation']}, {entry['rows']} rows" for entry in versions(table)]


def right(table: str, section: Section, seed: int) -> list[Row]:
    """Give a section's rows as they should have been, for either kind of table this project fills.

    Args:
        table: The table's address.
        section: The rows.
        seed: What the small trainer's rows are drawn from. The text rows need none.

    Returns:
        The rows with the right answers.
    """
    last = section.first + section.count
    if "instruction" in read(table, newest(table))[section.first]:
        return dolly.rows(last)[section.first :]
    return lora.table_rows(seed, last, [])[section.first :]


def main() -> None:
    """Show a run's table, or change it as the people who look after the data would."""
    parser = argparse.ArgumentParser(description="Show or change the Delta Lake table a training run reads.")
    parser.add_argument("action", choices=["history", "correct", "remove"])
    parser.add_argument("name", help="the table's name: the run's name")
    parser.add_argument("first", type=int, nargs="?", help="the first row of the section")
    parser.add_argument("count", type=int, nargs="?", help="how many rows the section has")
    parser.add_argument("--seed", type=int, default=7, help="what the small trainer's right answers are drawn from")
    args = parser.parse_args()
    table = address(args.name)
    if args.action == "history":
        print("\n".join(history(table)))
        return
    if args.first is None or args.count is None:
        parser.error("say which rows: the first one, and how many")
    section = Section(args.first, args.count)
    rows = f"rows {section.first} to {section.first + section.count - 1}"
    if args.action == "remove":
        print(f"version {remove(table, section)}: {rows} are gone")
    else:
        print(f"version {replace(table, right(table, section, args.seed))}: {rows} have the right answers")
    version = newest(table)
    print("to make the run use it:")
    print(f"  bin/temporal workflow update execute -w {args.name} --name use_version --input {version}")


if __name__ == "__main__":
    main()
