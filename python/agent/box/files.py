#!/usr/bin/python3 -I
"""Read, write and list the files of a workspace, inside the agent's sandbox. ``python/agent/activities.py`` runs it.

    files.py read <path>          prints the file
    files.py write <path>         writes what it reads from its standard input
    files.py list [<folder>]      prints each file's size and name

A path is a name in the workspace, ``/work``. The sandbox lets nothing else be changed, so this program only has to
read and write.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

import pathlib
import sys

WORK = pathlib.Path("/work")
MOST_LISTED = 200


def main() -> int:
    """Do what the arguments say, and return the exit code."""
    what, *rest = sys.argv[1:] or ["help"]
    path = WORK / (rest[0] if rest else ".")
    try:
        if what == "read":
            sys.stdout.write(path.read_text(errors="replace"))
        elif what == "write":
            path.parent.mkdir(parents=True, exist_ok=True)
            data = sys.stdin.buffer.read()
            path.write_bytes(data)
            print(f"wrote {len(data)} bytes to {path.relative_to(WORK) if path.is_relative_to(WORK) else path}")
        elif what == "list":
            found = sorted(entry for entry in path.rglob("*") if entry.is_file())
            for entry in found[:MOST_LISTED]:
                print(f"{entry.stat().st_size:>10}  {entry.relative_to(WORK)}")
            if len(found) > MOST_LISTED:
                print(f"and {len(found) - MOST_LISTED} more")
            if not found:
                print("no files")
        else:
            print("usage: files.py read <path> | write <path> | list [<folder>]", file=sys.stderr)
            return 2
    except OSError as error:
        print(f"{what} {path}: {error.strerror or error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
