"""Runs inside the sandbox, which has no network: starts the harness and joins ports to socket files.

127.0.0.1:8000 in here   leads out to   gateway.sock   the model and the order system, and nothing else
harness.sock             leads in to    127.0.0.1:4096, the API of a harness that has one (OpenCode)

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import pathlib
import sys
from collections.abc import Awaitable, Callable

RUN = pathlib.Path("/run/agent")
Streams = tuple[asyncio.StreamReader, asyncio.StreamWriter]


async def copy(source: asyncio.StreamReader, target: asyncio.StreamWriter) -> None:
    """Pass bytes on until the sender is finished, then say so.

    Args:
        source: Where the bytes come from.
        target: Where they go.
    """
    with contextlib.suppress(OSError):
        while data := await source.read(65536):
            target.write(data)
            await target.drain()
        target.write_eof()


def join(connect: Callable[[], Awaitable[Streams]]) -> Callable[..., Awaitable[None]]:
    """Make a connection handler that joins every caller to a connection of its own.

    Args:
        connect: Opens the other connection.

    Returns:
        The handler, for ``asyncio.start_server``.
    """

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Join one caller to a new connection, in both directions.

        Args:
            reader: What the caller sends.
            writer: What the caller receives.
        """
        try:
            far_reader, far_writer = await connect()
        except OSError:
            writer.close()
            return
        await asyncio.gather(copy(reader, far_writer), copy(far_reader, writer))
        far_writer.close()
        writer.close()

    return handle


async def main() -> int:
    """Join the sockets, then run the harness until it ends. Its command is this program's own arguments."""
    await asyncio.start_server(join(lambda: asyncio.open_unix_connection(RUN / "gateway.sock")), "127.0.0.1", 8000)
    if os.environ.get("HARNESS_API"):
        (RUN / "harness.sock").unlink(missing_ok=True)
        await asyncio.start_unix_server(join(lambda: asyncio.open_connection("127.0.0.1", 4096)), RUN / "harness.sock")
    process = await asyncio.create_subprocess_exec(*sys.argv[1:])
    return await process.wait()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
